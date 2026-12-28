package bpmn

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"strconv"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/bpmn20"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	otelPkg "github.com/pbinitiative/zenbpm/pkg/otel"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Start will start the process engine instance.ProcessInstance().
// Engine will start to pull process instances with execution tokens that need to be processed
func (engine *Engine) Start(ctx context.Context) error {
	if err := engine.context.Err(); err != nil {
		return err
	}
	pollTimerDelay := engine.pollTimerDelay
	if pollTimerDelay == 0 {
		pollTimerDelaySecondsStr := os.Getenv("POLL_TIMER_DELAY_SECONDS")
		if pollTimerDelaySecondsStr == "" {
			pollTimerDelay = 10 * time.Second
		} else {
			seconds, err := strconv.Atoi(pollTimerDelaySecondsStr)
			if err != nil || seconds <= 0 {
				engine.logger.Warn(fmt.Sprintf("failed to parse POLL_TIMER_DELAY_SECONDS env variable or value is negative, using default value of 10 seconds: %s", err))
				pollTimerDelay = 10 * time.Second
			} else {
				pollTimerDelay = time.Duration(seconds) * time.Second
			}
		}
	}

	reconciliationInterval, reconciliationGracePeriod, reconciliationBatchSize := engine.reconciliationSettings()
	if engine.disablePeriodicReconciliation {
		reconciliationInterval = 0
	}
	reconciliationManager := newReconciliationManager(engine, reconciliationInterval, reconciliationGracePeriod, reconciliationBatchSize)
	timerManager := newTimerManager(engine.ProcessTimer, engine.persistence.FindTimersTo, pollTimerDelay)

	engine.lifecycle.managerMu.Lock()
	if currentTimerManager := engine.lifecycle.timerManager.Load(); currentTimerManager != nil {
		currentTimerManager.stop()
	}
	previousReconciliationManager := engine.swapReconciliationManager(reconciliationManager)
	if previousReconciliationManager != nil {
		previousReconciliationManager.stop()
	}
	reconciliationManager.start()
	timerManager.start()
	engine.lifecycle.timerManager.Store(timerManager)
	engine.lifecycle.managerMu.Unlock()

	if err := engine.reconcileRunningTokensAtStartup(engine.context); err != nil {
		engine.lifecycle.managerMu.Lock()
		if engine.lifecycle.timerManager.CompareAndSwap(timerManager, nil) {
			timerManager.stop()
		}
		if activeReconciliationManager := engine.detachReconciliationManager(reconciliationManager); activeReconciliationManager != nil {
			activeReconciliationManager.stop()
		}
		engine.lifecycle.managerMu.Unlock()
		return err
	}

	if err := engine.recoverInstantiatingReceiveTaskSubscriptions(engine.context); err != nil {
		engine.logger.Error(fmt.Sprintf("failed to recover instantiating receive task subscriptions: %s", err.Error()))
	}

	return nil
}

// recoverInstantiatingReceiveTaskSubscriptions ensures every instantiating receive task of the latest version
// of each deployed process definition has an active process-definition-level message subscription.
func (engine *Engine) recoverInstantiatingReceiveTaskSubscriptions(ctx context.Context) error {
	definitions, err := engine.persistence.FindAllProcessDefinitions(ctx)
	if err != nil {
		return fmt.Errorf("failed to load process definitions for instantiating receive task recovery: %w", err)
	}

	latestByProcessId := make(map[string]runtime.ProcessDefinition)
	for _, def := range definitions {
		if def.ArchivedAt != nil || len(findInstantiatingReceiveTasks(&def.Definitions.Process)) == 0 {
			continue
		}
		if existing, ok := latestByProcessId[def.BpmnProcessId]; !ok || def.Version > existing.Version {
			latestByProcessId[def.BpmnProcessId] = def
		}
	}

	var errs []error
	for _, def := range latestByProcessId {
		definition := def
		if engine.recoverDefinitionSubscriptions != nil && !engine.recoverDefinitionSubscriptions(definition) {
			continue
		}
		for _, receiveTask := range findInstantiatingReceiveTasks(&definition.Definitions.Process) {
			if rearmErr := engine.rearmInstantiatingReceiveTaskSubscription(ctx, &definition, receiveTask); rearmErr != nil {
				errs = append(errs, fmt.Errorf("failed to recover instantiating receive task subscription for definition %d receive task %s: %w", definition.Key, receiveTask.GetId(), rearmErr))
			}
		}
	}
	return errors.Join(errs...)
}

// Stop shuts the engine down: it stops the timer manager, cancels the engine context and releases engine-owned
// resources (the embedded DMN engine and the FEEL and JavaScript script pools created by the engine itself).
// Runtimes injected through EngineWithStorageAndFeel or EngineWithJs remain owned by the caller and are left running.
// Calling Stop multiple times is safe.
func (engine *Engine) Stop() {
	engine.lifecycle.managerMu.Lock()
	defer engine.lifecycle.managerMu.Unlock()

	// Manager shutdown and context cancellation are deliberately handled outside stopOnce. They are idempotent
	// and must act on the current shared lifecycle: a value copy of the Engine may be stopped while another copy
	// runs, and a failed Start may already have detached its managers. Start refuses to run after Stop.
	if timerManager := engine.lifecycle.timerManager.Swap(nil); timerManager != nil {
		timerManager.stop()
	}
	if reconciliationManager := engine.swapReconciliationManager(nil); reconciliationManager != nil {
		reconciliationManager.stop()
	}
	engine.contextCancel()
	// Owned script pools are released exactly once, even when Stop is called repeatedly or concurrently.
	engine.stopOnce.Do(func() {
		if engine.dmnEngine != nil {
			// The DMN engine never owns the shared FEEL runtime, so this only releases DMN-owned resources (if any).
			engine.dmnEngine.Stop()
		}
		engine.stopOwnedFeelRuntime()
		engine.stopOwnedJsRuntime()
	})
}

// RunProcessInstance will run the process instance with supplied tokens.
// As a first thing it will try to acquire a lock on the process instance key to prevent parallel runs of the same process instance by multiple goroutines.
// Lock will be released once the RunProcessInstance function finishes the processing.
// Processing is finished when all the tokens are consumed (TokenStateCompleted, TokenStateCanceled) or they reached waiting (TokenStateWaiting) state
// Once tokens are durable, caller cancellation must not strand them. Execution therefore preserves
// caller values but follows the engine lifecycle for cancellation.
// Supplied tokens must be persisted before this call; their state is reloaded after acquiring the
// process-instance lock so a snapshot handled by an earlier lock owner cannot execute twice.
func (engine *Engine) RunProcessInstance(ctx context.Context, instance runtime.ProcessInstance, executionTokens []runtime.ExecutionToken) (retErr error) {
	instanceKey := instance.ProcessInstance().Key
	engine.runningInstances.lockInstance(instanceKey)
	defer engine.runningInstances.unlockInstance(instanceKey)
	return engine.runProcessInstanceHoldingLock(ctx, instance, executionTokens)
}

// runProcessInstanceHoldingLock is RunProcessInstance for a caller which holds the process-instance lock.
func (engine *Engine) runProcessInstanceHoldingLock(ctx context.Context, instance runtime.ProcessInstance, executionTokens []runtime.ExecutionToken) (retErr error) {
	continuationCtx, cancelContinuation := engine.continuationContext(ctx)
	defer cancelContinuation()

	outcome := &runProcessInstanceOutcome{}
	retErr = engine.reloadAndRunProcessInstanceLocked(continuationCtx, instance, executionTokens, outcome)
	engine.wakeReconciliationAfterContinuationFailure(instance.ProcessInstance().Key, outcome, retErr)
	return retErr
}

type runProcessInstanceOutcome struct {
	persistedIncident    bool
	technicalFailure     bool
	resumedRunningTokens bool
}

type technicalFailureError struct {
	err error
}

func (e *technicalFailureError) Error() string { return e.err.Error() }
func (e *technicalFailureError) Unwrap() error { return e.err }

func markTechnicalFailure(err error) error {
	if err == nil {
		return nil
	}
	var technicalErr *technicalFailureError
	if errors.As(err, &technicalErr) {
		return err
	}
	return &technicalFailureError{err: err}
}

func isTechnicalFailure(err error) bool {
	var technicalErr *technicalFailureError
	return errors.As(err, &technicalErr)
}

func validateExternalTriggerInstanceState(instance runtime.ProcessInstance, trigger string) error {
	state := instance.ProcessInstance().State
	if state == runtime.ActivityStateActive || state == runtime.ActivityStateReady {
		return nil
	}
	return newEngineErrorf("cannot %s: process instance %d is in state %s, resolve the instance's incidents first",
		trigger, instance.ProcessInstance().Key, state)
}

func (o *runProcessInstanceOutcome) recordIncident(err error) {
	if o == nil {
		return
	}
	if err != nil {
		o.technicalFailure = true
		return
	}
	o.persistedIncident = true
}

func (o *runProcessInstanceOutcome) recordTechnicalFailure() {
	if o != nil {
		o.technicalFailure = true
	}
}

func (o *runProcessInstanceOutcome) isPersistedIncidentOnly() bool {
	return o != nil && o.persistedIncident && !o.technicalFailure
}

func (o *runProcessInstanceOutcome) isPersistedFlowNodeCountReplacement(incidentType runtime.IncidentType) bool {
	return incidentType == runtime.IncidentTypeMaxProcessInstanceFlowNodeCountExceeded && o.isPersistedIncidentOnly()
}

func (engine *Engine) reloadAndRunProcessInstanceLocked(ctx context.Context, instance runtime.ProcessInstance, executionTokens []runtime.ExecutionToken, outcome *runProcessInstanceOutcome) (retErr error) {
	instanceKey := instance.ProcessInstance().Key
	runningTokens, err := engine.reloadSuppliedRunningTokens(ctx, instanceKey, executionTokens)
	if err != nil {
		outcome.recordTechnicalFailure()
		return fmt.Errorf("failed to reload execution tokens for process instance %d: %w", instanceKey, err)
	}
	if len(runningTokens) == 0 {
		return nil
	}
	// The supplied instance may predate another lock owner. Recovery paths load
	// the instance under this lock and can skip this extra persistence read.
	if err := engine.persistence.RefreshProcessInstance(ctx, instance); err != nil {
		outcome.recordTechnicalFailure()
		return fmt.Errorf("failed to refresh process instance %d: %w", instanceKey, err)
	}
	cancelled, err := engine.cancelReadyInstanceOfArchivedDefinitionLocked(ctx, instance)
	if err != nil {
		outcome.recordTechnicalFailure()
		return err
	}
	if cancelled {
		return nil
	}

	return engine.runProcessInstanceLocked(ctx, instance, runningTokens, outcome)
}

// reloadSuppliedRunningTokens replaces caller snapshots with their persisted state while the
// process-instance lock is held. A token handled by an earlier lock owner is no longer Running and
// must not be executed again. Iterating over suppliedTokens preserves the caller's execution order.
func (engine *Engine) reloadSuppliedRunningTokens(
	ctx context.Context,
	processInstanceKey int64,
	suppliedTokens []runtime.ExecutionToken,
) ([]runtime.ExecutionToken, error) {
	requestedKeys := make(map[int64]struct{}, len(suppliedTokens))
	for _, token := range suppliedTokens {
		if token.State != runtime.TokenStateRunning {
			continue
		}
		if token.ProcessInstanceKey != processInstanceKey {
			return nil, fmt.Errorf("token %d belongs to process instance %d, expected %d", token.Key, token.ProcessInstanceKey, processInstanceKey)
		}
		requestedKeys[token.Key] = struct{}{}
	}
	if len(requestedKeys) == 0 {
		return nil, nil
	}

	activeTokens, err := engine.persistence.GetActiveTokensForProcessInstance(ctx, processInstanceKey)
	if err != nil {
		return nil, err
	}
	persistedByKey := make(map[int64]runtime.ExecutionToken, len(requestedKeys))
	for _, token := range activeTokens {
		if token.State != runtime.TokenStateRunning {
			continue
		}
		if _, requested := requestedKeys[token.Key]; requested {
			persistedByKey[token.Key] = token
		}
	}
	for key := range requestedKeys {
		if _, found := persistedByKey[key]; found {
			continue
		}
		persistedToken, err := engine.persistence.GetTokenByKey(ctx, key)
		if errors.Is(err, storage.ErrNotFound) {
			engine.logger.Warn("supplied Running token was not persisted before RunProcessInstance", "token", key, "processInstance", processInstanceKey)
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("failed to reload supplied token %d: %w", key, err)
		}
		if persistedToken.ProcessInstanceKey != processInstanceKey {
			return nil, fmt.Errorf("persisted token %d belongs to process instance %d, expected %d", key, persistedToken.ProcessInstanceKey, processInstanceKey)
		}
		if persistedToken.State == runtime.TokenStateRunning {
			persistedByKey[key] = persistedToken
		}
	}

	runningTokens := make([]runtime.ExecutionToken, 0, len(persistedByKey))
	seen := make(map[int64]struct{}, len(persistedByKey))
	for _, suppliedToken := range suppliedTokens {
		persistedToken, exists := persistedByKey[suppliedToken.Key]
		if !exists {
			continue
		}
		if _, duplicate := seen[persistedToken.Key]; duplicate {
			continue
		}
		seen[persistedToken.Key] = struct{}{}
		runningTokens = append(runningTokens, persistedToken)
	}
	return runningTokens, nil
}

// runProcessInstanceLocked executes tokens while the caller holds the process-instance lock.
func (engine *Engine) runProcessInstanceLocked(ctx context.Context, instance runtime.ProcessInstance, executionTokens []runtime.ExecutionToken, outcome *runProcessInstanceOutcome) (retErr error) {
	engine.metrics.ProcessesRunning.Add(ctx, 1, metric.WithAttributes(
		attribute.String("bpmn_process_id", instance.ProcessInstance().Definition.BpmnProcessId),
	))
	defer func() {
		engine.metrics.ProcessesRunning.Add(ctx, -1, metric.WithAttributes(
			attribute.String("bpmn_process_id", instance.ProcessInstance().Definition.BpmnProcessId),
		))
	}()

	switch instance.ProcessInstance().State {
	case runtime.ActivityStateTerminated:
		return newEngineErrorf("process instance %d is terminated", instance.ProcessInstance().Key)
	case runtime.ActivityStateCompleted:
		return newEngineErrorf("process instance %d is completed", instance.ProcessInstance().Key)
	default:
		// do nothing
	}

	process := instance.ProcessInstance().Definition
	runningExecutionTokens := executionTokens
	var runErr error

	// Re-arm instantiating receive-task definition subscriptions on EVERY exit path
	defer func() {
		if !shouldRearmInstantiatingReceiveTaskSubscriptions(instance.ProcessInstance().State) {
			return
		}
		if rearmErr := engine.rearmInstantiatingReceiveTaskSubscriptions(ctx, process); rearmErr != nil {
			engine.logger.Warn("failed to re-arm instantiating receive task subscriptions",
				"processInstance", instance.ProcessInstance().Key,
				"processDefinition", process.Key,
				"err", rearmErr,
			)
		}
	}()

	ctx, instanceSpan := engine.tracer.Start(ctx, fmt.Sprintf("run-instance:%s", instance.ProcessInstance().Definition.BpmnProcessId), trace.WithAttributes(
		attribute.Int64(otelPkg.AttributeProcessInstanceKey, instance.ProcessInstance().Key),
		attribute.String(otelPkg.AttributeProcessID, instance.ProcessInstance().Definition.BpmnProcessId),
		attribute.Int64(otelPkg.AttributeProcessDefinitionKey, instance.ProcessInstance().Definition.Key),
	))

	instance.ProcessInstance().State = runtime.ActivityStateActive
	err := engine.persistence.SaveProcessInstance(ctx, instance)
	if err != nil {
		outcome.recordTechnicalFailure()
		return errors.Join(newEngineErrorf("failed to save process instance %d status update", instance.ProcessInstance().Key), err)
	}
	defer func() {
		if retErr != nil {
			instanceSpan.RecordError(retErr)
			instanceSpan.SetStatus(codes.Error, retErr.Error())
		}
		instanceSpan.End()
	}()

	// *** MAIN LOOP ***
	// runFlowNodeCount caches the instance's total flow node execution counter for the duration
	// of this run; see validateAndIncrementFlowNodeCount.
	runFlowNodeCount := &flowNodeRunCount{}
mainLoop:
	for len(runningExecutionTokens) > 0 {
		batch, err := engine.NewEngineBatchClean()
		if err != nil {
			outcome.recordTechnicalFailure()
			return fmt.Errorf("failed to create engine batch: %w", err)
		}
		currentToken := runningExecutionTokens[0]
		runningExecutionTokens = runningExecutionTokens[1:]
		if currentToken.State != runtime.TokenStateRunning {
			continue
		}
		ctx, tokenSpan := engine.tracer.Start(ctx, fmt.Sprintf("token:%s", currentToken.ElementId), trace.WithAttributes(
			attribute.String(otelPkg.AttributeElementID, currentToken.ElementId),
			attribute.Int64(otelPkg.AttributeElementKey, currentToken.ElementInstanceKey),
			attribute.Int64(otelPkg.AttributeToken, currentToken.Key),
		))

		activity, err := engine.getExecutionTokenActivity(ctx, instance, currentToken)
		if err == nil {
			err = engine.findScopeTheTokenWaitedIn(ctx, instance, activity, currentToken)
		}
		if err != nil {
			runErr = errors.Join(runErr, err)
			outcome.recordTechnicalFailure()
			engine.logger.Warn("failed to process token", "token", currentToken.Key, "processInstance", instance.ProcessInstance().Key, "err", err)
			incidentError := batch.writeAndFlushTokenIncidentWithCounterInvalidation(ctx, currentToken, instance, err, runFlowNodeCount)
			outcome.recordIncident(incidentError)
			if incidentError != nil {
				err = errors.Join(err, incidentError)
				runErr = errors.Join(runErr, incidentError)
			}
			endErrorSpan(tokenSpan, err)
			continue
		}

		// the guard counts the elements a token enters: a token which goes on in
		// an element it waited in was counted when it entered
		entersElement := activity.scope == nil
		if err := engine.validateAndIncrementFlowNodeCount(ctx, &batch, instance, currentToken, runFlowNodeCount, entersElement); err != nil {
			runErr = errors.Join(runErr, err)
			if !errors.Is(err, ErrMaxProcessInstanceFlowNodeCountExceeded) {
				outcome.recordTechnicalFailure()
			}
			engine.logger.Warn("flow node count guard tripped, recording incident", "token", currentToken.Key, "processInstance", instance.ProcessInstance().Key, "err", err)
			incidentError := batch.writeAndFlushTokenIncidentWithCounterInvalidation(ctx, currentToken, instance, err, runFlowNodeCount)
			outcome.recordIncident(incidentError)
			if incidentError != nil {
				err = errors.Join(err, incidentError)
				runErr = errors.Join(runErr, incidentError)
			}
			endErrorSpan(tokenSpan, err)
			break mainLoop
		}

		executionInstance := instance
		if startEvent, ok := activity.Element().(*bpmn20.TStartEvent); ok && len(startEvent.GetOutputMapping()) > 0 && !isMessageStartEvent(startEvent) {
			if defaultInstance, ok := instance.(*runtime.DefaultProcessInstance); ok {
				mappedInstance := *defaultInstance
				mappedInstance.VariableHolder = runtime.NewVariableHolder(nil, maps.Clone(defaultInstance.VariableHolder.LocalVariables()))
				executionInstance = &mappedInstance
				batch.AddPostFlushAction(ctx, func() {
					defaultInstance.VariableHolder = mappedInstance.VariableHolder
				})
			}
		}

		updatedTokens, err := engine.processFlowNode(ctx, &batch, executionInstance, activity, currentToken)
		if err != nil {
			runErr = errors.Join(runErr, err)
			if isTechnicalFailure(err) {
				outcome.recordTechnicalFailure()
			}
			engine.logger.Warn("failed to process token", "token", currentToken.Key, "processInstance", instance.ProcessInstance().Key, "err", err)
			incidentError := batch.writeAndFlushTokenIncidentWithCounterInvalidation(ctx, currentToken, instance, err, runFlowNodeCount)
			outcome.recordIncident(incidentError)
			if incidentError != nil {
				err = errors.Join(err, incidentError)
				runErr = errors.Join(runErr, incidentError)
			}
			endErrorSpan(tokenSpan, err)
			continue
		}

		if saveErr := batch.saveTokens(ctx, updatedTokens); saveErr != nil {
			outcome.recordTechnicalFailure()
			saveErr = fmt.Errorf("failed to save updated tokens for process instance %d: %w", instance.ProcessInstance().Key, saveErr)
			runErr = errors.Join(runErr, saveErr)
			engine.logger.Warn("failed to save updated tokens", "processInstance", instance.ProcessInstance().Key, "err", saveErr)
			endErrorSpan(tokenSpan, saveErr)
			return errors.Join(newEngineErrorf("failed to run process instance %d", instance.ProcessInstance().Key), runErr)
		}
		// if we encounter any error we switch the instance to failed state
		if runErr != nil {
			instance.ProcessInstance().State = runtime.ActivityStateFailed
			executionInstance.ProcessInstance().State = runtime.ActivityStateFailed
		}
		err = batch.SaveProcessInstance(ctx, executionInstance)
		if err != nil {
			outcome.recordTechnicalFailure()
			runErr = errors.Join(runErr, err)
			engine.logger.Warn("failed to save process instance after processing token", "token", currentToken.Key, "processInstance", instance.ProcessInstance().Key, "err", err)
			incidentError := batch.writeAndFlushTokenIncidentWithCounterInvalidation(ctx, currentToken, instance, err, runFlowNodeCount)
			outcome.recordIncident(incidentError)
			if incidentError != nil {
				err = errors.Join(err, incidentError)
				runErr = errors.Join(runErr, incidentError)
			}
			endErrorSpan(tokenSpan, err)
			return fmt.Errorf("failed to save process instance processInstance=%d after processing the token=%d, %w", instance.ProcessInstance().Key, currentToken.Key, err)
		}

		if instance.ProcessInstance().State == runtime.ActivityStateCompleted {
			if instance.Type() != runtime.ProcessTypeDefault {
				err := engine.handleParentProcessContinuation(ctx, &batch, instance, activity.Element())
				if err != nil {
					runErr = errors.Join(runErr, err)
					outcome.recordTechnicalFailure()
					engine.logger.Warn("failed to handle parent process continuation", "token", currentToken.Key, "processInstance", instance.ProcessInstance().Key, "err", err)
					incidentError := batch.writeAndFlushTokenIncidentWithCounterInvalidation(ctx, currentToken, instance, err, runFlowNodeCount)
					outcome.recordIncident(incidentError)
					if incidentError != nil {
						err = errors.Join(err, incidentError)
						runErr = errors.Join(runErr, incidentError)
					}
					endErrorSpan(tokenSpan, err)
					break
				}
			}
			err = batch.Flush(ctx)
			if err != nil {
				outcome.recordTechnicalFailure()
				runErr = errors.Join(runErr, err)
				engine.logger.Warn("failed to flush after processing parent process continuation", "token", currentToken.Key, "processInstance", instance.ProcessInstance().Key, "err", err)
				incidentError := batch.writeAndFlushTokenIncidentWithCounterInvalidation(ctx, currentToken, instance, err, runFlowNodeCount)
				outcome.recordIncident(incidentError)
				if incidentError != nil {
					err = errors.Join(err, incidentError)
					runErr = errors.Join(runErr, incidentError)
				}
				endErrorSpan(tokenSpan, err)
				break mainLoop
			}
			instance.ProcessInstance().FlowNodeCount = runFlowNodeCount.count
			tokenSpan.End()
			break mainLoop
		}

		err = batch.Flush(ctx)
		if err != nil {
			outcome.recordTechnicalFailure()
			runErr = errors.Join(runErr, err)
			engine.logger.Warn("failed to flush after processing token", "token", currentToken.Key, "processInstance", instance.ProcessInstance().Key, "err", err)
			incidentError := batch.writeAndFlushTokenIncidentWithCounterInvalidation(ctx, currentToken, instance, err, runFlowNodeCount)
			outcome.recordIncident(incidentError)
			if incidentError != nil {
				err = errors.Join(err, incidentError)
				runErr = errors.Join(runErr, incidentError)
			}
			endErrorSpan(tokenSpan, err)
			continue
		}
		instance.ProcessInstance().FlowNodeCount = runFlowNodeCount.count
		for _, tok := range updatedTokens {
			if tok.State == runtime.TokenStateRunning {
				runningExecutionTokens = append(runningExecutionTokens, tok)
			}
		}
		tokenSpan.End()
	} // end of main loop

	if instance.ProcessInstance().State == runtime.ActivityStateCompleted || instance.ProcessInstance().State == runtime.ActivityStateFailed {
		engine.exportEndProcessEvent(*process, instance)
		engine.recordProcessInstanceEnd(ctx, instance)
	}

	if runErr != nil {
		return errors.Join(newEngineErrorf("failed to run process instance %d", instance.ProcessInstance().Key), runErr)
	}

	return nil
}

// recordProcessInstanceEnd increments the ended-processes counter and records
// the instance duration histogram. It is shared by RunProcessInstance and the
// failure paths that persist a terminal instance state outside of it (e.g.
// message publication failures), so every terminal transition is measured.
func (engine *Engine) recordProcessInstanceEnd(ctx context.Context, instance runtime.ProcessInstance) {
	if engine == nil || engine.metrics == nil {
		return
	}
	pi := instance.ProcessInstance()
	if engine.metrics.ProcessesEnded != nil {
		engine.metrics.ProcessesEnded.Add(ctx, 1, metric.WithAttributes(
			attribute.String("bpmn_process_id", pi.Definition.BpmnProcessId),
		))
	}
	if engine.metrics.ProcessInstanceDuration != nil && !pi.CreatedAt.IsZero() {
		engine.metrics.ProcessInstanceDuration.Record(ctx, float64(time.Since(pi.CreatedAt))/float64(time.Millisecond), metric.WithAttributes(
			attribute.String("bpmn_process_id", pi.Definition.BpmnProcessId),
			attribute.String("state", pi.State.String()),
		))
	}
}

func endErrorSpan(tokenSpan trace.Span, err error) {
	tokenSpan.RecordError(err)
	tokenSpan.SetStatus(codes.Error, err.Error())
	tokenSpan.End()
}

// CreateInstanceById creates a new instance for a process with given process ID and uses latest version (if available)
// Might return BpmnEngineError, when no process with given ID was found, and ErrProcessDefinitionArchived when every
// version of it is archived
func (engine *Engine) CreateInstanceById(ctx context.Context, processId string, variableContext map[string]interface{}) (runtime.ProcessInstance, error) {
	processDefinition, err := engine.findLatestProcessDefinitionToStart(ctx, processId)
	if errors.Is(err, ErrProcessDefinitionArchived) {
		return nil, err
	}
	if err != nil {
		return nil, errors.Join(newEngineErrorf("no process definition with id=%s was found (prior loaded into the engine)", processId), err)
	}

	instance, err := engine.createAndRunInstance(ctx, processDefinition.Key, variableContext)
	if err != nil {
		return instance, errors.Join(newEngineErrorf("failed to create process instance: %s", processId), err)
	}

	return instance, nil
}

// CreateInstanceByKey creates a new instance for a process with given process definition key and runs it
// Might return BpmnEngineError, when no process with given ID was found, and ErrProcessDefinitionArchived
// when the definition is archived
func (engine *Engine) CreateInstanceByKey(ctx context.Context, definitionKey int64, variableContext map[string]interface{}) (runtime.ProcessInstance, error) {
	instance, err := engine.createAndRunInstance(ctx, definitionKey, variableContext)
	if err != nil {
		return instance, errors.Join(newEngineErrorf("failed to create process instance with definition key: %d", definitionKey), err)
	}

	return instance, nil
}

// CreateInstance creates and runs the new process instance for a given process definition
// Might return BpmnEngineError, if process key was not found. The stored definition with
// the key of process is started, and decides whether it is archived
// (ErrProcessDefinitionArchived), not the copy passed in, which may have been read before
// its archival.
func (engine *Engine) CreateInstance(ctx context.Context, process *runtime.ProcessDefinition, variableContext map[string]interface{}) (runtime.ProcessInstance, error) {
	return engine.createAndRunInstance(ctx, process.Key, variableContext)
}

// createAndRunInstance admits a new instance of the stored definition with the key
// (admitInstance), at its plain start events, and runs it.
func (engine *Engine) createAndRunInstance(ctx context.Context, definitionKey int64, variableContext map[string]interface{}) (runtime.ProcessInstance, error) {
	var instance runtime.ProcessInstance
	var executionTokens []runtime.ExecutionToken
	err := engine.admitInstance(ctx, definitionKey, func(batch storage.Batch, process *runtime.ProcessDefinition) error {
		// Process definitions with an instantiating receive task (instantiate="true") cannot be started
		// manually if they do not also expose a plain start event: a new instance is only created when the
		// receive task's message is published. Mixed models with a plain start event remain manually startable.
		if receiveTasks := findInstantiatingReceiveTasks(&process.Definitions.Process); len(receiveTasks) > 0 && !hasPlainStartEvent(&process.Definitions.Process) {
			return newEngineErrorf("process definition %d (%s) cannot be started manually because it has an instantiating receive task %q; publish its message instead",
				process.Key, process.BpmnProcessId, receiveTasks[0].GetId())
		}
		var err error
		instance, executionTokens, err = engine.createInstance(ctx, batch, process, runtime.NewVariableHolder(nil, variableContext), &runtime.DefaultProcessInstance{})
		if err != nil {
			return fmt.Errorf("failed to start process instance: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return engine.runAdmittedInstance(ctx, instance, executionTokens)
}

// admitInstance saves a new process instance of the stored definition with the
// key, which save writes into the batch it is given. The definition is refused
// with ErrProcessDefinitionArchived where it is archived.
//
// It holds archivalMu for reading from the check of the definition until the
// instance is saved, so that the instance is either saved before an archival
// writes its mark, and is cancelled by the archival, or finds the definition
// archived. The instance is run after it is admitted (runAdmittedInstance).
func (engine *Engine) admitInstance(ctx context.Context, definitionKey int64, save func(batch storage.Batch, definition *runtime.ProcessDefinition) error) error {
	engine.archivalMu.RLock()
	defer engine.archivalMu.RUnlock()
	definition, err := engine.persistence.FindProcessDefinitionByKey(ctx, definitionKey)
	if err != nil {
		return errors.Join(newEngineErrorf("no process definition with key %d was found (prior loaded into the engine)", definitionKey), err)
	}
	if definition.ArchivedAt != nil {
		return archivedProcessDefinitionError(definition)
	}
	batch := engine.persistence.NewBatch()
	if err := save(batch, &definition); err != nil {
		return err
	}
	if err := batch.Flush(ctx); err != nil {
		return fmt.Errorf("failed to start process instance: %w", err)
	}
	return nil
}

// runAdmittedInstance runs a new instance which admitInstance saved. Where its
// definition was archived after the instance was admitted, the instance is
// cancelled instead of run, by the archival or by the run itself
// (cancelReadyInstanceOfArchivedDefinitionLocked), and its start is reported
// as the start of an instance which was cancelled.
//
// The instance is returned in the state it is stored in. An instance which
// is still Ready after the run did not run here: another lock owner, as the
// archival which cancelled it, handled it first, and it is read again.
func (engine *Engine) runAdmittedInstance(ctx context.Context, instance runtime.ProcessInstance, executionTokens []runtime.ExecutionToken) (runtime.ProcessInstance, error) {
	engine.recordProcessInstanceStart(ctx, instance)
	if err := engine.RunProcessInstance(ctx, instance, executionTokens); err != nil {
		return instance, fmt.Errorf("failed to run process instance %d: %w", instance.ProcessInstance().Key, err)
	}
	if instance.ProcessInstance().State == runtime.ActivityStateReady {
		if err := engine.persistence.RefreshProcessInstance(ctx, instance); err != nil {
			// the instance started all the same
			engine.logger.Warn("failed to read the state of a started instance which another lock owner handled first", "processInstance", instance.ProcessInstance().Key, "err", err)
		}
	}
	return instance, nil
}

func (engine *Engine) recordProcessInstanceStart(ctx context.Context, instance runtime.ProcessInstance) {
	engine.metrics.ProcessesStarted.Add(ctx, 1, metric.WithAttributes(
		attribute.String("bpmn_process_id", instance.ProcessInstance().Definition.BpmnProcessId),
	))
}

func (engine *Engine) GetActiveTokensForProcessInstance(ctx context.Context, processInstanceKey int64) ([]runtime.ExecutionToken, error) {
	return engine.persistence.GetActiveTokensForProcessInstance(ctx, processInstanceKey)
}

// CreateInstanceWithStartingElements creates and runs a new process instance of the stored definition
// with the key, which starts at the elements with startingElementIds. Might return BpmnEngineError, if
// the key was not found, and ErrProcessDefinitionArchived when the definition is archived.
func (engine *Engine) CreateInstanceWithStartingElements(ctx context.Context, processDefinitionKey int64, startingElementIds []string, variableContext map[string]interface{}, parentToken *runtime.ExecutionToken) (runtime.ProcessInstance, error) {
	var instance runtime.ProcessInstance
	var executionTokens []runtime.ExecutionToken
	err := engine.admitInstance(ctx, processDefinitionKey, func(batch storage.Batch, processDefinition *runtime.ProcessDefinition) (err error) {
		instance, executionTokens, err = engine.saveInstanceWithStartingElements(ctx, batch, processDefinition, startingElementIds, variableContext)
		return err
	})
	if err != nil {
		return nil, err
	}
	return engine.runAdmittedInstance(ctx, instance, executionTokens)
}

// saveInstanceWithStartingElements writes a new root process instance which starts at the elements with
// startingElementIDs to the batch, and returns it with its tokens. It is run after the batch is flushed.
func (engine *Engine) saveInstanceWithStartingElements(ctx context.Context, batch storage.Batch, processDefinition *runtime.ProcessDefinition, startingElementIDs []string, variableContext map[string]any) (runtime.ProcessInstance, []runtime.ExecutionToken, error) {
	startingFlowNodes, err := findStartingFlowNodes(processDefinition, startingElementIDs)
	if err != nil {
		return nil, nil, err
	}
	instance, executionTokens, err := engine.createInstanceWithStartingElements(ctx, batch, processDefinition, startingFlowNodes, runtime.NewVariableHolder(nil, variableContext), &runtime.DefaultProcessInstance{})
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create instance on elements: %w", err)
	}
	if err := engine.createEventSubProcessSubscriptions(ctx, batch, instance, &processDefinition.Definitions.Process.TFlowElementsContainer); err != nil {
		return nil, nil, fmt.Errorf("failed to create event subprocess subscriptions for process instance %d: %w", instance.ProcessInstance().Key, err)
	}
	return instance, executionTokens, nil
}

// findStartingFlowNodes returns the flow nodes of the definition with the ids, in their order.
func findStartingFlowNodes(processDefinition *runtime.ProcessDefinition, startingElementIDs []string) ([]bpmn20.FlowNode, error) {
	startingFlowNodes := make([]bpmn20.FlowNode, 0, len(startingElementIDs))
	for _, startingFlowNodeID := range startingElementIDs {
		startNode := processDefinition.Definitions.Process.GetFlowNodeById(startingFlowNodeID)
		if startNode == nil {
			return nil, fmt.Errorf("could not find starting flow node with id %s in process definition %d", startingFlowNodeID, processDefinition.Key)
		}
		startingFlowNodes = append(startingFlowNodes, startNode)
	}
	return startingFlowNodes, nil
}

func (engine *Engine) CancelInstanceByKey(ctx context.Context, instanceKey int64) (retError error) {
	instance, err := engine.persistence.FindProcessInstanceByKey(ctx, instanceKey)
	if err != nil {
		return fmt.Errorf("failed to find process instance %d: %w", instanceKey, err)
	}
	// Check if process is root
	if instance.Type() != runtime.ProcessTypeDefault {
		// Cancel all child process instances
		return fmt.Errorf("cannot cancel process instance %d, it is not a root process", instance.ProcessInstance().Key)
	}
	// a ready instance has started, but has not run yet
	switch instance.ProcessInstance().GetState() {
	case runtime.ActivityStateActive, runtime.ActivityStateFailed, runtime.ActivityStateReady:
	default:
		return fmt.Errorf("cannot cancel process instance %d, it is not in correct state, expected=%v, actual=%v. %w",
			instance.ProcessInstance().Key, runtime.ActivityStateActive, instance.ProcessInstance().State, InvalidStateError)
	}

	batch, err := engine.NewEngineBatch(ctx, instance)
	if err != nil {
		return fmt.Errorf("failed to create engine batch: %w", err)
	}
	defer func() {
		if retError != nil {
			batch.Clear(ctx)
		}
	}()

	err = engine.cancelInstance(ctx, instance, &batch)
	if err != nil {
		return err
	}

	err = batch.Flush(ctx)
	if err != nil {
		return err
	}
	if shouldRearmInstantiatingReceiveTaskSubscriptions(instance.ProcessInstance().State) {
		if rearmErr := engine.rearmInstantiatingReceiveTaskSubscriptions(ctx, instance.ProcessInstance().Definition); rearmErr != nil {
			return fmt.Errorf("failed to re-arm instantiating receive task subscriptions for process instance %d: %w", instance.ProcessInstance().Key, rearmErr)
		}
	}
	return nil
}

// TODO: this method is not counting in that some tokens on elementInstanceIdsToTerminate could have already moved to next elementInstance
// TODO: then elementIdsToStartInstance could create a duplicate token that user didn't mean to duplicate.
func (engine *Engine) ModifyInstance(ctx context.Context, processInstanceKey int64, elementInstanceIdsToTerminate []int64, elementIdsToStartInstance []string, variableContext map[string]interface{}) (pi runtime.ProcessInstance, exTokens []runtime.ExecutionToken, retErr error) {
	processInstance, err := engine.persistence.FindProcessInstanceByKey(ctx, processInstanceKey)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to find process instance %d: %w", processInstanceKey, err)
	}

	ctx, createSpan := engine.tracer.Start(ctx, fmt.Sprintf("modify-instance:%s", processInstance.ProcessInstance().Definition.BpmnProcessId), trace.WithAttributes(
		attribute.Int64(otelPkg.AttributeProcessInstanceKey, processInstance.ProcessInstance().Key),
		attribute.String(otelPkg.AttributeProcessID, processInstance.ProcessInstance().Definition.BpmnProcessId),
		attribute.Int64(otelPkg.AttributeProcessDefinitionKey, processInstance.ProcessInstance().Definition.Key),
	))
	defer createSpan.End()

	batch, err := engine.NewEngineBatch(ctx, processInstance)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create engine batch: %w", err)
	}
	defer func() {
		if retErr != nil {
			batch.Clear(ctx)
		}
	}()

	var activeTokensLeft []runtime.ExecutionToken
	if len(elementInstanceIdsToTerminate) > 0 {
		activeTokensLeft, err = engine.terminateExecutionTokens(ctx, &batch, elementInstanceIdsToTerminate, processInstance)
		if err != nil {
			createSpan.RecordError(err)
			createSpan.SetStatus(codes.Error, err.Error())
			return processInstance, nil, err
		}
	}

	startedTokens, err := engine.startExecutionTokens(ctx, &batch, elementIdsToStartInstance, processInstance)
	if err != nil {
		createSpan.RecordError(err)
		createSpan.SetStatus(codes.Error, err.Error())
		return processInstance, nil, err
	}

	activeTokens := append(activeTokensLeft, startedTokens...)

	for key, value := range variableContext {
		processInstance.ProcessInstance().VariableHolder.SetLocalVariable(key, value)
	}
	err = batch.SaveProcessInstance(ctx, processInstance)
	if err != nil {
		createSpan.RecordError(err)
		createSpan.SetStatus(codes.Error, err.Error())
		return processInstance, nil, err
	}

	err = batch.Flush(ctx)
	if err != nil {
		return processInstance, activeTokens,
			fmt.Errorf("failed to modify process instance %d: %w", processInstance.ProcessInstance().Key, err)
	}

	err = engine.RunProcessInstance(ctx, processInstance, activeTokens)
	if err != nil {
		return processInstance, activeTokens, err
	}

	return processInstance, activeTokens, nil
}

func (engine *Engine) DeleteInstanceVariable(ctx context.Context, processInstanceKey int64, variable string) (runtime.ProcessInstance, error) {
	engine.runningInstances.lockInstance(processInstanceKey)
	instanceUnlocked := false
	defer func() {
		if instanceUnlocked == false {
			engine.runningInstances.unlockInstance(processInstanceKey)
		}
	}()

	processInstance, err := engine.persistence.FindProcessInstanceByKey(ctx, processInstanceKey)
	if err != nil {
		return nil, fmt.Errorf("failed to find process instance %d: %w", processInstanceKey, err)
	}

	ctx, createSpan := engine.tracer.Start(ctx, fmt.Sprintf("delete-instance-variable:%s", processInstance.ProcessInstance().Definition.BpmnProcessId), trace.WithAttributes(
		attribute.Int64(otelPkg.AttributeProcessInstanceKey, processInstance.ProcessInstance().Key),
		attribute.String(otelPkg.AttributeProcessID, processInstance.ProcessInstance().Definition.BpmnProcessId),
		attribute.Int64(otelPkg.AttributeProcessDefinitionKey, processInstance.ProcessInstance().Definition.Key),
	))
	defer createSpan.End()

	batch := engine.persistence.NewBatch()

	processInstance.ProcessInstance().VariableHolder.DeleteLocalVariable(variable)
	err = batch.SaveProcessInstance(ctx, processInstance)
	if err != nil {
		createSpan.RecordError(err)
		createSpan.SetStatus(codes.Error, err.Error())
		return nil, err
	}

	err = batch.Flush(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to delete variable for process instance %d: %w", processInstance.ProcessInstance().Key, err)
	}
	engine.runningInstances.unlockInstance(processInstanceKey)
	instanceUnlocked = true

	return processInstance, nil
}

// FindProcessInstance searches for a given processInstanceKey
// and returns the corresponding processInstanceInfo, or otherwise nil
func (engine *Engine) FindProcessInstance(ctx context.Context, processInstanceKey int64) (runtime.ProcessInstance, error) {
	return engine.persistence.FindProcessInstanceByKey(ctx, processInstanceKey)
}

// FindProcessesById returns all registered processes with given ID
// result array is ordered by version number, from 1 (first) and largest version (last)
func (engine *Engine) FindProcessesById(ctx context.Context, id string) ([]runtime.ProcessDefinition, error) {
	return engine.persistence.FindProcessDefinitionsById(ctx, id)
}
