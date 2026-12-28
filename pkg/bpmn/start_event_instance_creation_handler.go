package bpmn

import (
	"context"
	"errors"
	"fmt"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/bpmn20"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
)

// publishMessageOnInstanceCreation starts a process instance for a message published to a definition-level
// subscription: at the instantiating receive task the subscription belongs to, or else at its message start
// event. It returns the started instance, and an error where the subscription is not active any more.
//
// The subscription of a message start event is not consumed: it stays active until a deployment, an archival
// or a deletion retires it. Any number of messages published at once therefore each start an instance, and
// none finds the subscription taken by another one.
func (engine *Engine) publishMessageOnInstanceCreation(ctx context.Context, message *runtime.DefinitionMessageSubscription, variables map[string]any) (runtime.ProcessInstance, error) {
	processDefinition, err := engine.persistence.FindProcessDefinitionByKey(ctx, message.ProcessDefinitionKey)
	if err != nil {
		return nil, errors.Join(newEngineErrorf("no process definition with key %d", message.ProcessDefinitionKey), err)
	}
	if receiveTask := findReceiveTaskById(&processDefinition.Definitions.Process, message.ElementId); receiveTask != nil && receiveTask.Instantiate {
		return engine.publishMessageOnReceiveTaskInstanceCreation(ctx, message, variables)
	}
	startEvent := findStartEventById(&processDefinition.Definitions.Process, message.ElementId)
	if startEvent == nil {
		return nil, fmt.Errorf("failed to find start event %q on process definition %d", message.ElementId, message.ProcessDefinitionKey)
	}

	// The caller may have read the subscription a while ago. One which is retired after this check still
	// starts an instance, unless its definition is archived (admitInstance).
	if _, err := engine.persistence.FindMessageSubscriptionByKey(ctx, message.Key, runtime.ActivityStateActive); err != nil {
		return nil, errors.Join(newEngineErrorf("failed to find active message subscription: %d", message.Key), err)
	}

	instanceVariables, err := engine.mapStartEventTriggerVariables(*startEvent, variables)
	if err != nil {
		return nil, fmt.Errorf("failed to apply output mappings for start event %s of definition %d: %w", message.ElementId, message.ProcessDefinitionKey, err)
	}
	instance, err := engine.CreateInstanceWithStartingElements(ctx, message.ProcessDefinitionKey, []string{message.ElementId}, instanceVariables, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create process instance for start event %s of definition %d: %w", message.ElementId, message.ProcessDefinitionKey, err)
	}
	return instance, nil
}

func (engine *Engine) mapStartEventTriggerVariables(startEvent bpmn20.TStartEvent, inputVariables map[string]any) (map[string]any, error) {
	instanceVariableHolder := runtime.NewVariableHolder(nil, map[string]any{})
	triggerVariableHolder := runtime.NewVariableHolder(&instanceVariableHolder, inputVariables)

	instanceVariables, err := triggerVariableHolder.PropagateMappedOutputsOrAll(
		startEvent.GetOutputMapping(),
		inputVariables,
		engine.evaluateExpression,
	)
	if err != nil {
		return nil, err
	}
	return instanceVariables, nil
}

// processTimerTriggerOnInstanceCreation activates a (definition-level) timer start event by consuming the given timer,
// registering a fresh timer for follow-up firings and creating a new process instance. A timer which was triggered or
// cancelled before starts nothing, and that is no error: the same timer can be fired more than once.
func (engine *Engine) processTimerTriggerOnInstanceCreation(ctx context.Context, timer runtime.Timer) (*runtime.ProcessInstance, []runtime.ExecutionToken, error) {
	engine.runningInstances.lockInstance(timer.Key)
	defer engine.runningInstances.unlockInstance(timer.Key)

	// Re-read the timer under its lock to confirm we are the first to fire it.
	current, err := engine.persistence.GetTimer(ctx, timer.Key)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, errors.Join(newEngineErrorf("failed to find timer %d", timer.Key), err)
	}
	if current.TimerState == runtime.TimerStateTriggered || current.TimerState == runtime.TimerStateCancelled {
		return nil, nil, nil
	}

	// NOTE: from this point on the timer is persisted as Triggered and its renewal (if any) as Created. If the
	// instance creation fails we return an error, but the consumption is intentionally not rolled back:
	// firing the timer again would risk duplicate process instances.
	variables, err := engine.consumeStartTimer(ctx, current)
	if err != nil {
		return nil, nil, err
	}

	if _, err := engine.CreateInstanceWithStartingElements(ctx, timer.ProcessDefinitionKey, []string{timer.ElementId}, variables, nil); err != nil {
		return nil, nil, fmt.Errorf("failed to create process instance for start event %s of definition %d: %w", timer.ElementId, timer.ProcessDefinitionKey, err)
	}
	return nil, nil, nil
}

// consumeStartTimer marks the timer of a start event triggered and renews it where it is a cycle, in one
// flushed batch, and returns the variables the new instance starts with. A timer whose definition or start event is not found is consumed all the same, so that it is
// not fired forever, and reported as an error.
//
// It holds archivalMu from the read of the definition until the batch is flushed, like the start of an
// instance (admitInstance): an archival which writes its mark meanwhile waits, so that a renewal of an
// archived definition's timer is not written after the archival retired its timers.
func (engine *Engine) consumeStartTimer(ctx context.Context, timer runtime.Timer) (map[string]any, error) {
	engine.archivalMu.RLock()
	defer engine.archivalMu.RUnlock()

	var startEvent *bpmn20.TStartEvent
	processDefinition, startEventErr := engine.persistence.FindProcessDefinitionByKey(ctx, timer.ProcessDefinitionKey)
	if startEventErr != nil {
		startEventErr = errors.Join(newEngineErrorf("no process definition with key %d", timer.ProcessDefinitionKey), startEventErr)
	} else if startEvent = findStartEventById(&processDefinition.Definitions.Process, timer.ElementId); startEvent == nil {
		startEventErr = fmt.Errorf("failed to find start event %q on process definition %d", timer.ElementId, timer.ProcessDefinitionKey)
	}

	variables := map[string]any{}
	// a start event which has a message besides the timer does not map its outputs when the instance runs
	// (applyStartEventOutputMappings)
	if startEvent != nil && isMessageStartEvent(startEvent) {
		var err error
		if variables, err = engine.mapStartEventTriggerVariables(*startEvent, variables); err != nil {
			return nil, fmt.Errorf("failed to apply output mappings for start event %s of definition %d: %w", timer.ElementId, timer.ProcessDefinitionKey, err)
		}
	}

	batch := engine.persistence.NewBatch()
	timer.TimerState = runtime.TimerStateTriggered
	if err := batch.SaveTimer(ctx, timer); err != nil {
		return nil, fmt.Errorf("failed to update timer state for timer %d: %w", timer.Key, err)
	}
	batch.AddPostFlushAction(ctx, func() {
		engine.recordTimerMetric(ctx, timer)
	})

	// a timer of an archived definition which fired before its retirement is
	// consumed but not renewed, and starts no instance (CreateInstanceWithStartingElements)
	if startEvent != nil && processDefinition.ArchivedAt == nil {
		if err := engine.renewStartTimer(ctx, batch, *startEvent, timer); err != nil {
			return nil, err
		}
	}

	if err := batch.Flush(ctx); err != nil {
		return nil, fmt.Errorf("failed to flush start event timer consumption batch (timer=%d, definition=%d): %w", timer.Key, timer.ProcessDefinitionKey, err)
	}
	return variables, startEventErr
}

// renewStartTimer creates the next timer of a start event with a timeCycle, on the batch which writes the
// Triggered state of the timer that fired. createCycleStartTimer is told of that one, as it still finds it
// persisted as Created, and creates nothing once the configured number of repetitions has been consumed.
// timeDate / timeDuration timers are one-shot per BPMN semantics and are not renewed.
func (engine *Engine) renewStartTimer(ctx context.Context, batch storage.Batch, startEvent bpmn20.TStartEvent, triggered runtime.Timer) error {
	for _, eventDefinition := range startEvent.EventDefinitions {
		timerDefinition, ok := eventDefinition.(bpmn20.TTimerEventDefinition)
		if !ok || timerDefinition.TimeCycle == nil {
			continue
		}
		if err := engine.createTimerStartEventTimers(ctx, batch, timerDefinition, startEvent, triggered.ProcessDefinitionKey, nil, &triggered.Key, nil); err != nil {
			return fmt.Errorf("failed to re-create cycle timer for start event %s of definition %d: %w", startEvent.GetId(), triggered.ProcessDefinitionKey, err)
		}
	}
	return nil
}

func isMessageStartEvent(startEvent *bpmn20.TStartEvent) bool {
	for _, eventDefinition := range startEvent.EventDefinitions {
		if _, ok := eventDefinition.(bpmn20.TMessageEventDefinition); ok {
			return true
		}
	}
	return false
}

func findStartEventById(process *bpmn20.TProcess, id string) *bpmn20.TStartEvent {
	for i := range process.StartEvents {
		if process.StartEvents[i].GetId() == id {
			return &process.StartEvents[i]
		}
	}
	return nil
}
