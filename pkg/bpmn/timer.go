package bpmn

import (
	"context"
	"fmt"
	"time"

	"github.com/navsmb/datetime"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/bpmn20"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/senseyeio/duration"
)

// createTimerCatchEvent creates the timer of a catch event or of a boundary
// event, and leaves the token waiting. A timeCycle which has no occurrence left
// creates no timer.
//
// onlyTimerLetsTokenGoOn tells that nothing but this timer moves the token on,
// which holds for a catch event the token itself arrived at; the token of an
// activity does not wait for the timer of its boundary event. Where it holds, a
// timeCycle expression which evaluated to a cycle that is over is an error,
// and so an incident to resolve: nothing would ever let the token go on.
func (engine *Engine) createTimerCatchEvent(ctx context.Context, batch *EngineBatch, instance runtime.ProcessInstance, timerDef bpmn20.TTimerEventDefinition, element bpmn20.FlowNode, currentToken runtime.ExecutionToken, onlyTimerLetsTokenGoOn bool) (runtime.ExecutionToken, error) {
	token, _, cycleIsOver, err := engine.createTimerOfCatchEvent(ctx, batch, instance, timerDef, element, currentToken)
	if err == nil && cycleIsOver != nil && onlyTimerLetsTokenGoOn {
		return failedToCreateTimer(token, cycleIsOver)
	}
	return token, err
}

// failedToCreateTimer is what the creation of a timer whose expression did not
// give it a time comes to: the token has failed, with the error of the
// expression.
func failedToCreateTimer(token runtime.ExecutionToken, expressionErr error) (runtime.ExecutionToken, error) {
	token.State = runtime.TokenStateFailed
	return token, fmt.Errorf("failed to create timer: %w", expressionErr)
}

// createTimerOfCatchEvent creates the timer of a catch event, of a boundary
// event or of a branch of an event-based gateway, and leaves the token
// waiting. It reports whether a timer was created: a timeCycle which has no
// occurrence left creates none. For a cycle an expression evaluated to,
// cycleIsOver is then the error this is where nothing else lets the token go
// on, which the caller knows (see createCycleTimer).
func (engine *Engine) createTimerOfCatchEvent(ctx context.Context, batch *EngineBatch, instance runtime.ProcessInstance, timerDef bpmn20.TTimerEventDefinition, element bpmn20.FlowNode, currentToken runtime.ExecutionToken) (token runtime.ExecutionToken, created bool, cycleIsOver error, err error) {
	var timer *runtime.Timer
	switch {
	case timerDef.TimeCycle != nil:
		timer, cycleIsOver, err = engine.createCycleTimer(instance, timerDef, element.GetId(), &currentToken)
	case timerDef.TimeDate != nil:
		timer, err = engine.createDateTimer(instance, timerDef, element.GetId(), &currentToken)
	default:
		timer, err = engine.createDurationTimer(instance, timerDef, element.GetId(), &currentToken)
	}
	if err != nil {
		if isTimerExpressionError(err) {
			token, err = failedToCreateTimer(currentToken, err)
			return token, false, nil, err
		}
		currentToken.State = runtime.TokenStateFailed
		return currentToken, false, nil, fmt.Errorf("failed to create timer %+v: %w", timer, err)
	}
	if timer == nil { // timeCycle with no remaining occurrences
		currentToken.State = runtime.TokenStateWaiting
		return currentToken, false, cycleIsOver, nil
	}
	err = batch.SaveTimer(ctx, *timer)
	if err != nil {
		return currentToken, false, nil, fmt.Errorf("failed to save timer: %w", err)
	}
	batch.AddPostFlushAction(ctx, func() {
		if timerManager := engine.currentTimerManager(); timerManager != nil {
			timerManager.registerTimer(*timer)
		}
	})

	currentToken.State = runtime.TokenStateWaiting
	return currentToken, true, nil, nil
}

// cancelTimer is the single place that cancels a timer.
// If the batch later fails to flush, the DB timer stays in Created state while the in-memory copy is already gone.
// That is recovered automatically: the timer manager puts it back into its waiting list for processing.
func (engine *Engine) cancelTimer(ctx context.Context, batch *EngineBatch, timer runtime.Timer) error {
	timer.TimerState = runtime.TimerStateCancelled
	if err := batch.SaveTimer(ctx, timer); err != nil {
		return fmt.Errorf("failed to save cancelled timer %d: %w", timer.Key, err)
	}
	// Remove the in-memory copy already before the flush (not only in the post-flush action) so
	// its waiter cannot fire and contend on the instance lock while the cancelling batch is still
	// open. The cost is the failed-flush recovery gap described above; do not defer this removal
	// entirely to the post-flush action.
	if timerManager := engine.currentTimerManager(); timerManager != nil {
		timerManager.removeTimer(timer)
	}
	batch.AddPostFlushAction(ctx, func() {
		if timerManager := engine.currentTimerManager(); timerManager != nil {
			timerManager.tombstoneCancelledTimer(timer)
		}
	})
	return nil
}

// cancelProcessInstanceTimers cancels every Created timer of the process instance through cancelTimer,
// including token-less timers such as event-subprocess timer start events.
func (engine *Engine) cancelProcessInstanceTimers(ctx context.Context, batch *EngineBatch, instanceKey int64) error {
	timers, err := engine.persistence.FindProcessInstanceTimers(ctx, instanceKey, runtime.TimerStateCreated)
	if err != nil {
		return fmt.Errorf("failed to find timers for instance %d: %w", instanceKey, err)
	}
	for _, timer := range timers {
		if err := engine.cancelTimer(ctx, batch, timer); err != nil {
			return fmt.Errorf("failed to cancel timer %d for instance %d: %w", timer.Key, instanceKey, err)
		}
	}
	return nil
}

func (engine *Engine) createDurationTimer(
	instance runtime.ProcessInstance,
	timerDef bpmn20.TTimerEventDefinition,
	elementId string,
	token *runtime.ExecutionToken,
) (*runtime.Timer, error) {
	now := time.Now()
	var dueAt time.Time
	var length time.Duration
	if timerDef.TimeDuration.IsExpression() {
		createdAt, evaluated, err := resolveTimeDuration(engine.feelRuntime.Evaluate, elementId, timerDef.TimeDuration, timerVariables(instance))
		if err != nil {
			return nil, err
		}
		now, dueAt = createdAt, evaluated
		length = dueAt.Sub(now)
	} else {
		durationVal, err := findDurationValue(timerDef)
		if err != nil {
			return nil, &BpmnEngineError{Msg: fmt.Sprintf("Error parsing 'timeDuration' value "+
				"from Activity with ID=%s. Error:%s", elementId, err.Error())}
		}
		dueAt = durationVal.Shift(now)
		length = time.Duration(durationVal.TS) * time.Second
	}
	var elementInstanceKey *int64
	if token != nil {
		elementInstanceKey = &token.ElementInstanceKey
	}
	t := runtime.Timer{
		ElementId:            elementId,
		Key:                  engine.generateKey(),
		ElementInstanceKey:   elementInstanceKey,
		ProcessDefinitionKey: instance.ProcessInstance().Definition.Key,
		ProcessInstanceKey:   &instance.ProcessInstance().Key,
		TimerState:           runtime.TimerStateCreated,
		CreatedAt:            now,
		DueAt:                dueAt,
		Duration:             length,
		Token:                token,
	}
	return &t, nil
}

func findDurationValue(timerDef bpmn20.TTimerEventDefinition) (duration.Duration, error) {
	if timerDef.TimeDuration == nil {
		return duration.Duration{}, fmt.Errorf("timerDef.TimeDuration is nil")
	}
	durationStr := timerDef.TimeDuration.Text()
	if durationStr == "" {
		id := "<unknown>"
		if timerDef.Id != nil {
			id = *timerDef.Id
		}
		return duration.Duration{}, newEngineErrorf("Can't find 'timeDuration' value for element with id=%s", id)
	}
	return duration.ParseISO8601(durationStr)
}

// timeDateOf is the moment the timeDate of a timer definition names: what its
// FEEL expression evaluates to against variables, or its literal. The error of
// an expression is a *TimerExpressionError (see isTimerExpressionError); that
// of a literal is the parser's, for the caller to word as it did before.
func (engine *Engine) timeDateOf(timerDef bpmn20.TTimerEventDefinition, elementId string, variables map[string]any) (time.Time, error) {
	if timerDef.TimeDate.IsExpression() {
		return resolveTimeDate(engine.feelRuntime.Evaluate, elementId, timerDef.TimeDate, variables)
	}
	return findStartTime(timerDef)
}

func findStartTime(timerDef bpmn20.TTimerEventDefinition) (time.Time, error) {
	if timerDef.TimeDate == nil {
		return time.Time{}, fmt.Errorf("timerDef.TimeDate is nil")
	}
	timeDateStr := timerDef.TimeDate.Text()
	if timeDateStr == "" {
		id := "<unknown>"
		if timerDef.Id != nil {
			id = *timerDef.Id
		}
		return time.Time{}, newEngineErrorf("Can't find 'timeDate' value for %s with id=%s", bpmn20.ElementTypeStartEvent, id)
	}
	return datetime.ParseLocal(timeDateStr)
}

// createDateTimer builds a runtime.Timer for a timer event definition that uses timeDate.
func (engine *Engine) createDateTimer(
	instance runtime.ProcessInstance,
	timerDef bpmn20.TTimerEventDefinition,
	elementId string,
	token *runtime.ExecutionToken,
) (*runtime.Timer, error) {
	startTime, err := engine.timeDateOf(timerDef, elementId, timerVariables(instance))
	if err != nil {
		if isTimerExpressionError(err) {
			return nil, err
		}
		return nil, &BpmnEngineError{Msg: fmt.Sprintf("Error parsing 'timeDate' value from element with ID=%s. Error:%s", elementId, err.Error())}
	}
	now := time.Now()
	var elementInstanceKey *int64
	if token != nil {
		elementInstanceKey = &token.ElementInstanceKey
	}
	return &runtime.Timer{
		ElementId:            elementId,
		Key:                  engine.generateKey(),
		ElementInstanceKey:   elementInstanceKey,
		ProcessDefinitionKey: instance.ProcessInstance().Definition.Key,
		ProcessInstanceKey:   &instance.ProcessInstance().Key,
		TimerState:           runtime.TimerStateCreated,
		CreatedAt:            now,
		DueAt:                startTime,
		Duration:             startTime.Sub(now),
		Token:                token,
	}, nil
}

// createCycleTimer builds a runtime.Timer for the first iteration of a timer event definition
// that uses timeCycle. Subsequent iterations are scheduled by scheduleNextCycleTimer after each fire.
//
// It returns no timer for a cycle which has no occurrence left. For a literal
// that is all, as it was before. A cycle an expression evaluated to may be
// over because of a variable, a start in the past for one, and where only the
// timer lets the token go on nothing would ever do so: that is an error, and
// so an incident to resolve. Whether it is such a place the caller knows, so
// the error comes back apart, as cycleIsOver, for the caller to raise or to
// leave.
func (engine *Engine) createCycleTimer(
	instance runtime.ProcessInstance,
	timerDef bpmn20.TTimerEventDefinition,
	elementId string,
	token *runtime.ExecutionToken,
) (timer *runtime.Timer, cycleIsOver error, err error) {
	// resolvedCycle is the cycle an expression evaluated to, which the timers
	// of the cycle keep
	spec, resolvedCycle, err := engine.timeCycleOf(timerDef, elementId, "", timerVariables(instance))
	if err != nil {
		if isTimerExpressionError(err) {
			return nil, nil, err
		}
		return nil, nil, &BpmnEngineError{Msg: fmt.Sprintf("Error parsing 'timeCycle' value from element with ID=%s. Error:%s", elementId, err.Error())}
	}
	now := time.Now()
	dueAt, ok := spec.nextDueAt(now, 0, time.Time{})
	if !ok {
		if resolvedCycle != "" {
			return nil, cycleWithoutOccurrence(elementId, timerDef.TimeCycle, resolvedCycle), nil
		}
		return nil, nil, nil
	}
	var elementInstanceKey *int64
	if token != nil {
		elementInstanceKey = &token.ElementInstanceKey
	}
	return &runtime.Timer{
		ElementId:            elementId,
		Key:                  engine.generateKey(),
		ElementInstanceKey:   elementInstanceKey,
		ProcessDefinitionKey: instance.ProcessInstance().Definition.Key,
		ProcessInstanceKey:   &instance.ProcessInstance().Key,
		TimerState:           runtime.TimerStateCreated,
		CreatedAt:            now,
		DueAt:                dueAt,
		Duration:             dueAt.Sub(now),
		Token:                token,
		ResolvedCycle:        resolvedCycle,
	}, nil, nil
}

func (engine *Engine) handleBoundaryTimer(ctx context.Context, batch *EngineBatch, timer runtime.Timer, instance runtime.ProcessInstance, token runtime.ExecutionToken) ([]runtime.ExecutionToken, error) {
	var listener *bpmn20.TBoundaryEvent

	// Boundary timer ElementId is the boundary event's own id, so we can resolve the listener directly by id.
	// This is critical when multiple timer boundary events are attached to the same activity —
	// matching by AttachedToRef would otherwise pick an arbitrary one and break per-boundary cycle repetition tracking.
	for i := range instance.ProcessInstance().Definition.Definitions.Process.BoundaryEvent {
		be := &instance.ProcessInstance().Definition.Definitions.Process.BoundaryEvent[i]
		if be.GetId() != timer.ElementId {
			continue
		}
		if _, ok := be.EventDefinition.(bpmn20.TTimerEventDefinition); ok {
			listener = be
			break
		}
	}
	if listener == nil {
		return nil, fmt.Errorf("failed to find boundary event for timer %s", timer.GetId())
	}

	timer.TimerState = runtime.TimerStateTriggered
	if err := batch.SaveTimer(ctx, timer); err != nil {
		return nil, fmt.Errorf("failed to update timer state for timer %d: %w", timer.Key, err)
	}

	if listener.CancellActivity {
		if err := endInterruptedElementInstance(ctx, batch, instance, token); err != nil {
			return nil, err
		}

		// cancel job
		jobs, err := engine.persistence.GetJobsInStateByTokenKey(ctx, token.Key, []runtime.ActivityState{runtime.ActivityStateActive})
		if err != nil {
			return nil, fmt.Errorf("failed to find job for token %d: %w", token.Key, err)
		}
		for i := range jobs {
			jobs[i].State = runtime.ActivityStateTerminated
			err = batch.SaveJob(ctx, jobs[i])
			if err != nil {
				return nil, fmt.Errorf("failed to save changes to job %d: %w", jobs[i].Key, err)
			}
		}

		err = engine.cancelBoundarySubscriptions(ctx, batch, instance.ProcessInstance().Key, token)
		if err != nil {
			return nil, err
		}
		// cancel all called processes
		calledProcesses, err := engine.persistence.FindProcessInstancesByParentExecutionTokenKey(ctx, token.Key)
		if err != nil {
			return nil, fmt.Errorf("failed to find called processes for token %d: %w", token.Key, err)
		}
		for _, calledProcess := range calledProcesses {
			err := engine.cancelSubProcessInstance(ctx, calledProcess, batch)
			if err != nil {
				return nil, err
			}
		}
	} else {
		timerDef := listener.EventDefinition.(bpmn20.TTimerEventDefinition)
		if timerDef.TimeCycle != nil {
			if err := engine.scheduleNextBoundaryCycleTimer(ctx, batch, listener, timerDef, timer); err != nil {
				return nil, fmt.Errorf("failed to schedule next boundary cycle timer: %w", err)
			}
		}

		token = runtime.ExecutionToken{
			Key:                engine.generateKey(),
			ElementInstanceKey: engine.generateKey(),
			ElementId:          listener.GetId(),
			ProcessInstanceKey: instance.ProcessInstance().Key,
			State:              runtime.TokenStateRunning,
		}
		err := batch.SaveToken(ctx, token)
		if err != nil {
			return nil, err
		}
	}

	variableHolder := runtime.NewVariableHolder(&instance.ProcessInstance().VariableHolder, nil)
	propagatedVariables, err := variableHolder.PropagateMappedOutputsOrAll(listener.Output, nil, engine.evaluateExpression)
	if err != nil {
		return nil, fmt.Errorf("failed to propagate boundary timer output variables for %s: %w", listener.GetId(), err)
	}
	if len(propagatedVariables) > 0 {
		if err := batch.SaveProcessInstance(ctx, instance); err != nil {
			return nil, fmt.Errorf("failed to save process instance %d after boundary timer variable propagation: %w", instance.ProcessInstance().Key, err)
		}
	}

	err = batch.SaveFlowElementInstance(ctx,
		runtime.FlowElementInstance{
			Key:                engine.generateKey(),
			ProcessInstanceKey: instance.ProcessInstance().GetInstanceKey(),
			ElementId:          listener.GetId(),
			ElementType:        string(listener.GetType()),
			CreatedAt:          time.Now(),
			ExecutionTokenKey:  token.Key,
			InputVariables:     nil,
			OutputVariables:    propagatedVariables,
			CompletedAt:        new(time.Now()),
		},
	)
	if err != nil {
		return nil, err
	}

	tokens, err := engine.handleElementTransition(ctx, batch, instance, listener, token)
	if err != nil {
		return nil, fmt.Errorf("failed to handle boundary timer transition %+v: %w", timer, err)
	}
	return tokens, nil
}
