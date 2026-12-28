package bpmn

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/bpmn20"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
)

func findReceiveTaskById(process *bpmn20.TProcess, id string) *bpmn20.TReceiveTask {
	for i := range process.ReceiveTask {
		if process.ReceiveTask[i].GetId() == id {
			return &process.ReceiveTask[i]
		}
	}
	return nil
}

func findInstantiatingReceiveTasks(process *bpmn20.TProcess) []*bpmn20.TReceiveTask {
	result := make([]*bpmn20.TReceiveTask, 0)
	for i := range process.ReceiveTask {
		if process.ReceiveTask[i].Instantiate {
			result = append(result, &process.ReceiveTask[i])
		}
	}
	return result
}

func hasPlainStartEvent(process *bpmn20.TProcess) bool {
	for i := range process.StartEvents {
		if len(process.StartEvents[i].EventDefinitions) == 0 {
			return true
		}
	}
	return false
}

func shouldRearmInstantiatingReceiveTaskSubscriptions(state runtime.ActivityState) bool {
	return state == runtime.ActivityStateCompleted ||
		state == runtime.ActivityStateTerminated ||
		state == runtime.ActivityStateFailed
}

// newReceiveTaskDefinitionSubscription builds the process-definition-level message subscription that backs an instantiating receive task.
func (engine *Engine) newReceiveTaskDefinitionSubscription(
	processDefinition runtime.ProcessDefinition,
	receiveTask *bpmn20.TReceiveTask,
) (*runtime.DefinitionMessageSubscription, error) {
	messageName, err := engine.getMessageName(processDefinition, bpmn20.TMessageEventDefinition{MessageRef: receiveTask.MessageRef})
	if err != nil {
		return nil, fmt.Errorf("failed to resolve message name for instantiating receive task %s: %w", receiveTask.GetId(), err)
	}
	return &runtime.DefinitionMessageSubscription{
		MessageSubscriptionData: runtime.MessageSubscriptionData{
			Key:                  engine.generateKey(),
			ElementId:            receiveTask.GetId(),
			Name:                 messageName,
			State:                runtime.ActivityStateActive,
			ProcessDefinitionKey: processDefinition.Key,
			CreatedAt:            time.Now(),
		},
	}, nil
}

// createInstantiatingReceiveTaskSubscriptions registers a process-definition-level message subscription for
// every instantiating receive task (instantiate="true") of the given process definition.
func (engine *Engine) createInstantiatingReceiveTaskSubscriptions(
	ctx context.Context,
	batch storage.Batch,
	processDefinition runtime.ProcessDefinition,
) error {
	for _, receiveTask := range findInstantiatingReceiveTasks(&processDefinition.Definitions.Process) {
		subscription, err := engine.newReceiveTaskDefinitionSubscription(processDefinition, receiveTask)
		if err != nil {
			return err
		}
		if err := batch.SaveMessageSubscription(ctx, subscription); err != nil {
			return fmt.Errorf("failed to save definition message subscription for instantiating receive task %s of definition %d: %w", receiveTask.GetId(), processDefinition.Key, err)
		}
	}
	return nil
}

// publishMessageOnReceiveTaskInstanceCreation activates a (definition-level) message subscription that belongs
// to an instantiating receive task. It consumes the subscription and creates a new process instance that starts at the receive task.
// It returns that instance.
//
// The task has one active instance at a time: the subscription is not renewed with its consumption, but armed
// again when that instance ends or fails (rearmInstantiatingReceiveTaskSubscriptions). A publication which finds
// it consumed by a concurrent one can start nothing and gets an error which wraps storage.ErrNotFound, as one
// which comes later does.
//
// The instance is locked from its creation until the message is applied to it. Its receive task registers a
// subscription of its own meanwhile, which another publication of the message would take otherwise.
func (engine *Engine) publishMessageOnReceiveTaskInstanceCreation(ctx context.Context, message *runtime.DefinitionMessageSubscription, variables map[string]any) (runtime.ProcessInstance, error) {
	engine.runningInstances.lockInstance(message.Key)
	defer engine.runningInstances.unlockInstance(message.Key)

	// Re-fetch under the trigger lock to confirm we are the winner.
	refreshed, err := engine.persistence.FindMessageSubscriptionByKey(ctx, message.Key, runtime.ActivityStateActive)
	if err != nil {
		return nil, errors.Join(newEngineErrorf("failed to find active definition message subscription: %d", message.Key), err)
	}
	defSub, ok := refreshed.(*runtime.DefinitionMessageSubscription)
	if !ok {
		return nil, fmt.Errorf("expected DefinitionMessageSubscription for key %d, got %T", message.Key, refreshed)
	}

	var instance runtime.ProcessInstance
	var tokens []runtime.ExecutionToken
	err = engine.admitInstance(ctx, defSub.ProcessDefinitionKey, func(batch storage.Batch, processDefinition *runtime.ProcessDefinition) error {
		// consumed with the save of the instance: where that fails, the subscription stays active
		consumed := *defSub
		consumed.State = runtime.ActivityStateCompleted
		if err := batch.SaveMessageSubscription(ctx, &consumed); err != nil {
			return fmt.Errorf("failed to save definition message subscription %d: %w", defSub.Key, err)
		}
		created, createdTokens, err := engine.saveInstanceWithStartingElements(ctx, batch, processDefinition, []string{defSub.ElementId}, variables)
		if err != nil {
			return err
		}
		engine.runningInstances.lockInstance(created.ProcessInstance().Key)
		instance, tokens = created, createdTokens
		return nil
	})
	if instance != nil {
		defer engine.runningInstances.unlockInstance(instance.ProcessInstance().Key)
	}
	if err != nil {
		return nil, fmt.Errorf("failed to create process instance for instantiating receive task %s of definition %d: %w", defSub.ElementId, defSub.ProcessDefinitionKey, err)
	}

	if err := engine.runInstantiatingReceiveTaskLocked(ctx, instance, tokens, defSub.ElementId, variables); err != nil {
		err = fmt.Errorf("failed to complete instantiating receive task %s for process instance %d of definition %d: %w", defSub.ElementId, instance.ProcessInstance().Key, defSub.ProcessDefinitionKey, err)
		if rearmErr := engine.rearmInstantiatingReceiveTaskSubscriptions(ctx, instance.ProcessInstance().Definition); rearmErr != nil {
			err = fmt.Errorf("%w; additionally failed to re-arm subscription: %w", err, rearmErr)
		}
		return nil, err
	}
	return instance, nil
}

// runInstantiatingReceiveTaskLocked runs a new instance to its instantiating receive task, applies the message
// which started the instance to the task, and runs the instance on. The caller holds the lock of the instance.
func (engine *Engine) runInstantiatingReceiveTaskLocked(ctx context.Context, instance runtime.ProcessInstance, tokens []runtime.ExecutionToken, receiveTaskID string, variables map[string]any) error {
	// the instance is saved: a caller which leaves must not strand it before its message
	ctx, cancel := engine.continuationContext(ctx)
	defer cancel()

	engine.recordProcessInstanceStart(ctx, instance)
	if err := engine.runProcessInstanceHoldingLock(ctx, instance, tokens); err != nil {
		return fmt.Errorf("failed to run process instance %d: %w", instance.ProcessInstance().Key, err)
	}
	if instance.ProcessInstance().State == runtime.ActivityStateTerminated {
		// cancelled instead of run, as its definition was archived meanwhile (runAdmittedInstance)
		return nil
	}
	return engine.completeInstantiatingReceiveTaskLocked(ctx, instance, receiveTaskID, variables)
}

// completeInstantiatingReceiveTaskLocked correlates the triggering message onto the receive task's own message
// subscription of a freshly instantiated process instance, driving the token past the receive task. The caller
// holds the lock of the instance.
func (engine *Engine) completeInstantiatingReceiveTaskLocked(ctx context.Context, instance runtime.ProcessInstance, receiveTaskID string, variables map[string]any) error {
	processInstanceKey := instance.ProcessInstance().Key
	receiveTask := findReceiveTaskById(&instance.ProcessInstance().Definition.Definitions.Process, receiveTaskID)
	if receiveTask == nil {
		return fmt.Errorf("failed to find instantiating receive task %s in process definition %d", receiveTaskID, instance.ProcessInstance().Definition.Key)
	}

	subscriptions, err := engine.persistence.FindProcessInstanceMessageSubscriptions(ctx, processInstanceKey, runtime.ActivityStateActive)
	if err != nil {
		return fmt.Errorf("failed to find active message subscriptions for process instance %d: %w", processInstanceKey, err)
	}
	for _, subscription := range subscriptions {
		tokenSub, ok := subscription.(*runtime.TokenMessageSubscription)
		if !ok || tokenSub.MessageSubscription().ElementId != receiveTaskID {
			continue
		}
		owns, err := engine.receiveTaskOwnsSubscription(ctx, instance, receiveTask, tokenSub)
		if err != nil {
			return fmt.Errorf("failed to resolve receive task subscription for instantiating receive task %s in process instance %d: %w", receiveTaskID, processInstanceKey, err)
		}
		if !owns {
			continue
		}
		batch, err := engine.NewEngineBatchClean()
		if err != nil {
			return fmt.Errorf("failed to create engine batch: %w", err)
		}
		tokens, err := engine.applyMessageToTokenLocked(ctx, &batch, tokenSub, instance, variables)
		if err != nil {
			batch.Clear(ctx)
			return err
		}
		return engine.runProcessInstanceHoldingLock(ctx, instance, tokens)
	}
	return fmt.Errorf("no active message subscription found for instantiating receive task %s in process instance %d", receiveTaskID, processInstanceKey)
}

// rearmInstantiatingReceiveTaskSubscriptions re-creates the process-definition-level message subscriptions for
// the instantiating receive tasks of the given definition once a process instance is no longer active. A task
// which another active instance started at is left alone: it is armed again when that instance ends.
func (engine *Engine) rearmInstantiatingReceiveTaskSubscriptions(ctx context.Context, processDefinition *runtime.ProcessDefinition) error {
	if processDefinition == nil {
		return nil
	}
	receiveTasks := findInstantiatingReceiveTasks(&processDefinition.Definitions.Process)
	if len(receiveTasks) == 0 {
		return nil
	}

	engine.instantiatingRearmMu.Lock()
	defer engine.instantiatingRearmMu.Unlock()

	batch := engine.persistence.NewBatch()
	rearmed := false
	for _, receiveTask := range receiveTasks {
		didRearm, err := engine.queueInstantiatingReceiveTaskRearm(ctx, batch, processDefinition, receiveTask)
		if err != nil {
			return err
		}
		rearmed = rearmed || didRearm
	}
	if !rearmed {
		return nil
	}
	return batch.Flush(ctx)
}

func (engine *Engine) rearmInstantiatingReceiveTaskSubscription(ctx context.Context, processDefinition *runtime.ProcessDefinition, receiveTask *bpmn20.TReceiveTask) error {
	if processDefinition == nil || receiveTask == nil {
		return nil
	}
	engine.instantiatingRearmMu.Lock()
	defer engine.instantiatingRearmMu.Unlock()

	batch := engine.persistence.NewBatch()
	rearmed, err := engine.queueInstantiatingReceiveTaskRearm(ctx, batch, processDefinition, receiveTask)
	if err != nil {
		return err
	}
	if !rearmed {
		return nil
	}
	return batch.Flush(ctx)
}

func (engine *Engine) queueInstantiatingReceiveTaskRearm(ctx context.Context, batch storage.Batch, processDefinition *runtime.ProcessDefinition, receiveTask *bpmn20.TReceiveTask) (bool, error) {
	// the definition an instance carries may predate the archival of the
	// definition, which is read again: an archived definition starts no instance
	current, err := engine.persistence.FindProcessDefinitionByKey(ctx, processDefinition.Key)
	if err != nil {
		return false, errors.Join(newEngineErrorf("failed to look up process definition %d before re-arming receive task %s", processDefinition.Key, receiveTask.GetId()), err)
	}
	if current.ArchivedAt != nil {
		return false, nil
	}
	activeInstances, err := engine.persistence.FindActiveProcessInstancesByDefinitionKeyAndStartElementId(ctx, processDefinition.Key, receiveTask.GetId())
	if err != nil {
		return false, errors.Join(newEngineErrorf("failed to look up active process instances of definition %d started at receive task %s", processDefinition.Key, receiveTask.GetId()), err)
	}
	if len(activeInstances) > 0 {
		return false, nil
	}
	subscription, err := engine.newReceiveTaskDefinitionSubscription(*processDefinition, receiveTask)
	if err != nil {
		return false, err
	}
	existing, err := engine.persistence.FindDefinitionMessageSubscription(ctx, processDefinition.Key, receiveTask.GetId(), subscription.Name, runtime.ActivityStateActive)
	if err != nil && !errors.Is(err, storage.ErrNotFound) {
		return false, errors.Join(newEngineErrorf("failed to look up definition message subscription for receive task %s (%s)", receiveTask.GetId(), subscription.Name), err)
	}
	if existing != nil {
		// A definition subscription is already active (e.g. re-armed by another instance); nothing to do.
		return false, nil
	}
	if err := batch.SaveMessageSubscription(ctx, subscription); err != nil {
		return false, fmt.Errorf("failed to re-arm definition message subscription for instantiating receive task %s of definition %d: %w", receiveTask.GetId(), processDefinition.Key, err)
	}
	return true, nil
}
