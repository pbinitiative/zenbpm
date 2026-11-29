package bpmn

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/bpmn20"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
)

// RegisterProcessDefinitionSubscriptions registers the definition-level subscriptions of a process definition:
// the timers and message subscriptions of its start events and instantiating receive tasks, which
// fire the creation of process instances.
//
// Only the latest version of a process owns those subscriptions: a
// definition that is not the latest version of its process (an allocation
// delivered after a newer one) is left without any, and the subscriptions
// older versions still hold are retired in the batch which writes those of
// this one (handOverProcessDefinitionSubscriptions). The registration is
// idempotent: a start element that already has a subscription, in whatever
// state, is not registered again, so a repeated deployment neither schedules
// a start event twice nor re-arms one that already fired.
func (engine *Engine) RegisterProcessDefinitionSubscriptions(ctx context.Context, processDefinitionKey int64) error {
	return engine.registerProcessDefinitionSubscriptions(ctx, processDefinitionKey, nil)
}

// registerProcessDefinitionSubscriptions is RegisterProcessDefinitionSubscriptions
// with what the expressions of the timer start events evaluated to when the
// deployment was checked: see registerProcessDefinitionSubscriptionsLocked.
func (engine *Engine) registerProcessDefinitionSubscriptions(ctx context.Context, processDefinitionKey int64, startTimers []ResolvedStartTimer) error {
	engine.definitionMu.Lock()
	defer engine.definitionMu.Unlock()
	return engine.registerProcessDefinitionSubscriptionsLocked(ctx, processDefinitionKey, startTimers)
}

// registerProcessDefinitionSubscriptionsLocked is RegisterProcessDefinitionSubscriptions
// for callers that already hold definitionMu. The timer of a start event
// whose FEEL expression startTimers covers is created from what it holds; any
// other expression is evaluated.
func (engine *Engine) registerProcessDefinitionSubscriptionsLocked(ctx context.Context, processDefinitionKey int64, startTimers []ResolvedStartTimer) error {
	processDefinition, err := engine.persistence.FindProcessDefinitionByKey(ctx, processDefinitionKey)
	if err != nil {
		return errors.Join(newEngineErrorf("no process definition with key %d was found (prior loaded into the engine)", processDefinitionKey), err)
	}
	latest, err := engine.persistence.FindLatestProcessDefinitionById(ctx, processDefinition.BpmnProcessId)
	if err != nil {
		return fmt.Errorf("failed to find the latest version of process %s before registering subscriptions of definition %d: %w", processDefinition.BpmnProcessId, processDefinitionKey, err)
	}
	if latest.Key != processDefinitionKey {
		return nil
	}
	unregistered, err := engine.unregisteredStartElements(ctx, processDefinition)
	if err != nil {
		return err
	}

	batch := engine.persistence.NewBatch()
	err = engine.createStartEventSubscriptions(ctx, batch, unregistered.Definitions.Process, processDefinition, nil, startTimers)
	if err != nil {
		return fmt.Errorf("failed to create subscriptions for start events of process definition %d: %w", processDefinitionKey, err)
	}

	// Register definition-level message subscriptions for instantiating receive tasks (instantiate="true").
	// Publishing the corresponding message (with a nil correlation key) creates a new process instance that
	// starts at the receive task, similar to a message start event.
	err = engine.createInstantiatingReceiveTaskSubscriptions(ctx, batch, unregistered)
	if err != nil {
		return fmt.Errorf("failed to create subscriptions for instantiating receive tasks of process definition %d: %w", processDefinitionKey, err)
	}

	older, err := engine.olderProcessDefinitions(ctx, processDefinition)
	if err != nil {
		return err
	}
	return engine.handOverProcessDefinitionSubscriptions(ctx, batch, processDefinition, unregistered, older)
}

// putBackTimeout is how long the registration of a definition may take to put
// back the message subscriptions it removed for a write which then failed. It
// does not end with the request, which may be what failed the write.
const putBackTimeout = 10 * time.Second

// handOverProcessDefinitionSubscriptions writes created, the batch which holds
// the definition-level subscriptions the definition has yet to get (those of
// the start elements of pending), and retires those which older versions of
// the process still hold. A deployment which did not leave them to the
// registration retired them when it stored the definition, and nothing is
// found.
//
// The retirement goes in the same batch, so neither is written without the
// other: a registration which fails, whenever it does, leaves the process the
// start events it had.
//
// One case cannot be written that way. The storage gives a message name to one
// subscription at a time, and it decides so ahead of the batch (the pointer of
// the message name), so a name this version takes over from an older one has to
// be free before the batch is written. The message subscriptions of that older
// version are then removed first, and put back when the batch fails, or when
// their removal itself reports an error: it may have been made all the same.
// The timers stay in the batch in any case. What is left is a node which stops
// between the two writes, or a storage which takes neither the batch nor what
// is put back: the message then starts no instance until the deployment is
// repeated.
func (engine *Engine) handOverProcessDefinitionSubscriptions(ctx context.Context, created storage.Batch, definition runtime.ProcessDefinition, pending runtime.ProcessDefinition, older []runtime.ProcessDefinition) error {
	if len(older) == 0 {
		return engine.flushProcessDefinitionSubscriptions(ctx, created, definition)
	}
	olderKeys := make([]int64, 0, len(older))
	for i := range older {
		olderKeys = append(olderKeys, older[i].Key)
	}
	holders, err := engine.holdersOfTakenOverMessageNames(ctx, pending, older)
	if err != nil {
		return err
	}
	if len(holders) == 0 {
		if err := queueProcessDefinitionSubscriptionsRetirement(ctx, created, olderKeys...); err != nil {
			return err
		}
		return engine.flushProcessDefinitionSubscriptions(ctx, created, definition)
	}

	var holderKeys, otherKeys []int64
	var held []runtime.MessageSubscription
	for i := range older {
		if !slices.Contains(holders, older[i].Key) {
			otherKeys = append(otherKeys, older[i].Key)
			continue
		}
		holderKeys = append(holderKeys, older[i].Key)
		subscriptions, err := engine.activeDefinitionMessageSubscriptions(ctx, older[i])
		if err != nil {
			return err
		}
		held = append(held, subscriptions...)
	}
	if err := created.DeleteProcessDefinitionsTimers(ctx, olderKeys); err != nil {
		return fmt.Errorf("failed to delete process definitions timers: %w", err)
	}
	if len(otherKeys) > 0 {
		if err := created.DeleteProcessDefinitionsMessageSubscriptions(ctx, otherKeys); err != nil {
			return fmt.Errorf("failed to delete process definitions message subscriptions: %w", err)
		}
	}
	freed := engine.persistence.NewBatch()
	if err := freed.DeleteProcessDefinitionsMessageSubscriptions(ctx, holderKeys); err != nil {
		return fmt.Errorf("failed to delete process definitions message subscriptions: %w", err)
	}
	if err := freed.Flush(ctx); err != nil {
		// a write may be made although it reports an error
		err = fmt.Errorf("failed to retire the message subscriptions of the older versions of process %s for definition %d: %w", definition.BpmnProcessId, definition.Key, err)
		return engine.putBackAfterFailedWrite(ctx, err, definition, held)
	}
	err = engine.flushProcessDefinitionSubscriptions(ctx, created, definition)
	if err == nil {
		return nil
	}
	return engine.putBackAfterFailedWrite(ctx, err, definition, held)
}

// putBackAfterFailedWrite puts back the message subscriptions of older versions
// which the registration of the definition removed, or tried to remove, for a
// write which failed with writeErr. It returns writeErr, which also says so
// when they could not be put back.
func (engine *Engine) putBackAfterFailedWrite(ctx context.Context, writeErr error, definition runtime.ProcessDefinition, held []runtime.MessageSubscription) error {
	if err := engine.putBackDefinitionMessageSubscriptions(ctx, held); err != nil {
		return fmt.Errorf("%w; the message subscriptions of the older versions of process %s, removed for it, are not put back: %w", writeErr, definition.BpmnProcessId, err)
	}
	return writeErr
}

// flushProcessDefinitionSubscriptions writes the batch of the registration of
// the definition.
func (engine *Engine) flushProcessDefinitionSubscriptions(ctx context.Context, batch storage.Batch, definition runtime.ProcessDefinition) error {
	if err := batch.Flush(ctx); err != nil {
		return fmt.Errorf("failed to flush batch for process definition %d: %w", definition.Key, err)
	}
	return nil
}

// holdersOfTakenOverMessageNames returns the keys of the older versions which
// hold an active definition-level subscription for a message name pending
// subscribes to.
func (engine *Engine) holdersOfTakenOverMessageNames(ctx context.Context, pending runtime.ProcessDefinition, older []runtime.ProcessDefinition) ([]int64, error) {
	var holders []int64
	for _, start := range engine.messageStartsOf(pending) {
		subscription, err := engine.persistence.FindMessageSubscriptionByName(ctx, start.messageName, nil, runtime.ActivityStateActive)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("failed to look up the subscription which holds message %s before registering subscriptions of definition %d: %w", start.messageName, pending.Key, err)
		}
		if _, definitionLevel := subscription.(*runtime.DefinitionMessageSubscription); !definitionLevel {
			continue
		}
		holder := subscription.MessageSubscription().ProcessDefinitionKey
		if slices.Contains(holders, holder) {
			continue
		}
		if slices.ContainsFunc(older, func(version runtime.ProcessDefinition) bool { return version.Key == holder }) {
			holders = append(holders, holder)
		}
	}
	return holders, nil
}

// activeDefinitionMessageSubscriptions returns the definition-level message
// subscriptions of the definition which are armed.
func (engine *Engine) activeDefinitionMessageSubscriptions(ctx context.Context, definition runtime.ProcessDefinition) ([]runtime.MessageSubscription, error) {
	var active []runtime.MessageSubscription
	for _, start := range engine.messageStartsOf(definition) {
		subscription, err := engine.persistence.FindDefinitionMessageSubscription(ctx, definition.Key, start.elementId, start.messageName, runtime.ActivityStateActive)
		if errors.Is(err, storage.ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("failed to look up definition message subscription of element %s of definition %d: %w", start.elementId, definition.Key, err)
		}
		active = append(active, subscription)
	}
	return active, nil
}

// putBackDefinitionMessageSubscriptions saves subscriptions which were removed
// for a write which then failed. A message name which has a subscription is
// left to it: the write may have been made although it reported an error, and
// a removal which reported one may not have been made.
func (engine *Engine) putBackDefinitionMessageSubscriptions(ctx context.Context, subscriptions []runtime.MessageSubscription) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), putBackTimeout)
	defer cancel()
	batch := engine.persistence.NewBatch()
	putBack := false
	for _, subscription := range subscriptions {
		name := subscription.MessageSubscription().Name
		_, err := engine.persistence.FindMessageSubscriptionByName(ctx, name, nil, runtime.ActivityStateActive)
		if err == nil {
			continue
		}
		if !errors.Is(err, storage.ErrNotFound) {
			return fmt.Errorf("failed to look up the subscription which holds message %s: %w", name, err)
		}
		if err := batch.SaveMessageSubscription(ctx, subscription); err != nil {
			return fmt.Errorf("failed to save message subscription %d: %w", subscription.MessageSubscription().Key, err)
		}
		putBack = true
	}
	if !putBack {
		return nil
	}
	return batch.Flush(ctx)
}

// messageStart is an element of a process which a message starts the process
// at: a message start event or an instantiating receive task.
type messageStart struct {
	elementId   string
	messageName string
}

// messageStartsOf lists what a message starts the process of the definition
// at. An element whose message cannot be found in the definition is left out:
// it has no subscription.
func (engine *Engine) messageStartsOf(definition runtime.ProcessDefinition) []messageStart {
	var starts []messageStart
	for _, startEvent := range definition.Definitions.Process.StartEvents {
		for _, eventDefinition := range startEvent.EventDefinitions {
			messageDefinition, ok := eventDefinition.(bpmn20.TMessageEventDefinition)
			if !ok {
				continue
			}
			if name, err := engine.getMessageName(definition, messageDefinition); err == nil {
				starts = append(starts, messageStart{elementId: startEvent.GetId(), messageName: name})
			}
		}
	}
	for _, receiveTask := range findInstantiatingReceiveTasks(&definition.Definitions.Process) {
		name, err := engine.getMessageName(definition, bpmn20.TMessageEventDefinition{MessageRef: receiveTask.MessageRef})
		if err == nil {
			starts = append(starts, messageStart{elementId: receiveTask.GetId(), messageName: name})
		}
	}
	return starts
}

// olderProcessDefinitions returns the versions of the process which are older
// than the definition.
func (engine *Engine) olderProcessDefinitions(ctx context.Context, definition runtime.ProcessDefinition) ([]runtime.ProcessDefinition, error) {
	versions, err := engine.persistence.FindProcessDefinitionsById(ctx, definition.BpmnProcessId)
	if err != nil {
		return nil, fmt.Errorf("failed to find the versions of process %s before registering subscriptions of definition %d: %w", definition.BpmnProcessId, definition.Key, err)
	}
	return slices.DeleteFunc(versions, func(version runtime.ProcessDefinition) bool {
		return version.Version >= definition.Version
	}), nil
}

// unregisteredStartElements returns a copy of the definition whose process keeps
// only the start events and instantiating receive tasks that have no definition-level subscription yet.
func (engine *Engine) unregisteredStartElements(ctx context.Context, definition runtime.ProcessDefinition) (runtime.ProcessDefinition, error) {
	pending := definition
	pending.Definitions.Process.StartEvents = nil
	for _, startEvent := range definition.Definitions.Process.StartEvents {
		registered, err := engine.startEventRegistered(ctx, definition, startEvent)
		if err != nil {
			return runtime.ProcessDefinition{}, err
		}
		if !registered {
			pending.Definitions.Process.StartEvents = append(pending.Definitions.Process.StartEvents, startEvent)
		}
	}
	pending.Definitions.Process.ReceiveTask = nil
	for _, receiveTask := range definition.Definitions.Process.ReceiveTask {
		if !receiveTask.Instantiate {
			continue
		}
		subscription, err := engine.newReceiveTaskDefinitionSubscription(definition, &receiveTask)
		if err != nil {
			return runtime.ProcessDefinition{}, err
		}
		registered, err := engine.definitionMessageSubscriptionExists(ctx, definition.Key, receiveTask.GetId(), subscription.Name)
		if err != nil {
			return runtime.ProcessDefinition{}, err
		}
		if !registered {
			pending.Definitions.Process.ReceiveTask = append(pending.Definitions.Process.ReceiveTask, receiveTask)
		}
	}
	return pending, nil
}

// startEventRegistered reports whether the start event already has a
// definition-level timer or message subscription, in any state.
func (engine *Engine) startEventRegistered(ctx context.Context, definition runtime.ProcessDefinition, startEvent bpmn20.TStartEvent) (bool, error) {
	for _, eventDefinition := range startEvent.EventDefinitions {
		switch eventDefinition := eventDefinition.(type) {
		case bpmn20.TTimerEventDefinition:
			for _, state := range []runtime.TimerState{runtime.TimerStateCreated, runtime.TimerStateTriggered, runtime.TimerStateCancelled} {
				timers, err := engine.persistence.FindProcessDefinitionTimersByElement(ctx, definition.Key, startEvent.GetId(), state)
				if err != nil {
					return false, fmt.Errorf("failed to look up timers of start event %s of definition %d: %w", startEvent.GetId(), definition.Key, err)
				}
				if len(timers) > 0 {
					return true, nil
				}
			}
		case bpmn20.TMessageEventDefinition:
			name, err := engine.getMessageName(definition, eventDefinition)
			if err != nil {
				return false, err
			}
			registered, err := engine.definitionMessageSubscriptionExists(ctx, definition.Key, startEvent.GetId(), name)
			if err != nil || registered {
				return registered, err
			}
		}
	}
	return false, nil
}

// definitionMessageSubscriptionExists reports whether a definition-level
// message subscription exists for the element, whether it is still armed or was already consumed.
func (engine *Engine) definitionMessageSubscriptionExists(ctx context.Context, definitionKey int64, elementId string, name string) (bool, error) {
	for _, state := range []runtime.ActivityState{runtime.ActivityStateActive, runtime.ActivityStateCompleted, runtime.ActivityStateTerminated} {
		_, err := engine.persistence.FindDefinitionMessageSubscription(ctx, definitionKey, elementId, name, state)
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, storage.ErrNotFound) {
			return false, fmt.Errorf("failed to look up definition message subscription of element %s of definition %d: %w", elementId, definitionKey, err)
		}
	}
	return false, nil
}
