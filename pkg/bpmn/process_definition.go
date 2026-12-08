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
// Only the latest version of a process which is not archived owns those
// subscriptions: an archived definition, or one that is not the latest version
// of its process (an allocation delivered after a newer one), is left without
// any, and the subscriptions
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
	if processDefinition.ArchivedAt != nil {
		// an archived definition starts no instance
		return nil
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

	batch := &registrationBatch{Batch: engine.persistence.NewBatch()}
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

// registrationBatch is the batch of the registration of a definition. It notes
// the keys of the message subscriptions it saves, which no other write has: by
// them the registration tells whether the batch was written when the storage
// reported an error for it (registrationWritten).
type registrationBatch struct {
	storage.Batch
	messageSubscriptionKeys []int64
}

func (batch *registrationBatch) SaveMessageSubscription(ctx context.Context, subscription runtime.MessageSubscription) error {
	if err := batch.Batch.SaveMessageSubscription(ctx, subscription); err != nil {
		return err
	}
	batch.messageSubscriptionKeys = append(batch.messageSubscriptionKeys, subscription.MessageSubscription().Key)
	return nil
}

// putBackTimeout is how long the registration of a definition may take to
// look up whether a write which reported an error was made, and as long again
// to put back the message subscriptions it removed for it. Neither ends with
// the request, which may be what failed the write.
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
// their removal itself reports an error: it may have been made all the same,
// which is looked up for each of them (putBackDefinitionMessageSubscriptions).
// So may the batch. It is looked up before anything is put back, and where it
// was written nothing is: the older version would get back the message names
// this one no longer subscribes to, next to the start events which replaced it
// (putBackUnlessRegistered). The timers stay in the batch in any case. What is
// left is a node which stops between the two writes, or a storage which takes
// neither the batch nor what is put back, or does not tell which of them it
// took: the message then starts no instance until the deployment is repeated.
//
// A batch which reports an error and was written all the same is a
// registration which is done, on whichever way it was written: no error is
// returned for it (flushProcessDefinitionSubscriptions).
//
// The batch is one write as far as the rows of the subscriptions and timers
// go. The storage of a partition also keeps a pointer for each message name,
// which it writes ahead of the batch and which a batch that fails leaves
// behind.
func (engine *Engine) handOverProcessDefinitionSubscriptions(ctx context.Context, created *registrationBatch, definition runtime.ProcessDefinition, pending runtime.ProcessDefinition, older []runtime.ProcessDefinition) error {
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
	err = engine.writeProcessDefinitionSubscriptions(ctx, created, definition)
	if err == nil {
		return nil
	}
	return engine.putBackUnlessRegistered(ctx, err, definition, created.messageSubscriptionKeys, held)
}

// putBackUnlessRegistered is putBackAfterFailedWrite for the batch of the
// registration itself, which reported writeErr and may have been written all
// the same. The definition then holds its subscriptions and the older versions
// lost theirs with them, as the registration meant: nothing is put back, and
// the registration is done, so no error is returned for it. Putting back by
// message name alone would not do. A name the definition took over is held by
// it, but one it dropped is free, and the older version would be started by it
// again, beside the definition which replaced it.
//
// Where the storage does not tell whether the batch was written, nothing is
// put back either: a message which starts no instance until the deployment is
// repeated is the lesser harm, and the error says so.
func (engine *Engine) putBackUnlessRegistered(ctx context.Context, writeErr error, definition runtime.ProcessDefinition, saved []int64, held []runtime.MessageSubscription) error {
	registered, err := engine.registrationWritten(ctx, saved)
	if err != nil {
		return fmt.Errorf("%w; whether it was made all the same is not known, so the message subscriptions of the older versions of process %s, removed for it, are not put back: %w", writeErr, definition.BpmnProcessId, err)
	}
	if registered {
		engine.warnRegisteredDespiteWriteError(definition, writeErr)
		return nil
	}
	return engine.putBackAfterFailedWrite(ctx, writeErr, definition, held)
}

// warnRegisteredDespiteWriteError notes a registration which is done although
// its write reported an error, which is not returned for it.
func (engine *Engine) warnRegisteredDespiteWriteError(definition runtime.ProcessDefinition, writeErr error) {
	engine.logger.Warn("the subscriptions of a process definition are registered although their write reported an error",
		"processDefinition", definition.Key, "bpmnProcessId", definition.BpmnProcessId, "err", writeErr)
}

// registrationWritten reports whether the batch of a registration was written,
// which reported an error. saved are the keys of the message subscriptions the
// batch saves: there is one at least where a message name was taken over.
//
// A batch is written as a whole, so one subscription tells for all of them: it
// is there or it is not, and the first answer the storage gives decides. One
// it fails to give is asked of the next subscription. The subscriptions are
// looked up by their keys, which only this batch writes. The element and the
// name would not do: the definition is stored by now, so an instance of it may
// run, and when it is over it arms the instantiating receive tasks of the
// definition again, under another mutex than the registration holds
// (rearmInstantiatingReceiveTaskSubscriptions).
//
// The look-up does not end with the request, which may be what failed the
// write.
func (engine *Engine) registrationWritten(ctx context.Context, saved []int64) (bool, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), putBackTimeout)
	defer cancel()
	var unanswered []error
	for _, key := range saved {
		written, err := engine.messageSubscriptionWritten(ctx, key)
		if err == nil {
			return written, nil
		}
		unanswered = append(unanswered, err)
	}
	if len(unanswered) == 0 {
		return false, errors.New("the registration saved no message subscription to look up")
	}
	return false, errors.Join(unanswered...)
}

// messageSubscriptionWritten reports whether the storage holds the message
// subscription, armed or consumed since. A storage whose reads may be behind
// its writes is asked for what it has committed
// (storage.CommittedMessageSubscriptionReader): a write which reports an error
// may be on its way still, and a read which does not wait for it would take it
// for one which was not made.
func (engine *Engine) messageSubscriptionWritten(ctx context.Context, key int64) (bool, error) {
	find := engine.persistence.FindMessageSubscriptionByKey
	if committed, ok := engine.persistence.(storage.CommittedMessageSubscriptionReader); ok {
		find = committed.FindCommittedMessageSubscriptionByKey
	}
	for _, state := range []runtime.ActivityState{runtime.ActivityStateActive, runtime.ActivityStateCompleted, runtime.ActivityStateTerminated} {
		_, err := find(ctx, key, state)
		if err == nil {
			return true, nil
		}
		if !errors.Is(err, storage.ErrNotFound) {
			return false, fmt.Errorf("failed to look up message subscription %d: %w", key, err)
		}
	}
	return false, nil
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
// the definition where nothing has to be undone when it fails. A batch which
// reports an error and is found written all the same (registrationWritten) is
// a registration which is done, and no error is returned for it. The error of
// the write is returned where the batch is not found, where the storage does
// not tell, and where the batch saves no message subscription to tell by, as
// one of timers alone.
func (engine *Engine) flushProcessDefinitionSubscriptions(ctx context.Context, batch *registrationBatch, definition runtime.ProcessDefinition) error {
	writeErr := engine.writeProcessDefinitionSubscriptions(ctx, batch, definition)
	if writeErr == nil {
		return nil
	}
	if written, err := engine.registrationWritten(ctx, batch.messageSubscriptionKeys); err == nil && written {
		engine.warnRegisteredDespiteWriteError(definition, writeErr)
		return nil
	}
	return writeErr
}

// writeProcessDefinitionSubscriptions writes the batch of the registration of
// the definition, and returns the error the storage reports for it: the batch
// may have been written all the same.
func (engine *Engine) writeProcessDefinitionSubscriptions(ctx context.Context, batch storage.Batch, definition runtime.ProcessDefinition) error {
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
// for a write which then failed, or whose removal itself reported an error and
// may not have been made.
//
// What became of the removal is asked of what the storage has committed, for
// each subscription by its key (messageSubscriptionWritten): a read which may
// be behind the writes would still show a subscription whose removal is on
// its way, and leave its message name without one once the removal lands. A
// subscription which is still there is left alone. One which is gone is put
// back, and so is one the storage does not tell of: saved again where it was
// not removed, it is what it was.
//
// A message name another subscription holds is left to it in any case.
func (engine *Engine) putBackDefinitionMessageSubscriptions(ctx context.Context, subscriptions []runtime.MessageSubscription) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), putBackTimeout)
	defer cancel()
	batch := engine.persistence.NewBatch()
	putBack := false
	var untold []error
	for _, subscription := range subscriptions {
		data := subscription.MessageSubscription()
		kept, err := engine.messageSubscriptionWritten(ctx, data.Key)
		if err != nil {
			untold = append(untold, err)
		} else if kept {
			continue
		}
		holder, err := engine.persistence.FindMessageSubscriptionByName(ctx, data.Name, nil, runtime.ActivityStateActive)
		if err != nil && !errors.Is(err, storage.ErrNotFound) {
			return errors.Join(append(untold, fmt.Errorf("failed to look up the subscription which holds message %s: %w", data.Name, err))...)
		}
		if err == nil && holder.MessageSubscription().Key != data.Key {
			continue
		}
		if err := batch.SaveMessageSubscription(ctx, subscription); err != nil {
			return errors.Join(append(untold, fmt.Errorf("failed to save message subscription %d: %w", data.Key, err))...)
		}
		putBack = true
	}
	if !putBack {
		return nil
	}
	if err := batch.Flush(ctx); err != nil {
		// with what the storage did not tell, which may be why
		return errors.Join(append(untold, err)...)
	}
	return nil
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
