package bpmn

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRegisterProcessDefinitionSubscriptionsIsIdempotent verifies that a
// repeated deployment (a retry, a concurrent identical deployment) does not
// schedule the definition-level start subscriptions a second time.
func TestRegisterProcessDefinitionSubscriptionsIsIdempotent(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinition(ctx, dateStartXML("date-start-process", time.Now().Add(time.Hour)), 100, 1)
	require.NoError(t, err)
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(ctx, 100))
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(ctx, 100))
	assert.Len(t, timersOf(t, store, 100), 1, "a date start event is scheduled once")

	_, err = engine.DeployProcessDefinition(ctx, messageStartXML("message-start-process"), 200, 1)
	require.NoError(t, err)
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(ctx, 200))
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(ctx, 200))
	assert.Len(t, definitionMessageSubscriptionsOf(t, store, 200), 1, "a message start event is subscribed once")
}

// TestRegisterProcessDefinitionSubscriptionsSkipsHistoricalVersions verifies
// that a version delivered after a newer one (an allocation that lost the
// race) is stored but never activated: only the latest version of a process
// owns the definition-level subscriptions.
func TestRegisterProcessDefinitionSubscriptionsSkipsHistoricalVersions(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinition(ctx, timerStartXML("late-process", "PT2H"), 200, 2)
	require.NoError(t, err)
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(ctx, 200))

	_, err = engine.DeployProcessDefinition(ctx, timerStartXML("late-process", "PT1H"), 100, 1)
	require.NoError(t, err)
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(ctx, 100))

	assert.Len(t, timersOf(t, store, 200), 1, "the latest version keeps its subscriptions")
	assert.Empty(t, timersOf(t, store, 100), "a historical version is never activated")
}

// The partition which owns the definition-level subscriptions retires those of
// the previous version only in the batch which writes the new ones. A
// deployment whose start event cannot be registered, here a timer value the
// engine cannot read, is stored like on every other partition, but it does not
// take the start events of the process with it: the previous version keeps its
// timer and its message subscription.
func TestDeploymentWhichFailsToRegisterKeepsTheSubscriptionsOfThePreviousVersion(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	startAt := time.Now().Add(time.Hour)

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndMessageStartXML("scheduled-process", startAt.UTC().Format(time.RFC3339)), 100, 1)
	require.NoError(t, err)
	require.Len(t, timersOf(t, store, 100), 1)
	require.Len(t, definitionMessageSubscriptionsOf(t, store, 100), 1)

	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndMessageStartXML("scheduled-process", "next tuesday"), 200, 2)
	require.ErrorContains(t, err, "process definition 200 is stored, but its subscriptions are not registered")
	require.ErrorContains(t, err, "error parsing 'timeDate' value")

	latest, err := store.FindLatestProcessDefinitionById(ctx, "scheduled-process")
	require.NoError(t, err)
	assert.Equal(t, int64(200), latest.Key, "the definition is stored, as on the partitions which register nothing")
	assert.Empty(t, timersOf(t, store, 200))
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store, 200), "nothing of the failed registration is kept")
	assert.Len(t, timersOf(t, store, 100), 1, "the previous version keeps its timer")
	assert.Len(t, definitionMessageSubscriptionsOf(t, store, 100), 1, "the previous version keeps its message subscription")

	// repeating the deployment fails the same way and takes nothing either
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndMessageStartXML("scheduled-process", "next tuesday"), 200, 2)
	require.Error(t, err)
	assert.Len(t, timersOf(t, store, 100), 1)

	// the next version which registers retires every older one
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndMessageStartXML("scheduled-process", startAt.Add(time.Hour).UTC().Format(time.RFC3339)), 300, 3)
	require.NoError(t, err)
	assert.Empty(t, timersOf(t, store, 100))
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store, 100))
	assert.Len(t, timersOf(t, store, 300), 1)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store, 300), 1)
}

// A partition which registers no subscriptions retires those of the previous
// version when it stores the new one, as it did before.
func TestDeploymentWithoutSubscriptionsRetiresThoseOfThePreviousVersionWhenItIsStored(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndMessageStartXML("scheduled-process", time.Now().Add(time.Hour).UTC().Format(time.RFC3339)), 100, 1)
	require.NoError(t, err)
	require.Len(t, timersOf(t, store, 100), 1)

	_, err = engine.DeployProcessDefinition(ctx, dateAndMessageStartXML("scheduled-process", "next tuesday"), 200, 2)
	require.NoError(t, err)
	assert.Empty(t, timersOf(t, store, 100))
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store, 100))
}

// A registration can also fail when it is written, after every start event was
// read: the storage refuses the batch. The subscriptions of the previous
// version go in that batch, so they are still there, and a repeated deployment
// hands them over.
func TestRegistrationWhichFailsWhenItIsWrittenKeepsTheSubscriptionsOfThePreviousVersion(t *testing.T) {
	startAt := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	tests := []struct {
		name string
		// the message the new version is started by
		messageOfNewVersion string
		// how many batches the deployment of the new version writes
		writes int
	}{
		// the new version subscribes to another message name: one batch holds
		// the definition, one all its subscriptions and the retirement
		{name: "another message name", messageOfNewVersion: "renamed", writes: 2},
		// the storage hands a message name to one subscription at a time, so
		// the subscription of the previous version is removed in a batch of
		// its own, and put back in another
		{name: "the same message name", messageOfNewVersion: "start", writes: 4},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage()}
			engine := NewEngine(EngineWithStorage(store))
			defer engine.Stop()
			ctx := t.Context()

			_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndNamedMessageStartXML("scheduled-process", "start", startAt), 100, 1)
			require.NoError(t, err)
			timers := timersOf(t, store.Storage, 100)
			subscriptions := definitionMessageSubscriptionsOf(t, store.Storage, 100)
			require.Len(t, timers, 1)
			require.Len(t, subscriptions, 1)

			store.refuse(200)
			newVersion := dateAndNamedMessageStartXML("scheduled-process", test.messageOfNewVersion, startAt)
			_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, newVersion, 200, 2)
			require.ErrorContains(t, err, "process definition 200 is stored, but its subscriptions are not registered")
			require.ErrorIs(t, err, errRefusedWrite)
			assert.NotContains(t, err.Error(), "are not put back")
			assert.Equal(t, test.writes, store.flushes)

			assert.Empty(t, timersOf(t, store.Storage, 200))
			assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 200))
			assert.Equal(t, timers, timersOf(t, store.Storage, 100), "the previous version keeps its timer")
			kept := definitionMessageSubscriptionsOf(t, store.Storage, 100)
			require.Len(t, kept, 1, "the previous version keeps its message subscription")
			assert.Equal(t, subscriptions[0].MessageSubscription().Key, kept[0].MessageSubscription().Key)
			assert.Equal(t, runtime.ActivityStateActive, kept[0].MessageSubscription().State)

			// repeated once the storage takes the write, the deployment hands over
			store.refuse()
			_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, newVersion, 200, 2)
			require.NoError(t, err)
			assert.Empty(t, timersOf(t, store.Storage, 100))
			assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
			assert.Len(t, timersOf(t, store.Storage, 200), 1)
			assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)
		})
	}
}

// The same holds for a timer which repeats and for the message of an
// instantiating receive task.
func TestRegistrationWhichFailsWhenItIsWrittenKeepsTheCycleAndTheReceiveTaskOfThePreviousVersion(t *testing.T) {
	store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	xml := cycleStartAndReceiveTaskXML("repeating-process")

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 100, 1)
	require.NoError(t, err)
	timers := timersOf(t, store.Storage, 100)
	subscriptions := definitionMessageSubscriptionsOf(t, store.Storage, 100)
	require.Len(t, timers, 1)
	require.Len(t, subscriptions, 1)
	require.Equal(t, "receive", subscriptions[0].MessageSubscription().ElementId)

	store.refuse(200)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 200, 2)
	require.ErrorIs(t, err, errRefusedWrite)
	assert.Equal(t, timers, timersOf(t, store.Storage, 100), "the previous version keeps its cycle")
	kept := definitionMessageSubscriptionsOf(t, store.Storage, 100)
	require.Len(t, kept, 1, "the previous version keeps the message of its receive task")
	assert.Equal(t, subscriptions[0].MessageSubscription().Key, kept[0].MessageSubscription().Key)
	assert.Empty(t, timersOf(t, store.Storage, 200))
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 200))

	store.refuse()
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 200, 2)
	require.NoError(t, err)
	assert.Empty(t, timersOf(t, store.Storage, 100))
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
	assert.Len(t, timersOf(t, store.Storage, 200), 1)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)
}

// The message subscription which had to be removed ahead of a write is put
// back when the write fails. When the storage refuses that as well, the error
// says so; the timer was never removed, and the next deployment registers the
// new version.
func TestRegistrationWhichFailsWhenItIsWrittenTellsWhenASubscriptionIsNotPutBack(t *testing.T) {
	store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	xml := dateAndMessageStartXML("scheduled-process", time.Now().Add(time.Hour).UTC().Format(time.RFC3339))

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 100, 1)
	require.NoError(t, err)

	store.refuse(100, 200)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 200, 2)
	require.ErrorContains(t, err, "process definition 200 is stored, but its subscriptions are not registered")
	require.ErrorContains(t, err, "the message subscriptions of the older versions of process scheduled-process, removed for it, are not put back")
	assert.Len(t, timersOf(t, store.Storage, 100), 1, "the timer goes with the batch which failed")
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))

	store.refuse()
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 200, 2)
	require.NoError(t, err)
	assert.Empty(t, timersOf(t, store.Storage, 100))
	assert.Len(t, timersOf(t, store.Storage, 200), 1)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)
}

// A write may be made although it reports an error. The message name then has
// the subscription of the new version, and that of the previous one is not put
// back next to it.
func TestRegistrationWhoseWriteWasMadeAfterAllPutsNothingBack(t *testing.T) {
	store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: true}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	xml := dateAndMessageStartXML("scheduled-process", time.Now().Add(time.Hour).UTC().Format(time.RFC3339))

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 100, 1)
	require.NoError(t, err)

	store.refuse(200)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 200, 2)
	require.ErrorIs(t, err, errRefusedWrite)
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
	assert.Empty(t, timersOf(t, store.Storage, 100))
	assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)

	store.refuse()
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 200, 2)
	require.NoError(t, err)
	assert.Len(t, timersOf(t, store.Storage, 200), 1)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)
}

// The removal of that message subscription may itself report an error, and may
// have been made all the same. The subscription is put back then as well, so
// the message keeps starting instances of the previous version; where the
// removal was not made, nothing is put back next to what is still there.
func TestRegistrationWhoseRetirementFailsKeepsTheMessageStartOfThePreviousVersion(t *testing.T) {
	for name, removedAllTheSame := range map[string]bool{
		"the removal was made although it reported an error": true,
		"the removal was not made":                           false,
	} {
		t.Run(name, func(t *testing.T) {
			store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: removedAllTheSame}
			engine := NewEngine(EngineWithStorage(store))
			defer engine.Stop()
			ctx := t.Context()
			xml := dateAndMessageStartXML("scheduled-process", time.Now().Add(time.Hour).UTC().Format(time.RFC3339))

			_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 100, 1)
			require.NoError(t, err)
			timers := timersOf(t, store.Storage, 100)
			subscriptions := definitionMessageSubscriptionsOf(t, store.Storage, 100)
			require.Len(t, timers, 1)
			require.Len(t, subscriptions, 1)

			store.refuseRetirement = true
			_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 200, 2)
			require.ErrorIs(t, err, errRefusedWrite)
			require.ErrorContains(t, err, "failed to retire the message subscriptions of the older versions of process scheduled-process")
			assert.NotContains(t, err.Error(), "are not put back")
			kept := definitionMessageSubscriptionsOf(t, store.Storage, 100)
			require.Len(t, kept, 1, "the previous version keeps its message start event")
			assert.Equal(t, subscriptions[0].MessageSubscription().Key, kept[0].MessageSubscription().Key)
			assert.Equal(t, timers, timersOf(t, store.Storage, 100), "the timer was never removed")
			assert.Empty(t, timersOf(t, store.Storage, 200))
			assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 200))

			store.refuseRetirement = false
			_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 200, 2)
			require.NoError(t, err)
			assert.Empty(t, timersOf(t, store.Storage, 100))
			assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
			assert.Len(t, timersOf(t, store.Storage, 200), 1)
			assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)
		})
	}
}

var errRefusedWrite = errors.New("refused write")

// refusingSubscriptionWrites reports an error for every batch which saves a
// definition-level subscription of a definition it was told to refuse, the way
// a storage does whose write fails: nothing of the batch reaches it, unless
// writeAllTheSame is set.
type refusingSubscriptionWrites struct {
	*inmemory.Storage
	refused         []int64
	writeAllTheSame bool
	// refuseRetirement reports an error for every batch which only removes
	// message subscriptions of definitions, as the one which frees a message
	// name ahead of the registration does
	refuseRetirement bool
	// flushes counts the batches written or refused since refuse was called
	flushes int
}

func (s *refusingSubscriptionWrites) refuse(definitionKeys ...int64) {
	s.refused = definitionKeys
	s.flushes = 0
}

func (s *refusingSubscriptionWrites) NewBatch() storage.Batch {
	return &refusedSubscriptionsBatch{Batch: s.Storage.NewBatch(), store: s}
}

type refusedSubscriptionsBatch struct {
	storage.Batch
	store   *refusingSubscriptionWrites
	refused bool
	// saved and retired tell what the batch holds: a subscription it saves,
	// message subscriptions of definitions it removes
	saved   bool
	retired bool
}

func (b *refusedSubscriptionsBatch) saves(definitionKey int64) {
	b.saved = true
	for _, refused := range b.store.refused {
		b.refused = b.refused || refused == definitionKey
	}
}

func (b *refusedSubscriptionsBatch) DeleteProcessDefinitionsMessageSubscriptions(ctx context.Context, definitionKeys []int64) error {
	b.retired = true
	return b.Batch.DeleteProcessDefinitionsMessageSubscriptions(ctx, definitionKeys)
}

func (b *refusedSubscriptionsBatch) SaveTimer(ctx context.Context, timer runtime.Timer) error {
	b.saves(timer.ProcessDefinitionKey)
	return b.Batch.SaveTimer(ctx, timer)
}

func (b *refusedSubscriptionsBatch) SaveMessageSubscription(ctx context.Context, subscription runtime.MessageSubscription) error {
	b.saves(subscription.MessageSubscription().ProcessDefinitionKey)
	return b.Batch.SaveMessageSubscription(ctx, subscription)
}

func (b *refusedSubscriptionsBatch) Flush(ctx context.Context) error {
	b.store.flushes++
	if b.store.refuseRetirement && b.retired && !b.saved {
		b.refused = true
	}
	if !b.refused {
		return b.Batch.Flush(ctx)
	}
	if b.store.writeAllTheSame {
		if err := b.Batch.Flush(ctx); err != nil {
			return err
		}
	}
	return errRefusedWrite
}

// dateAndMessageStartXML is a process with a timer start event, whose timeDate
// is the given text, and a message start event.
func dateAndMessageStartXML(processID string, timeDate string) []byte {
	return dateAndNamedMessageStartXML(processID, "start-"+processID, timeDate)
}

// dateAndNamedMessageStartXML is dateAndMessageStartXML with the name of the
// message which starts the process.
func dateAndNamedMessageStartXML(processID string, messageName string, timeDate string) []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="defs-%[1]s">
  <bpmn:message id="msg-%[1]s" name="%[3]s" />
  <bpmn:process id="%[1]s" isExecutable="true">
    <bpmn:startEvent id="start-by-message">
      <bpmn:outgoing>message-to-end</bpmn:outgoing>
      <bpmn:messageEventDefinition messageRef="msg-%[1]s" />
    </bpmn:startEvent>
    <bpmn:startEvent id="start-by-timer">
      <bpmn:outgoing>timer-to-end</bpmn:outgoing>
      <bpmn:timerEventDefinition><bpmn:timeDate>%[2]s</bpmn:timeDate></bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:endEvent id="end">
      <bpmn:incoming>message-to-end</bpmn:incoming>
      <bpmn:incoming>timer-to-end</bpmn:incoming>
    </bpmn:endEvent>
    <bpmn:sequenceFlow id="message-to-end" sourceRef="start-by-message" targetRef="end" />
    <bpmn:sequenceFlow id="timer-to-end" sourceRef="start-by-timer" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`, processID, timeDate, messageName))
}

// cycleStartAndReceiveTaskXML is a process which a timer starts every hour and
// which the message of an instantiating receive task starts as well.
func cycleStartAndReceiveTaskXML(processID string) []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="defs-%[1]s">
  <bpmn:message id="msg-%[1]s" name="start-%[1]s" />
  <bpmn:process id="%[1]s" isExecutable="true">
    <bpmn:startEvent id="start-by-timer">
      <bpmn:outgoing>timer-to-end</bpmn:outgoing>
      <bpmn:timerEventDefinition><bpmn:timeCycle>R/PT1H</bpmn:timeCycle></bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:receiveTask id="receive" messageRef="msg-%[1]s" instantiate="true">
      <bpmn:outgoing>receive-to-end</bpmn:outgoing>
    </bpmn:receiveTask>
    <bpmn:endEvent id="end">
      <bpmn:incoming>timer-to-end</bpmn:incoming>
      <bpmn:incoming>receive-to-end</bpmn:incoming>
    </bpmn:endEvent>
    <bpmn:sequenceFlow id="timer-to-end" sourceRef="start-by-timer" targetRef="end" />
    <bpmn:sequenceFlow id="receive-to-end" sourceRef="receive" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`, processID))
}

func dateStartXML(processID string, at time.Time) []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="defs-%[1]s">
  <bpmn:process id="%[1]s" isExecutable="true">
    <bpmn:startEvent id="start">
      <bpmn:outgoing>to-end</bpmn:outgoing>
      <bpmn:timerEventDefinition><bpmn:timeDate>%[2]s</bpmn:timeDate></bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>to-end</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="to-end" sourceRef="start" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`, processID, at.UTC().Format(time.RFC3339)))
}

func messageStartXML(processID string) []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="defs-%[1]s">
  <bpmn:message id="msg-%[1]s" name="start-%[1]s" />
  <bpmn:process id="%[1]s" isExecutable="true">
    <bpmn:startEvent id="start">
      <bpmn:outgoing>to-end</bpmn:outgoing>
      <bpmn:messageEventDefinition messageRef="msg-%[1]s" />
    </bpmn:startEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>to-end</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="to-end" sourceRef="start" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`, processID))
}

func definitionMessageSubscriptionsOf(t *testing.T, store *inmemory.Storage, definitionKey int64) []runtime.MessageSubscription {
	t.Helper()
	var subscriptions []runtime.MessageSubscription
	for _, subscription := range store.MessageSubscriptions {
		if subscription.Type() == runtime.MessageSubscriptionTypeDefinition && subscription.MessageSubscription().ProcessDefinitionKey == definitionKey {
			subscriptions = append(subscriptions, subscription)
		}
	}
	return subscriptions
}
