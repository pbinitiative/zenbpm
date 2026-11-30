package bpmn

import (
	"context"
	"errors"
	"fmt"
	"strings"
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
// back next to it. The registration is done, so the deployment reports no
// error for it.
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
	require.NoError(t, err, "the subscriptions are registered")
	assert.Equal(t, 3, store.flushes, "the definition, the removal and the registration: nothing is put back")
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
	assert.Empty(t, timersOf(t, store.Storage, 100))
	assert.Len(t, timersOf(t, store.Storage, 200), 1)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)

	store.refuse()
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 200, 2)
	require.NoError(t, err)
	assert.Len(t, timersOf(t, store.Storage, 200), 1)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)
}

// A new version may drop a message start event of the previous one. When its
// write is made although it reports an error, the name it dropped has no
// subscription, yet that of the previous version is not put back for it: the
// message would start the version which was replaced, beside the new one.
func TestRegistrationWhoseWriteWasMadeAfterAllPutsBackNoMessageNameTheNewVersionDropped(t *testing.T) {
	store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: true}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared", "legacy"), 100, 1)
	require.NoError(t, err)
	require.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 100), 2)

	store.refuse(200)
	newVersion := messageStartsXML("renamed-process", "shared")
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, newVersion, 200, 2)
	require.NoError(t, err, "the subscriptions are registered")
	assert.Equal(t, 3, store.flushes, "the definition, the removal and the registration: nothing is put back")
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100), "the previous version is started by no message")
	registered := definitionMessageSubscriptionsOf(t, store.Storage, 200)
	require.Len(t, registered, 1)
	assert.Equal(t, "shared", registered[0].MessageSubscription().Name)
	_, err = store.FindMessageSubscriptionByName(ctx, "legacy", nil, runtime.ActivityStateActive)
	assert.ErrorIs(t, err, storage.ErrNotFound, "the message the new version dropped starts nothing")

	store.refuse()
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, newVersion, 200, 2)
	require.NoError(t, err)
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
	assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)
}

// The same deployment whose write was not made puts back both message start
// events of the previous version, also the one the new version drops.
func TestRegistrationWhichFailsWhenItIsWrittenPutsBackTheMessageNameTheNewVersionDrops(t *testing.T) {
	store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared", "legacy"), 100, 1)
	require.NoError(t, err)

	store.refuse(200)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared"), 200, 2)
	require.ErrorIs(t, err, errRefusedWrite)
	assert.NotContains(t, err.Error(), "are not put back")
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 200))
	var names []string
	for _, subscription := range definitionMessageSubscriptionsOf(t, store.Storage, 100) {
		assert.Equal(t, runtime.ActivityStateActive, subscription.MessageSubscription().State)
		names = append(names, subscription.MessageSubscription().Name)
	}
	assert.ElementsMatch(t, []string{"shared", "legacy"}, names)
}

// Where the storage does not tell whether the write was made, nothing is put
// back, as it may have been: the error says so, and the repeated deployment
// registers the new version.
func TestRegistrationWhoseWriteCannotBeLookedUpPutsNothingBack(t *testing.T) {
	for name, writtenAllTheSame := range map[string]bool{
		"the write was made although it reported an error": true,
		"the write was not made":                           false,
	} {
		t.Run(name, func(t *testing.T) {
			store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: writtenAllTheSame, unreadableAfterRefusal: true}
			engine := NewEngine(EngineWithStorage(store))
			defer engine.Stop()
			ctx := t.Context()

			_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared", "legacy"), 100, 1)
			require.NoError(t, err)

			store.refuse(200)
			newVersion := messageStartsXML("renamed-process", "shared")
			_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, newVersion, 200, 2)
			require.ErrorIs(t, err, errRefusedWrite)
			require.ErrorIs(t, err, errUnreadable)
			require.ErrorContains(t, err, "whether it was made all the same is not known, so the message subscriptions of the older versions of process renamed-process, removed for it, are not put back")
			assert.Equal(t, 3, store.flushes, "nothing is put back")
			assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
			if writtenAllTheSame {
				assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)
			} else {
				assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 200))
			}

			store.refuse()
			_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, newVersion, 200, 2)
			require.NoError(t, err)
			assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
			registered := definitionMessageSubscriptionsOf(t, store.Storage, 200)
			require.Len(t, registered, 1)
			assert.Equal(t, "shared", registered[0].MessageSubscription().Name)
		})
	}
}

// A batch is written as a whole, so the first subscription the storage answers
// for tells whether it was: a look-up which fails after that does not turn the
// answer into one which is not known.
func TestRegistrationWhichWasNotWrittenIsToldByTheFirstSubscriptionLookedUp(t *testing.T) {
	// a subscription is looked up in each of the three states it can be in
	store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), unreadableAfterRefusal: true, answeredAfterRefusal: 3}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared", "legacy"), 100, 1)
	require.NoError(t, err)

	store.refuse(200)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared", "other"), 200, 2)
	require.ErrorIs(t, err, errRefusedWrite)
	assert.NotErrorIs(t, err, errUnreadable)
	assert.NotContains(t, err.Error(), "are not put back")
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 200))
	assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 100), 2, "both message start events of the previous version are put back")
}

// A look-up which fails for one subscription is made for the next.
func TestRegistrationIsLookedUpByAnotherSubscriptionWhenTheFirstIsNotAnswered(t *testing.T) {
	for name, writtenAllTheSame := range map[string]bool{
		"the write was made although it reported an error": true,
		"the write was not made":                           false,
	} {
		t.Run(name, func(t *testing.T) {
			store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: writtenAllTheSame, unreadableAfterRefusal: true, unansweredAfterRefusal: 1}
			engine := NewEngine(EngineWithStorage(store))
			defer engine.Stop()
			ctx := t.Context()

			_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared", "legacy"), 100, 1)
			require.NoError(t, err)

			store.refuse(200)
			_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared", "other"), 200, 2)
			if writtenAllTheSame {
				require.NoError(t, err)
				assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
				assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 2)
				return
			}
			require.ErrorIs(t, err, errRefusedWrite)
			assert.NotContains(t, err.Error(), "are not put back")
			assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 100), 2)
			assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 200))
		})
	}
}

// The definition is stored before its subscriptions are registered, so an
// instance of it may run meanwhile, and when it is over it arms the
// instantiating receive task of the definition again, in a write of its own.
// That subscription does not make a registration written which was refused:
// the message start event of the previous version is put back.
func TestRegistrationWhichFailsIsNotTakenForWrittenBecauseItsReceiveTaskWasArmedAgain(t *testing.T) {
	store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("received-process", "shared"), 100, 1)
	require.NoError(t, err)
	previous := definitionMessageSubscriptionsOf(t, store.Storage, 100)
	require.Len(t, previous, 1)

	store.refuse(200)
	store.onRefusal = func() {
		// what rearmInstantiatingReceiveTaskSubscriptions writes
		require.NoError(t, store.Storage.SaveMessageSubscription(ctx, &runtime.DefinitionMessageSubscription{
			MessageSubscriptionData: runtime.MessageSubscriptionData{
				Key:                  engine.generateKey(),
				ElementId:            "receive",
				Name:                 "received",
				State:                runtime.ActivityStateActive,
				ProcessDefinitionKey: 200,
				CreatedAt:            time.Now(),
			},
		}))
	}
	newVersion := messageStartAndReceiveTaskXML("received-process", "shared", "received")
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, newVersion, 200, 2)
	require.ErrorIs(t, err, errRefusedWrite)
	assert.NotContains(t, err.Error(), "are not put back")
	kept := definitionMessageSubscriptionsOf(t, store.Storage, 100)
	require.Len(t, kept, 1, "the previous version keeps its message start event")
	assert.Equal(t, previous[0].MessageSubscription().Key, kept[0].MessageSubscription().Key)
	shared, err := store.FindMessageSubscriptionByName(ctx, "shared", nil, runtime.ActivityStateActive)
	require.NoError(t, err)
	assert.EqualValues(t, 100, shared.MessageSubscription().ProcessDefinitionKey)

	// repeated once the storage takes the write, the deployment hands over
	store.refuse()
	store.onRefusal = nil
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, newVersion, 200, 2)
	require.NoError(t, err)
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
	shared, err = store.FindMessageSubscriptionByName(ctx, "shared", nil, runtime.ActivityStateActive)
	require.NoError(t, err)
	assert.EqualValues(t, 200, shared.MessageSubscription().ProcessDefinitionKey)
}

// The same holds where no message name is taken over from the previous
// version, so that nothing is removed ahead of the registration and nothing is
// to be put back, and for the first version of a process: a write which was
// made although it reported an error is a registration which is done.
func TestRegistrationWhoseWriteWasMadeAfterAllIsDoneWhereNothingIsToPutBack(t *testing.T) {
	startAt := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	t.Run("the new version is started by another message", func(t *testing.T) {
		store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: true}
		engine := NewEngine(EngineWithStorage(store))
		defer engine.Stop()
		ctx := t.Context()

		_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndNamedMessageStartXML("scheduled-process", "start", startAt), 100, 1)
		require.NoError(t, err)

		store.refuse(200)
		_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndNamedMessageStartXML("scheduled-process", "renamed", startAt), 200, 2)
		require.NoError(t, err, "the subscriptions are registered")
		assert.Equal(t, 2, store.flushes, "the definition and the registration")
		assert.Empty(t, timersOf(t, store.Storage, 100))
		assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
		assert.Len(t, timersOf(t, store.Storage, 200), 1)
		assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)
	})

	t.Run("the first version of a process", func(t *testing.T) {
		store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: true}
		engine := NewEngine(EngineWithStorage(store))
		defer engine.Stop()

		store.refuse(100)
		_, err := engine.DeployProcessDefinitionWithSubscriptions(t.Context(), dateAndNamedMessageStartXML("scheduled-process", "start", startAt), 100, 1)
		require.NoError(t, err, "the subscriptions are registered")
		assert.Len(t, timersOf(t, store.Storage, 100), 1)
		assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 100), 1)
	})

	// where the write was not made, or the storage does not tell, the error
	// of the write is returned as it was
	for name, unreadable := range map[string]bool{
		"the write was not made":                         false,
		"whether the write was made cannot be looked up": true,
	} {
		t.Run(name, func(t *testing.T) {
			store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: unreadable, unreadableAfterRefusal: unreadable}
			engine := NewEngine(EngineWithStorage(store))
			defer engine.Stop()
			ctx := t.Context()

			_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndNamedMessageStartXML("scheduled-process", "start", startAt), 100, 1)
			require.NoError(t, err)

			store.refuse(200)
			_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndNamedMessageStartXML("scheduled-process", "renamed", startAt), 200, 2)
			require.ErrorIs(t, err, errRefusedWrite)
			require.ErrorContains(t, err, "process definition 200 is stored, but its subscriptions are not registered")
		})
	}

	// a batch of timers alone saves no message subscription to tell by
	t.Run("a registration of timers alone keeps the error of its write", func(t *testing.T) {
		store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: true}
		engine := NewEngine(EngineWithStorage(store))
		defer engine.Stop()
		ctx := t.Context()
		xml := dateStartXML("timed-process", time.Now().Add(time.Hour))

		_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 100, 1)
		require.NoError(t, err)

		store.refuse(200)
		_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 200, 2)
		require.ErrorIs(t, err, errRefusedWrite)
		assert.Len(t, timersOf(t, store.Storage, 200), 1)

		store.refuse()
		_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, 200, 2)
		require.NoError(t, err, "repeated, the deployment finds nothing left to register")
		assert.Empty(t, timersOf(t, store.Storage, 100))
		assert.Len(t, timersOf(t, store.Storage, 200), 1)
	})
}

var errNotLeading = errors.New("not leading")

// behindItsWrites is a storage whose ordinary reads do not show a write which
// reported an error, as the reads of a replicated storage do not while the
// write is on its way. What became of the write it tells where it is asked for
// what it has committed, unless it does not lead.
type behindItsWrites struct {
	*refusingSubscriptionWrites
	notLeading bool
	// committedLookups counts the look-ups of what the storage has committed
	committedLookups int
	// stillRead are subscriptions the ordinary reads of a message name still
	// show, whatever became of them
	stillRead map[string]runtime.MessageSubscription
}

func (s *behindItsWrites) FindMessageSubscriptionByName(ctx context.Context, name string, correlationKey *string, state runtime.ActivityState) (runtime.MessageSubscription, error) {
	if subscription, ok := s.stillRead[name]; ok && state == runtime.ActivityStateActive {
		return subscription, nil
	}
	return s.Storage.FindMessageSubscriptionByName(ctx, name, correlationKey, state)
}

func (s *behindItsWrites) FindMessageSubscriptionByKey(context.Context, int64, runtime.ActivityState) (runtime.MessageSubscription, error) {
	return nil, storage.ErrNotFound
}

func (s *behindItsWrites) FindCommittedMessageSubscriptionByKey(ctx context.Context, key int64, state runtime.ActivityState) (runtime.MessageSubscription, error) {
	s.committedLookups++
	if s.notLeading {
		return nil, errNotLeading
	}
	return s.Storage.FindMessageSubscriptionByKey(ctx, key, state)
}

// A storage whose reads may be behind its writes is asked for what it has
// committed. A read which does not wait for the write would take it for one
// which was not made, and the message name the new version dropped would go
// back to the previous one next to the registration which lands after all.
func TestRegistrationIsLookedUpInWhatTheStorageHasCommitted(t *testing.T) {
	t.Run("the write was made", func(t *testing.T) {
		store := &behindItsWrites{refusingSubscriptionWrites: &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: true}}
		engine := NewEngine(EngineWithStorage(store))
		defer engine.Stop()
		ctx := t.Context()

		_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared", "legacy"), 100, 1)
		require.NoError(t, err)

		store.refuse(200)
		_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared"), 200, 2)
		require.NoError(t, err)
		assert.Equal(t, 1, store.committedLookups)
		assert.Equal(t, 3, store.flushes, "nothing is put back")
		assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
		assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)
	})

	t.Run("the write was not made", func(t *testing.T) {
		store := &behindItsWrites{refusingSubscriptionWrites: &refusingSubscriptionWrites{Storage: inmemory.NewStorage()}}
		engine := NewEngine(EngineWithStorage(store))
		defer engine.Stop()
		ctx := t.Context()

		_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared", "legacy"), 100, 1)
		require.NoError(t, err)

		store.refuse(200)
		_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared"), 200, 2)
		require.ErrorIs(t, err, errRefusedWrite)
		assert.NotContains(t, err.Error(), "are not put back")
		// a subscription is looked up in each of the three states it can be
		// in: one of the registration, then the two which are put back
		assert.Equal(t, 3+2*3, store.committedLookups)
		assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 100), 2, "both message start events of the previous version are put back")
		assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 200))
	})

	// The node lost its leadership with the write on its way: whether the
	// next leader commits it is not known here, so nothing is put back,
	// whichever way it goes.
	for name, writtenAllTheSame := range map[string]bool{
		"the storage does not lead and the write lands":         true,
		"the storage does not lead and the write does not land": false,
	} {
		t.Run(name, func(t *testing.T) {
			store := &behindItsWrites{notLeading: true,
				refusingSubscriptionWrites: &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: writtenAllTheSame}}
			engine := NewEngine(EngineWithStorage(store))
			defer engine.Stop()
			ctx := t.Context()

			_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared", "legacy"), 100, 1)
			require.NoError(t, err)

			store.refuse(200)
			_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared"), 200, 2)
			require.ErrorIs(t, err, errRefusedWrite)
			require.ErrorIs(t, err, errNotLeading)
			require.ErrorContains(t, err, "whether it was made all the same is not known")
			assert.Equal(t, 3, store.flushes, "nothing is put back")
			assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
			_, err = store.FindMessageSubscriptionByName(ctx, "legacy", nil, runtime.ActivityStateActive)
			assert.ErrorIs(t, err, storage.ErrNotFound, "the message the new version dropped starts nothing")
		})
	}
}

// The removal of the message subscription of the previous version may report
// an error and be on its way still: a read which is behind the writes shows
// the subscription as it was. What became of the removal is therefore asked of
// what the storage has committed. Left to the read which is behind, the
// subscription would not be put back, and the message would start nothing once
// the removal lands.
func TestRetirementWhichReportsAnErrorIsLookedUpInWhatTheStorageHasCommitted(t *testing.T) {
	deploy := func(t *testing.T, removedAllTheSame bool, notLeading bool) (*behindItsWrites, runtime.MessageSubscription, error) {
		t.Helper()
		store := &behindItsWrites{notLeading: notLeading,
			refusingSubscriptionWrites: &refusingSubscriptionWrites{Storage: inmemory.NewStorage(), writeAllTheSame: removedAllTheSame}}
		engine := NewEngine(EngineWithStorage(store))
		t.Cleanup(engine.Stop)
		ctx := t.Context()

		_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared"), 100, 1)
		require.NoError(t, err)
		previous := definitionMessageSubscriptionsOf(t, store.Storage, 100)
		require.Len(t, previous, 1)

		// from here on the reads of the message name are behind the writes
		store.stillRead = map[string]runtime.MessageSubscription{"shared": previous[0]}
		store.refuse()
		store.refuseRetirement = true
		_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("renamed-process", "shared"), 200, 2)
		require.ErrorIs(t, err, errRefusedWrite)
		require.ErrorContains(t, err, "failed to retire the message subscriptions of the older versions of process renamed-process")
		assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 200))
		return store, previous[0], err
	}

	t.Run("the removal was made: the subscription is put back", func(t *testing.T) {
		store, previous, err := deploy(t, true, false)
		assert.NotContains(t, err.Error(), "are not put back")
		assert.Equal(t, 3, store.flushes, "the definition, the removal and what is put back")
		kept := definitionMessageSubscriptionsOf(t, store.Storage, 100)
		require.Len(t, kept, 1, "the previous version keeps its message start event")
		assert.Equal(t, previous.MessageSubscription().Key, kept[0].MessageSubscription().Key)
	})

	t.Run("the removal was not made: nothing is put back next to what is there", func(t *testing.T) {
		store, previous, err := deploy(t, false, false)
		assert.NotContains(t, err.Error(), "are not put back")
		assert.Equal(t, 2, store.flushes, "the definition and the removal")
		kept := definitionMessageSubscriptionsOf(t, store.Storage, 100)
		require.Len(t, kept, 1)
		assert.Equal(t, previous.MessageSubscription().Key, kept[0].MessageSubscription().Key)
	})

	// The storage does not tell what became of the removal. The subscription
	// is saved again all the same: where the removal was not made it is what
	// it was, and where it was made the message keeps its start event.
	for name, removedAllTheSame := range map[string]bool{
		"the storage does not tell and the removal was made":     true,
		"the storage does not tell and the removal was not made": false,
	} {
		t.Run(name, func(t *testing.T) {
			store, previous, _ := deploy(t, removedAllTheSame, true)
			assert.Equal(t, 3, store.flushes, "the definition, the removal and what is put back")
			kept := definitionMessageSubscriptionsOf(t, store.Storage, 100)
			require.Len(t, kept, 1, "the previous version keeps its message start event")
			assert.Equal(t, previous.MessageSubscription().Key, kept[0].MessageSubscription().Key)
			assert.Equal(t, runtime.ActivityStateActive, kept[0].MessageSubscription().State)
		})
	}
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

var (
	errRefusedWrite = errors.New("refused write")
	errUnreadable   = errors.New("unreadable")
)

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
	// unreadableAfterRefusal reports an error for the lookups of a message
	// subscription by its key once a batch was refused, until refuse is
	// called: a storage which fails to write may fail to read. Of those
	// lookups the first answeredAfterRefusal are answered all the same, and
	// with unansweredAfterRefusal set only that many fail, the first ones.
	unreadableAfterRefusal bool
	answeredAfterRefusal   int
	unansweredAfterRefusal int
	unreadable             bool
	lookupsAfterRefusal    int
	// onRefusal is called when a batch is refused, before it is written or not
	onRefusal func()
	// flushes counts the batches written or refused since refuse was called
	flushes int
}

func (s *refusingSubscriptionWrites) refuse(definitionKeys ...int64) {
	s.refused = definitionKeys
	s.flushes = 0
	s.unreadable = false
	s.lookupsAfterRefusal = 0
}

func (s *refusingSubscriptionWrites) FindMessageSubscriptionByKey(ctx context.Context, key int64, state runtime.ActivityState) (runtime.MessageSubscription, error) {
	if s.unreadable {
		s.lookupsAfterRefusal++
		unanswered := s.lookupsAfterRefusal > s.answeredAfterRefusal
		if s.unansweredAfterRefusal > 0 {
			unanswered = s.lookupsAfterRefusal <= s.unansweredAfterRefusal
		}
		if unanswered {
			return nil, errUnreadable
		}
	}
	return s.Storage.FindMessageSubscriptionByKey(ctx, key, state)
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
	b.store.unreadable = b.store.unreadableAfterRefusal
	if b.store.onRefusal != nil {
		b.store.onRefusal()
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

// messageStartsXML is a process with a message start event for each of the
// message names.
func messageStartsXML(processID string, messageNames ...string) []byte {
	var messages, startEvents, incoming, flows strings.Builder
	for _, name := range messageNames {
		fmt.Fprintf(&messages, `
  <bpmn:message id="msg-%[1]s" name="%[1]s" />`, name)
		fmt.Fprintf(&startEvents, `
    <bpmn:startEvent id="start-by-%[1]s">
      <bpmn:outgoing>%[1]s-to-end</bpmn:outgoing>
      <bpmn:messageEventDefinition messageRef="msg-%[1]s" />
    </bpmn:startEvent>`, name)
		fmt.Fprintf(&incoming, `
      <bpmn:incoming>%[1]s-to-end</bpmn:incoming>`, name)
		fmt.Fprintf(&flows, `
    <bpmn:sequenceFlow id="%[1]s-to-end" sourceRef="start-by-%[1]s" targetRef="end" />`, name)
	}
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="defs-%[1]s">%[2]s
  <bpmn:process id="%[1]s" isExecutable="true">%[3]s
    <bpmn:endEvent id="end">%[4]s
    </bpmn:endEvent>%[5]s
  </bpmn:process>
</bpmn:definitions>`, processID, messages.String(), startEvents.String(), incoming.String(), flows.String()))
}

// messageStartAndReceiveTaskXML is a process with a message start event and
// an instantiating receive task, each started by the message of its name.
func messageStartAndReceiveTaskXML(processID string, startMessage string, receiveMessage string) []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="defs-%[1]s">
  <bpmn:message id="msg-start" name="%[2]s" />
  <bpmn:message id="msg-receive" name="%[3]s" />
  <bpmn:process id="%[1]s" isExecutable="true">
    <bpmn:startEvent id="start-by-message">
      <bpmn:outgoing>message-to-end</bpmn:outgoing>
      <bpmn:messageEventDefinition messageRef="msg-start" />
    </bpmn:startEvent>
    <bpmn:receiveTask id="receive" messageRef="msg-receive" instantiate="true">
      <bpmn:outgoing>receive-to-end</bpmn:outgoing>
    </bpmn:receiveTask>
    <bpmn:endEvent id="end">
      <bpmn:incoming>message-to-end</bpmn:incoming>
      <bpmn:incoming>receive-to-end</bpmn:incoming>
    </bpmn:endEvent>
    <bpmn:sequenceFlow id="message-to-end" sourceRef="start-by-message" targetRef="end" />
    <bpmn:sequenceFlow id="receive-to-end" sourceRef="receive" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`, processID, startMessage, receiveMessage))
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
