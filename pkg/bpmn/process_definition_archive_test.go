package bpmn

import (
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

// An archived definition starts no new instance and cancels the one it runs,
// while its completed instance and the instance of another version are kept;
// the version before takes its place.
func TestArchivingAProcessDefinitionCancelsItsInstancesAndStartsNoNewOne(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("archived-process", "first"), 100, 1)
	require.NoError(t, err)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("archived-process", "second"), 200, 2)
	require.NoError(t, err)
	running, err := engine.CreateInstanceByKey(ctx, 200, nil)
	require.NoError(t, err)
	completed, err := engine.CreateInstanceByKey(ctx, 200, nil)
	require.NoError(t, err)
	jobs, err := store.FindPendingProcessInstanceJobs(ctx, completed.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.NoError(t, engine.JobCompleteByKey(ctx, jobs[0].Key, nil))
	ofOtherVersion, err := engine.CreateInstanceByKey(ctx, 100, nil)
	require.NoError(t, err)

	archivedAt := time.UnixMilli(time.Now().UnixMilli())
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 200, archivedAt, true))

	archived, err := store.FindProcessDefinitionByKey(ctx, 200)
	require.NoError(t, err)
	require.NotNil(t, archived.ArchivedAt)
	assert.True(t, archivedAt.Equal(*archived.ArchivedAt))
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store, running.ProcessInstance().Key), "a running instance of an archived definition is cancelled")
	assert.Equal(t, runtime.ActivityStateCompleted, instanceState(t, store, completed.ProcessInstance().Key))
	assert.Equal(t, runtime.ActivityStateActive, instanceState(t, store, ofOtherVersion.ProcessInstance().Key), "an instance of another version runs on")

	_, err = engine.CreateInstanceByKey(ctx, 200, nil)
	assert.ErrorIs(t, err, ErrProcessDefinitionArchived)
	_, err = engine.CreateInstanceWithStartingElements(ctx, 200, []string{"work"}, nil, nil)
	assert.ErrorIs(t, err, ErrProcessDefinitionArchived)
	byProcessID, err := engine.CreateInstanceById(ctx, "archived-process", nil)
	require.NoError(t, err)
	assert.Equal(t, int64(100), byProcessID.ProcessInstance().Definition.Key, "the version before is the latest version")

	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 200, archivedAt.Add(time.Hour), true), "archiving is idempotent")
	archived, err = store.FindProcessDefinitionByKey(ctx, 200)
	require.NoError(t, err)
	assert.True(t, archivedAt.Equal(*archived.ArchivedAt), "the moment of the first archival is kept")
	assert.ErrorIs(t, engine.DeleteProcessDefinition(ctx, 200, true), ErrProcessDefinitionInUse, "an archived definition keeps its instances")
	assert.ErrorIs(t, engine.ArchiveProcessDefinition(ctx, 999, archivedAt, true), storage.ErrNotFound)
}

// The archival of the latest version hands its start events over to the
// version before, as a deployment hands them to the version it deploys; the
// archival of the last version which is not archived retires them for good.
func TestArchivingTheLatestVersionHandsItsStartEventsToTheVersionBefore(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	startAt := time.Now().Add(time.Hour)

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndMessageStartXML("archived-start-process", startAt.UTC().Format(time.RFC3339)), 100, 1)
	require.NoError(t, err)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndMessageStartXML("archived-start-process", startAt.Add(time.Hour).UTC().Format(time.RFC3339)), 200, 2)
	require.NoError(t, err)
	require.Empty(t, timersOf(t, store, 100))
	require.Empty(t, definitionMessageSubscriptionsOf(t, store, 100))

	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 200, time.Now(), true))
	assert.Empty(t, timersOf(t, store, 200))
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store, 200))
	assert.Len(t, timersOf(t, store, 100), 1)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store, 100), 1)

	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true))
	assert.Empty(t, timersOf(t, store, 100))
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store, 100))
	_, err = store.FindLatestProcessDefinitionById(ctx, "archived-start-process")
	assert.ErrorIs(t, err, storage.ErrNotFound, "a process whose versions are all archived has no latest version")
}

// A partition which does not own the definition-level subscriptions of the
// process archives the definition all the same.
func TestArchivingAProcessDefinitionWithoutItsSubscriptions(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinition(ctx, messageStartXML("unsubscribed-archived-process"), 100, 1)
	require.NoError(t, err)
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), false))
	archived, err := store.FindProcessDefinitionByKey(ctx, 100)
	require.NoError(t, err)
	assert.NotNil(t, archived.ArchivedAt)
}

// Deploying the content of an archived definition again, under the key and
// version the cluster allocated for it, restores it with its start events.
func TestDeployingTheContentOfAnArchivedProcessDefinitionRestoresIt(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	xmlData := messageStartXML("restored-process")

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, 100, 1)
	require.NoError(t, err)
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true))
	require.Empty(t, definitionMessageSubscriptionsOf(t, store, 100))

	restored, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, 100, 1)
	require.NoError(t, err)
	assert.Nil(t, restored.ArchivedAt)
	stored, err := store.FindProcessDefinitionByKey(ctx, 100)
	require.NoError(t, err)
	assert.Nil(t, stored.ArchivedAt)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store, 100), 1, "the definition is started by its message again")
	_, err = engine.CreateInstanceByKey(ctx, 100, nil)
	assert.NoError(t, err)
}

// An instance of an archived definition which a call activity of another
// definition started is part of an instance of that definition, and runs on;
// it is cancelled with the instance which called it.
func TestArchivingAProcessDefinitionKeepsTheInstancesAnotherOneCalled(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("archived-called-process", "called"), 100, 1)
	require.NoError(t, err)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, callActivityProcessXML("archived-calling-process", "archived-called-process"), 200, 1)
	require.NoError(t, err)
	calling, err := engine.CreateInstanceByKey(ctx, 200, nil)
	require.NoError(t, err)
	calledKey := waitForCalledInstanceJob(t, store, 100)

	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true))
	assert.Equal(t, runtime.ActivityStateActive, instanceState(t, store, calledKey), "an instance a call activity of another definition started runs on")

	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 200, time.Now(), true))
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store, calling.ProcessInstance().Key))
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store, calledKey), "an instance is cancelled with the instance whose call activity started it")
}

// The archival of a definition with an instantiating receive task leaves no
// subscription of it behind, though the instance it cancels ends.
func TestArchivingAProcessDefinitionWithAnInstantiatingReceiveTaskLeavesNoSubscription(t *testing.T) {
	store, engine, def := setupInstantiatingReceiveTaskTest(t)
	defer engine.Stop()
	ctx := t.Context()

	require.NoError(t, engine.PublishMessageByName(ctx, instantiatingReceiveMessageName, nil, map[string]any{}))
	require.Len(t, activeInstancesForDefinition(store, def.Key), 1)

	require.NoError(t, engine.ArchiveProcessDefinition(ctx, def.Key, time.Now(), true))

	assert.Empty(t, activeInstancesForDefinition(store, def.Key))
	assert.Empty(t, definitionMessageSubscriptionsForDefinition(store, def.Key))
}

// An instance which passed the check of the archival of its definition while
// the definition was being archived is cancelled once it has run, and reported
// so.
func TestAnInstanceStartedWhileItsDefinitionIsArchivedIsCancelled(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("archived-meanwhile-process", "only"), 100, 1)
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(ctx, 100, nil)
	require.NoError(t, err)
	assert.NoError(t, engine.cancelIfProcessDefinitionArchived(ctx, instance))
	assert.Equal(t, runtime.ActivityStateActive, instanceState(t, store, instance.ProcessInstance().Key))

	// the archival writes its mark, and has not looked for the instances yet
	require.NoError(t, store.UpdateProcessDefinitionArchivedAt(ctx, 100, new(time.Now())))

	assert.ErrorIs(t, engine.cancelIfProcessDefinitionArchived(ctx, instance), ErrProcessDefinitionArchived)
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store, instance.ProcessInstance().Key))
	assert.NoError(t, engine.cancelIfProcessDefinitionArchived(ctx, instance), "an instance which ended is left as it is")
}

func instanceState(t *testing.T, store storage.Storage, processInstanceKey int64) runtime.ActivityState {
	t.Helper()
	instance, err := store.FindProcessInstanceByKey(t.Context(), processInstanceKey)
	require.NoError(t, err)
	return instance.ProcessInstance().GetState()
}

// An archived definition whose only start element is an instantiating
// receive task is refused as archived, not as one which cannot be started
// manually.
func TestAnArchivedProcessDefinitionIsRefusedWhateverItsStartElements(t *testing.T) {
	_, engine, def := setupInstantiatingReceiveTaskTest(t)
	defer engine.Stop()
	ctx := t.Context()

	require.NoError(t, engine.ArchiveProcessDefinition(ctx, def.Key, time.Now(), true))
	_, err := engine.CreateInstanceByKey(ctx, def.Key, nil)
	assert.ErrorIs(t, err, ErrProcessDefinitionArchived)
}

// A copy of a definition read before its archival starts no instance: the
// stored definition decides. An instance of a process which runs to its end at
// once would otherwise complete before anything could cancel it.
func TestACopyOfAProcessDefinitionReadBeforeItsArchivalStartsNoInstance(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, []byte(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="defs-stale-copy-process">
  <bpmn:process id="stale-copy-process" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>to-end</bpmn:outgoing></bpmn:startEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>to-end</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="to-end" sourceRef="start" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`), 100, 1)
	require.NoError(t, err)
	readBefore, err := store.FindProcessDefinitionByKey(ctx, 100)
	require.NoError(t, err)
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true))

	instance, err := engine.CreateInstance(ctx, &readBefore, nil)
	assert.ErrorIs(t, err, ErrProcessDefinitionArchived)
	assert.Nil(t, instance)
}

// The cancellation of the instances of an archived definition stops once the
// definition is restored meanwhile: an instance left may have started from it
// since.
func TestTheArchivalCancelsNoInstanceOnceItsDefinitionIsRestored(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("restored-meanwhile-process", "only"), 100, 1)
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(ctx, 100, nil)
	require.NoError(t, err)

	// the definition was archived, and is restored before the instances are cancelled
	require.NoError(t, engine.cancelProcessDefinitionInstances(ctx, 100))
	assert.Equal(t, runtime.ActivityStateActive, instanceState(t, store, instance.ProcessInstance().Key))
}

// The restoration of an archived definition which is the newest version of its
// process retires the start events its archival handed over to the version
// before, as the deployment of a new version does.
func TestRestoringTheLatestVersionRetiresTheStartEventsOfTheVersionBefore(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	startAt := time.Now().Add(time.Hour)
	latestXML := dateAndMessageStartXML("restored-latest-process", startAt.Add(time.Hour).UTC().Format(time.RFC3339))

	_, err := engine.LoadFromBytes(ctx, dateAndMessageStartXML("restored-latest-process", startAt.UTC().Format(time.RFC3339)), 100)
	require.NoError(t, err)
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(ctx, 100))
	_, err = engine.LoadFromBytes(ctx, latestXML, 200)
	require.NoError(t, err)
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(ctx, 200))
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 200, time.Now(), true))
	require.Len(t, definitionMessageSubscriptionsOf(t, store, 100), 1)

	restored, err := engine.LoadFromBytes(ctx, latestXML, 300)
	require.NoError(t, err)
	assert.Equal(t, int64(200), restored.Key)
	assert.Nil(t, restored.ArchivedAt)
	assert.Empty(t, timersOf(t, store, 100), "the version before starts no instance once the latest version is restored")
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store, 100))

	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(ctx, 200))
	assert.Len(t, timersOf(t, store, 200), 1)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store, 200), 1)
}

// A start event which fired while its definition was archived, and wrote its
// consumed subscription back, does not keep the restored definition from
// subscribing to its message again.
func TestRestoringAProcessDefinitionSubscribesAStartEventWhichFiredWhileItWasArchived(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	xmlData := messageStartXML("fired-while-archived-process")

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, 100, 1)
	require.NoError(t, err)
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true))
	require.NoError(t, store.SaveMessageSubscription(ctx, &runtime.DefinitionMessageSubscription{
		MessageSubscriptionData: runtime.MessageSubscriptionData{
			Key:                  store.GenerateId(),
			ElementId:            "start",
			ProcessDefinitionKey: 100,
			Name:                 "start-fired-while-archived-process",
			State:                runtime.ActivityStateCompleted,
			CreatedAt:            time.Now(),
		},
	}))

	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, 100, 1)
	require.NoError(t, err)
	subscriptions := definitionMessageSubscriptionsOf(t, store, 100)
	require.Len(t, subscriptions, 1)
	assert.Equal(t, runtime.ActivityStateActive, subscriptions[0].MessageSubscription().State)
}

func TestACancellationOfAnInstanceWhichEndedIsNoFailure(t *testing.T) {
	assert.True(t, instanceEnded(fmt.Errorf("cancel: %w", InvalidStateError)))
	assert.True(t, instanceEnded(fmt.Errorf("failed to create engine batch: %w", ErrInstanceAlreadyTerminal)))
	assert.False(t, instanceEnded(errors.New("storage unavailable")))
}
