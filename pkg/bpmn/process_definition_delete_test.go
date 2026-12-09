package bpmn

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A definition none of whose instances is left is deleted, while the version
// before takes its place; one an instance of which is left, in whatever state,
// is not deleted.
func TestAProcessDefinitionIsDeletedOnlyWithoutInstances(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("deleted-process", "first"), 100, 1)
	require.NoError(t, err)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("deleted-process", "second"), 200, 2)
	require.NoError(t, err)
	completed, err := engine.CreateInstanceByKey(ctx, 100, nil)
	require.NoError(t, err)
	jobs, err := store.FindPendingProcessInstanceJobs(ctx, completed.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.NoError(t, engine.JobCompleteByKey(ctx, jobs[0].Key, nil))

	assert.ErrorIs(t, engine.DeleteProcessDefinition(ctx, 100, true), ErrProcessDefinitionInUse)
	_, err = store.FindProcessDefinitionByKey(ctx, 100)
	assert.NoError(t, err, "a definition a completed instance of which is left is not deleted")
	_, err = store.FindProcessInstanceByKey(ctx, completed.ProcessInstance().Key)
	assert.NoError(t, err)

	require.NoError(t, engine.DeleteProcessDefinition(ctx, 200, true))
	_, err = store.FindProcessDefinitionByKey(ctx, 200)
	assert.ErrorIs(t, err, storage.ErrNotFound)
	_, err = engine.CreateInstanceByKey(ctx, 200, nil)
	assert.ErrorIs(t, err, storage.ErrNotFound)
	byProcessID, err := engine.CreateInstanceById(ctx, "deleted-process", nil)
	require.NoError(t, err)
	assert.Equal(t, int64(100), byProcessID.ProcessInstance().Definition.Key, "the version before is the latest version")
	assert.ErrorIs(t, engine.DeleteProcessDefinition(ctx, 200, true), storage.ErrNotFound, "a deleted definition is not found any more")
}

// The deletion of the latest version hands its start events over to the
// version before, as a deployment hands them to the version it deploys; the
// deletion of the last version which is left deletes them for good.
func TestDeletingTheLatestVersionHandsItsStartEventsToTheVersionBefore(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	startAt := time.Now().Add(time.Hour)

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndMessageStartXML("handed-back-process", startAt.UTC().Format(time.RFC3339)), 100, 1)
	require.NoError(t, err)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, dateAndMessageStartXML("handed-back-process", startAt.Add(time.Hour).UTC().Format(time.RFC3339)), 200, 2)
	require.NoError(t, err)
	require.Empty(t, timersOf(t, store, 100))
	require.Empty(t, definitionMessageSubscriptionsOf(t, store, 100))

	require.NoError(t, engine.DeleteProcessDefinition(ctx, 200, true))
	assert.Empty(t, timersOf(t, store, 200))
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store, 200))
	assert.Len(t, timersOf(t, store, 100), 1)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store, 100), 1)

	require.NoError(t, engine.DeleteProcessDefinition(ctx, 100, true))
	assert.Empty(t, timersOf(t, store, 100))
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store, 100))
	_, err = store.FindLatestProcessDefinitionById(ctx, "handed-back-process")
	assert.ErrorIs(t, err, storage.ErrNotFound, "a process whose versions are all deleted has no latest version")
}

// A partition which does not own the definition-level subscriptions of the
// process deletes the definition all the same, and a key no definition has is
// not found.
func TestDeletingAProcessDefinitionWithoutItsSubscriptions(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinition(ctx, messageStartXML("unsubscribed-process"), 100, 1)
	require.NoError(t, err)
	require.NoError(t, engine.DeleteProcessDefinition(ctx, 100, false))
	_, err = store.FindProcessDefinitionByKey(ctx, 100)
	assert.ErrorIs(t, err, storage.ErrNotFound)

	assert.ErrorIs(t, engine.DeleteProcessDefinition(ctx, 999, true), storage.ErrNotFound)
}

// A deployment under the key of a deleted definition, which the cluster
// allocated before it deleted the process, does not store the definition
// again; its content deployed as a new version is stored with its start
// events.
func TestADeploymentUnderTheKeyOfADeletedProcessDefinitionIsRefused(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	xmlData := messageStartXML("redeployed-process")

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, 100, 1)
	require.NoError(t, err)
	require.NoError(t, engine.DeleteProcessDefinition(ctx, 100, true))
	require.Empty(t, definitionMessageSubscriptionsOf(t, store, 100))

	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, 100, 1)
	assert.ErrorIs(t, err, ErrProcessDefinitionDeleted)
	_, err = engine.DeployProcessDefinition(ctx, xmlData, 100, 1)
	assert.ErrorIs(t, err, ErrProcessDefinitionDeleted)
	_, err = store.FindProcessDefinitionByKey(ctx, 100)
	assert.ErrorIs(t, err, storage.ErrNotFound, "the deleted definition is not stored again")
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store, 100))

	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, 200, 2)
	require.NoError(t, err)
	latest, err := store.FindLatestProcessDefinitionById(ctx, "redeployed-process")
	require.NoError(t, err)
	assert.Equal(t, int64(200), latest.Key)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store, 200), 1, "the new version is started by the message")
}

// staleDeletionCheck answers that no definition is deleted, as the check of a
// deployment which ran before a deletion on another node, which led the
// partition between that check and the save of the deployment.
type staleDeletionCheck struct {
	*inmemory.Storage
}

func (staleDeletionCheck) IsProcessDefinitionDeleted(context.Context, int64) (bool, error) {
	return false, nil
}

// A deployment whose check found the key not deleted, deleted before its save
// on another node, does not store the deleted definition again: the storage
// refuses the key in the save itself.
func TestADeploymentWhoseKeyIsDeletedAfterItsCheckIsRefused(t *testing.T) {
	store := staleDeletionCheck{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	xmlData := messageStartXML("deleted-after-check-process")

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, 100, 1)
	require.NoError(t, err)
	require.NoError(t, engine.DeleteProcessDefinition(ctx, 100, true))

	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, 100, 1)
	assert.ErrorIs(t, err, ErrProcessDefinitionDeleted)
	_, err = store.FindProcessDefinitionByKey(ctx, 100)
	assert.ErrorIs(t, err, storage.ErrNotFound, "the deleted definition is not stored again")
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
}

// A restore which copies a deleted definition from another partition stores it
// again, and the definition is no longer deleted.
func TestAnImportedDefinitionIsNoLongerDeleted(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	xmlData := serviceTaskProcessXML("imported-process", "first")

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, 100, 1)
	require.NoError(t, err)
	require.NoError(t, engine.DeleteProcessDefinition(ctx, 100, true))

	_, err = engine.ImportProcessDefinition(ctx, xmlData, 100, 1, true)
	require.NoError(t, err)
	deleted, err := store.IsProcessDefinitionDeleted(ctx, 100)
	require.NoError(t, err)
	assert.False(t, deleted)
	stored, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, 100, 1)
	require.NoError(t, err, "a deployment of the imported definition finds it")
	assert.Equal(t, int64(100), stored.Key)
}

// A deletion whose start events cannot be handed over to the version before
// keeps the definition, with its start events, so that it can be sent again,
// which deletes it then.
func TestADeletionWhoseHandOverFailsKeepsTheDefinition(t *testing.T) {
	store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartXML("kept-deletion-process"), 100, 1)
	require.NoError(t, err)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartsXML("kept-deletion-process", "latest-start"), 200, 2)
	require.NoError(t, err)
	require.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1)

	store.refuse(100)
	err = engine.DeleteProcessDefinition(ctx, 200, true)
	require.ErrorIs(t, err, errRefusedWrite)
	kept, err := store.FindProcessDefinitionByKey(ctx, 200)
	require.NoError(t, err, "the definition is kept")
	assert.Equal(t, int32(2), kept.Version)
	latest, err := store.FindLatestProcessDefinitionById(ctx, "kept-deletion-process")
	require.NoError(t, err)
	assert.Equal(t, int64(200), latest.Key)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 200), 1, "the kept definition is started by its message")
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))
	deleted, err := store.IsProcessDefinitionDeleted(ctx, 200)
	require.NoError(t, err)
	assert.False(t, deleted, "the kept definition is not deleted")

	store.refuse()
	require.NoError(t, engine.DeleteProcessDefinition(ctx, 200, true), "the deletion sent again deletes it")
	_, err = store.FindProcessDefinitionByKey(ctx, 200)
	assert.ErrorIs(t, err, storage.ErrNotFound)
	assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 100), 1)
}

// waitForCalledInstanceJob waits until the instance of the definition, which a
// call activity starts asynchronously, waits for the job of its service task,
// and returns its key.
func waitForCalledInstanceJob(t *testing.T, store *inmemory.Storage, processDefinitionKey int64) int64 {
	t.Helper()
	var calledKey int64
	require.Eventually(t, func() bool {
		for _, pi := range store.ProcessInstancesSnapshot() {
			if pi.Type() != runtime.ProcessTypeCallActivity || pi.ProcessInstance().Definition.Key != processDefinitionKey {
				continue
			}
			jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), pi.ProcessInstance().Key)
			if err == nil && len(jobs) == 1 {
				calledKey = pi.ProcessInstance().Key
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond)
	return calledKey
}

// serviceTaskProcessXML is a process whose instances wait for the job of a
// service task; label tells versions of the same process apart.
func serviceTaskProcessXML(processID string, label string) []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zenbpm="http://zenbpm.pbinitiative.org/1.0" id="defs-%[1]s">
  <bpmn:process id="%[1]s" name="%[2]s" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>to-work</bpmn:outgoing></bpmn:startEvent>
    <bpmn:serviceTask id="work">
      <bpmn:extensionElements><zenbpm:taskDefinition type="work-%[1]s" /></bpmn:extensionElements>
      <bpmn:incoming>to-work</bpmn:incoming>
      <bpmn:outgoing>to-end</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:endEvent id="end"><bpmn:incoming>to-end</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="to-work" sourceRef="start" targetRef="work" />
    <bpmn:sequenceFlow id="to-end" sourceRef="work" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`, processID, label))
}

// callActivityProcessXML is a process whose instances wait for an instance of
// the process calledProcessID, which its call activity starts.
func callActivityProcessXML(processID string, calledProcessID string) []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zenbpm="http://zenbpm.pbinitiative.org/1.0" id="defs-%[1]s">
  <bpmn:process id="%[1]s" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>to-call</bpmn:outgoing></bpmn:startEvent>
    <bpmn:callActivity id="call">
      <bpmn:extensionElements><zenbpm:calledElement processId="%[2]s" /></bpmn:extensionElements>
      <bpmn:incoming>to-call</bpmn:incoming>
      <bpmn:outgoing>to-end</bpmn:outgoing>
    </bpmn:callActivity>
    <bpmn:endEvent id="end"><bpmn:incoming>to-end</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="to-call" sourceRef="start" targetRef="call" />
    <bpmn:sequenceFlow id="to-end" sourceRef="call" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`, processID, calledProcessID))
}
