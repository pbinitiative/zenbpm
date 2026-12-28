package bpmn

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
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
	earlier := archivedAt.Add(-time.Hour)
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 200, earlier, true))
	archived, err = store.FindProcessDefinitionByKey(ctx, 200)
	require.NoError(t, err)
	assert.True(t, earlier.Equal(*archived.ArchivedAt), "an earlier archival, which another partition keeps, is taken")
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
	_, err = engine.CreateInstanceById(ctx, "archived-start-process", nil)
	require.ErrorIs(t, err, ErrProcessDefinitionArchived, "a process whose versions are all archived starts no instance")
	assert.NotContains(t, err.Error(), "was found", "the process is archived, not missing")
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
// version the cluster allocated for it, leaves it archived, whether it is the
// latest version of its process or an older one; the content of the latest
// version is refused where the engine allocates the version itself.
func TestDeployingTheContentOfAnArchivedProcessDefinitionLeavesItArchived(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	olderXML := messageStartXML("archived-for-good-process")
	latestXML := serviceTaskProcessXML("archived-for-good-process", "latest")

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, olderXML, 100, 1)
	require.NoError(t, err)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, latestXML, 200, 2)
	require.NoError(t, err)
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true))
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 200, time.Now(), true))

	for key, xmlData := range map[int64][]byte{100: olderXML, 200: latestXML} {
		deployed, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xmlData, key, int32(key/100))
		require.NoError(t, err)
		assert.NotNil(t, deployed.ArchivedAt)
		stored, err := store.FindProcessDefinitionByKey(ctx, key)
		require.NoError(t, err)
		assert.NotNil(t, stored.ArchivedAt, "definition %d stays archived", key)
		_, err = engine.CreateInstanceByKey(ctx, key, nil)
		assert.ErrorIs(t, err, ErrProcessDefinitionArchived)
	}
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store, 100), "an archived definition is not started by its message")

	_, err = engine.LoadFromBytes(ctx, latestXML, 300)
	assert.ErrorIs(t, err, ErrProcessDefinitionArchived)
	changed, err := engine.LoadFromBytes(ctx, serviceTaskProcessXML("archived-for-good-process", "changed"), 300)
	require.NoError(t, err)
	assert.Equal(t, int32(3), changed.Version, "changed content is deployed as a new version")
	byProcessID, err := engine.CreateInstanceById(ctx, "archived-for-good-process", nil)
	require.NoError(t, err)
	assert.Equal(t, changed.Key, byProcessID.ProcessInstance().Definition.Key, "the new version starts instances")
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

	require.NoError(t, publishError(engine.PublishMessageByName(ctx, instantiatingReceiveMessageName, nil, map[string]any{})))
	require.Len(t, activeInstancesForDefinition(store, def.Key), 1)

	require.NoError(t, engine.ArchiveProcessDefinition(ctx, def.Key, time.Now(), true))

	assert.Empty(t, activeInstancesForDefinition(store, def.Key))
	assert.Empty(t, definitionMessageSubscriptionsForDefinition(store, def.Key))
}

// A start which checked its definition before the archival saves its instance
// before the archival writes its mark, and the archival cancels the instance;
// a start after the mark is refused.
func TestAnArchivalWaitsForAStartWhichCheckedTheDefinitionBeforeIt(t *testing.T) {
	store := newPausingStorage(t)
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("admitted-process", "only"), 100, 1)
	require.NoError(t, err)

	store.flush.arm()
	started := startInstanceInBackground(ctx, &engine, 100)
	store.flush.await(t) // the start checked the definition, and saves its instance
	archived := archiveInBackground(ctx, &engine, 100)
	awaitArchivalWaitingForAdmission(t, &engine, archived)

	store.flush.release()
	require.NoError(t, <-archived)
	result := <-started
	require.NoError(t, result.err, "the instance started before the archival")
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store, result.instance.ProcessInstance().Key), "the archival cancels the instance")
	_, err = engine.CreateInstanceByKey(ctx, 100, nil)
	assert.ErrorIs(t, err, ErrProcessDefinitionArchived)
}

// An instance admitted before the archival of its definition, whose start
// runs it only after the archival wrote its mark, is cancelled instead of run:
// it would otherwise run to its end before the archival looks for the
// instances to cancel.
func TestAnInstanceAdmittedBeforeTheArchivalDoesNotRunAfterTheMark(t *testing.T) {
	store := newPausingStorage(t)
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, startToEndProcessXML("admitted-start-to-end-process"), 100, 1)
	require.NoError(t, err)

	store.run.arm()
	store.sweep.arm()
	started := startInstanceInBackground(ctx, &engine, 100)
	store.run.await(t) // the instance is saved, and its run has not begun
	archived := archiveInBackground(ctx, &engine, 100)
	store.sweep.await(t) // the mark is written, and the instances are not looked up yet

	store.run.release()
	result := <-started
	require.NoError(t, result.err, "the instance started before the archival")
	assert.Equal(t, runtime.ActivityStateTerminated, result.instance.ProcessInstance().GetState(), "the start reports the instance cancelled")
	store.sweep.release()
	require.NoError(t, <-archived)
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store, result.instance.ProcessInstance().Key), "the instance is cancelled instead of run to its end")
}

type startResult struct {
	instance runtime.ProcessInstance
	err      error
}

func startInstanceInBackground(ctx context.Context, engine *Engine, processDefinitionKey int64) <-chan startResult {
	started := make(chan startResult, 1)
	go func() {
		instance, err := engine.CreateInstanceByKey(ctx, processDefinitionKey, nil)
		started <- startResult{instance: instance, err: err}
	}()
	return started
}

func archiveInBackground(ctx context.Context, engine *Engine, processDefinitionKey int64) <-chan error {
	archived := make(chan error, 1)
	go func() { archived <- engine.ArchiveProcessDefinition(ctx, processDefinitionKey, time.Now(), true) }()
	return archived
}

// awaitArchivalWaitingForAdmission waits until the archival waits for the
// admission lock (archivalMu), which a start holds for reading: once a writer
// waits for it, a new reader is refused.
func awaitArchivalWaitingForAdmission(t *testing.T, engine *Engine, archived <-chan error) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		if !engine.archivalMu.TryRLock() {
			return
		}
		engine.archivalMu.RUnlock()
		select {
		case err := <-archived:
			t.Fatalf("the archival ended while a start holds the admission lock: %v", err)
		case <-deadline:
			t.Fatal("the archival does not wait for the admission lock")
		case <-time.After(time.Millisecond):
		}
	}
}

// pausingStorage holds a step of a start or of an archival, once its pause
// point is armed, until the test releases it:
//   - flush: the first batch flushed, as the one which saves a new instance;
//   - run: the first read of the tokens of an instance which is saved, which
//     the run of the instance begins with;
//   - sweep: the first lookup of the instances to cancel.
type pausingStorage struct {
	*inmemory.Storage
	flush, run, sweep *pausePoint
}

func newPausingStorage(t *testing.T) *pausingStorage {
	store := &pausingStorage{Storage: inmemory.NewStorage(), flush: newPausePoint(), run: newPausePoint(), sweep: newPausePoint()}
	// a test which fails does not leave a step held
	t.Cleanup(func() {
		store.flush.release()
		store.run.release()
		store.sweep.release()
	})
	return store
}

func (s *pausingStorage) NewBatch() storage.Batch {
	return &pausingBatch{Batch: s.Storage.NewBatch(), flush: s.flush}
}

func (s *pausingStorage) GetActiveTokensForProcessInstance(ctx context.Context, processInstanceKey int64) ([]runtime.ExecutionToken, error) {
	if _, err := s.Storage.FindProcessInstanceByKey(ctx, processInstanceKey); err == nil {
		s.run.pauseIfArmed()
	}
	return s.Storage.GetActiveTokensForProcessInstance(ctx, processInstanceKey)
}

func (s *pausingStorage) FindCancellableRootProcessInstanceKeys(ctx context.Context, processDefinitionKey int64, afterKey int64, limit int) ([]int64, error) {
	s.sweep.pauseIfArmed()
	return s.Storage.FindCancellableRootProcessInstanceKeys(ctx, processDefinitionKey, afterKey, limit)
}

type pausingBatch struct {
	storage.Batch
	flush *pausePoint
}

func (b *pausingBatch) Flush(ctx context.Context) error {
	b.flush.pauseIfArmed()
	return b.Batch.Flush(ctx)
}

// pausePoint holds the first step which reaches it once it is armed.
type pausePoint struct {
	armed       atomic.Bool
	paused      chan struct{}
	resume      chan struct{}
	releaseOnce sync.Once
}

func newPausePoint() *pausePoint {
	return &pausePoint{paused: make(chan struct{}), resume: make(chan struct{})}
}

func (p *pausePoint) arm() { p.armed.Store(true) }

func (p *pausePoint) pauseIfArmed() {
	if p.armed.CompareAndSwap(true, false) {
		close(p.paused)
		<-p.resume
	}
}

// await waits until a step is held at the pause point.
func (p *pausePoint) await(t *testing.T) {
	t.Helper()
	select {
	case <-p.paused:
	case <-time.After(10 * time.Second):
		t.Fatal("no step reached the pause point")
	}
}

func (p *pausePoint) release() { p.releaseOnce.Do(func() { close(p.resume) }) }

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

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, startToEndProcessXML("stale-copy-process"), 100, 1)
	require.NoError(t, err)
	readBefore, err := store.FindProcessDefinitionByKey(ctx, 100)
	require.NoError(t, err)
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true))

	instance, err := engine.CreateInstance(ctx, &readBefore, nil)
	assert.ErrorIs(t, err, ErrProcessDefinitionArchived)
	assert.Nil(t, instance)
}

// An instance which the history TTL deletes between the lookup of the
// instances to cancel and its cancellation has ended: the archival cancels the
// instances after it.
func TestTheArchivalCancelsTheInstancesAfterOneWhichIsDeletedMeanwhile(t *testing.T) {
	store := &withDeletedCancellableInstance{Storage: inmemory.NewStorage(), deletedKey: 1}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("deleted-instance-process", "only"), 100, 1)
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(ctx, 100, nil)
	require.NoError(t, err)

	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true))
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store, instance.ProcessInstance().Key), "the instance after the deleted one is cancelled")
}

// withDeletedCancellableInstance answers the lookup of the instances to cancel
// with deletedKey first, the key of an instance it does not store, as one the
// history TTL deleted after the lookup.
type withDeletedCancellableInstance struct {
	*inmemory.Storage
	deletedKey int64
}

func (s *withDeletedCancellableInstance) FindCancellableRootProcessInstanceKeys(ctx context.Context, processDefinitionKey int64, afterKey int64, limit int) ([]int64, error) {
	keys, err := s.Storage.FindCancellableRootProcessInstanceKeys(ctx, processDefinitionKey, afterKey, limit)
	if err != nil || afterKey >= s.deletedKey || len(keys) == 0 {
		return keys, err
	}
	return append([]int64{s.deletedKey}, keys...), nil
}

// The archival cancels the instances of the definition even where its start
// events cannot be handed over to the version before; sent again, it hands
// them over.
func TestTheArchivalCancelsTheInstancesWhereTheHandOverFails(t *testing.T) {
	store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartXML("failed-hand-over-process"), 100, 1)
	require.NoError(t, err)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("failed-hand-over-process", "latest"), 200, 2)
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(ctx, 200, nil)
	require.NoError(t, err)

	store.refuse(100)
	err = engine.ArchiveProcessDefinition(ctx, 200, time.Now(), true)
	require.ErrorIs(t, err, errRefusedWrite)
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store, instance.ProcessInstance().Key), "the instance is cancelled although the hand-over failed")
	assert.Empty(t, definitionMessageSubscriptionsOf(t, store.Storage, 100))

	store.refuse()
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 200, time.Now(), true))
	assert.Len(t, definitionMessageSubscriptionsOf(t, store.Storage, 100), 1, "the archival sent again hands the start event over")
}

// An instance which started, but has not run yet, as one whose start was cut
// short by a stop of the node, is cancelled by the archival of its definition,
// and its recovery runs nothing.
func TestTheArchivalCancelsAnInstanceWhichHasNotRunYet(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("not-run-process", "only"), 100, 1)
	require.NoError(t, err)
	instance := startWithoutRunning(t, &engine, store, 100)

	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true))
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store, instance))
	require.NoError(t, engine.resumeProcessInstanceByKey(ctx, instance, &runProcessInstanceOutcome{}))
	jobs, err := store.FindPendingProcessInstanceJobs(ctx, instance)
	require.NoError(t, err)
	assert.Empty(t, jobs)
}

// An instance which started before its definition was archived, and has not
// run, as its start was cut short by a stop of the node, which stopped the
// archival too after it wrote the mark, is cancelled by its recovery instead
// of run.
func TestTheRecoveryCancelsAnInstanceWhichHasNotRunOfAnArchivedDefinition(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("recovered-not-run-process", "only"), 100, 1)
	require.NoError(t, err)
	instance := startWithoutRunning(t, &engine, store, 100)
	// the archival wrote its mark, and stopped before it cancelled the instance
	require.NoError(t, store.UpdateProcessDefinitionArchivedAt(ctx, 100, new(time.Now())))

	require.NoError(t, engine.resumeProcessInstanceByKey(ctx, instance, &runProcessInstanceOutcome{}))
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store, instance))
	jobs, err := store.FindPendingProcessInstanceJobs(ctx, instance)
	require.NoError(t, err)
	assert.Empty(t, jobs, "the instance runs nothing")
}

// startWithoutRunning saves an instance of the definition with the token of
// its start event, as a start does before it runs the instance, and returns
// its key.
func startWithoutRunning(t *testing.T, engine *Engine, store storage.Storage, processDefinitionKey int64) int64 {
	t.Helper()
	definition, err := store.FindProcessDefinitionByKey(t.Context(), processDefinitionKey)
	require.NoError(t, err)
	batch := store.NewBatch()
	instance, _, err := engine.createInstance(t.Context(), batch, &definition, runtime.NewVariableHolder(nil, nil), &runtime.DefaultProcessInstance{})
	require.NoError(t, err)
	require.NoError(t, batch.Flush(t.Context()))
	require.Equal(t, runtime.ActivityStateReady, instanceState(t, store, instance.ProcessInstance().Key))
	return instance.ProcessInstance().Key
}

// The stored definition decides whether an instance starts, not the copy
// passed in.
func TestACopyOfAProcessDefinitionMarkedArchivedStartsAnInstanceOfOneWhichIsNot(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()

	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("marked-copy-process", "only"), 100, 1)
	require.NoError(t, err)
	copied, err := store.FindProcessDefinitionByKey(ctx, 100)
	require.NoError(t, err)
	copied.ArchivedAt = new(time.Now())

	instance, err := engine.CreateInstance(ctx, &copied, nil)
	require.NoError(t, err)
	assert.Equal(t, runtime.ActivityStateActive, instanceState(t, store, instance.ProcessInstance().Key))
}

func TestACancellationOfAnInstanceWhichEndedIsNoFailure(t *testing.T) {
	assert.True(t, instanceEnded(fmt.Errorf("cancel: %w", InvalidStateError)))
	assert.True(t, instanceEnded(fmt.Errorf("failed to create engine batch: %w", ErrInstanceAlreadyTerminal)))
	assert.False(t, instanceEnded(errors.New("storage unavailable")))
}

// A call activity bound to the version or the version tag of an archived
// definition starts no instance of it: the calling instance fails with an
// incident on the call activity. One bound to the latest version takes the
// newest version which is not archived, and fails where every version is
// archived.
func TestACallActivityStartsNoInstanceOfAnArchivedProcessDefinition(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	childID := "archived-called-child"

	first, err := engine.LoadFromBytes(ctx, []byte(callActivityVersionChildBPMN(childID, "first-task")), 100)
	require.NoError(t, err)
	second, err := engine.LoadFromBytes(ctx, []byte(callActivityVersionChildBPMN(childID, "second-task")), 200)
	require.NoError(t, err)
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, second.Key, time.Now(), true))

	call := func(t *testing.T, parentID string, versionAttribute string) (runtime.ProcessInstance, error) {
		parent, err := engine.LoadFromBytes(ctx, []byte(callActivityVersionParentBPMN(parentID, childID, versionAttribute)), store.GenerateId())
		require.NoError(t, err)
		return engine.CreateInstanceByKey(ctx, parent.Key, nil)
	}
	for name, versionAttribute := range map[string]string{
		"version":     ` version="2"`,
		"version tag": ` bindingType="versionTag" versionTag="VersionTag-second-task"`,
	} {
		t.Run(name, func(t *testing.T) {
			parent, err := call(t, "archived-caller-"+strings.ReplaceAll(name, " ", "-"), versionAttribute)
			require.ErrorIs(t, err, ErrProcessDefinitionArchived)
			assert.Equal(t, runtime.ActivityStateFailed, instanceState(t, store, parent.ProcessInstance().Key))
			incidents, err := store.FindIncidentsByProcessInstanceKey(ctx, parent.ProcessInstance().Key)
			require.NoError(t, err)
			require.Len(t, incidents, 1)
			assert.Contains(t, incidents[0].Message, "is archived")
			children, err := store.FindProcessInstancesByParentExecutionTokenKey(ctx, incidents[0].Token.Key)
			require.NoError(t, err)
			assert.Empty(t, children)
		})
	}

	t.Run("latest", func(t *testing.T) {
		parent, err := call(t, "latest-caller", "")
		require.NoError(t, err)
		child := waitForCalledInstanceJob(t, store, first.Key)
		assert.NotZero(t, child, "the newest version which is not archived is called")
		assert.Equal(t, runtime.ActivityStateActive, instanceState(t, store, parent.ProcessInstance().Key))

		require.NoError(t, engine.ArchiveProcessDefinition(ctx, first.Key, time.Now(), true))
		parent, err = call(t, "latest-caller-of-archived", "")
		require.ErrorIs(t, err, ErrProcessDefinitionArchived, "no version of the process is left to call")
		assert.Equal(t, runtime.ActivityStateFailed, instanceState(t, store, parent.ProcessInstance().Key))
		incidents, err := store.FindIncidentsByProcessInstanceKey(ctx, parent.ProcessInstance().Key)
		require.NoError(t, err)
		require.Len(t, incidents, 1)
		assert.Contains(t, incidents[0].Message, "every version of process "+childID+" is archived")
		assert.NotContains(t, incidents[0].Message, "failed to resolve", "the incident tells why, not a failure")
	})
}

// startToEndProcessXML is a process whose instances run from their start event
// to their end at once.
func startToEndProcessXML(processID string) []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="defs-%[1]s">
  <bpmn:process id="%[1]s" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>to-end</bpmn:outgoing></bpmn:startEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>to-end</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="to-end" sourceRef="start" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`, processID))
}

// A timer start event with a cycle which fires while its definition is
// archived renews its timer before the archival writes its mark, which then
// retires the renewed timer: no timer of the archived definition is left, and
// the instance is not started after the mark.
func TestAStartTimerFiringDuringTheArchivalLeavesNoTimer(t *testing.T) {
	store := newPausingStorage(t)
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, cycleStartAndReceiveTaskXML("renewed-start-process"), 100, 1)
	require.NoError(t, err)
	timers, err := store.FindProcessDefinitionTimersByElement(ctx, 100, "start-by-timer", runtime.TimerStateCreated)
	require.NoError(t, err)
	require.Len(t, timers, 1)

	store.flush.arm()
	fired := make(chan error, 1)
	go func() {
		_, _, err := engine.TriggerTimer(ctx, timers[0])
		fired <- err
	}()
	store.flush.await(t) // the timer is consumed and renewed, and the batch is not written yet
	archived := archiveInBackground(ctx, &engine, 100)
	awaitArchivalWaitingForAdmission(t, &engine, archived)

	store.flush.release()
	require.NoError(t, <-archived)
	assert.ErrorIs(t, <-fired, ErrProcessDefinitionArchived, "no instance starts after the mark")
	timers, err = store.FindProcessDefinitionTimersByElement(ctx, 100, "start-by-timer", runtime.TimerStateCreated)
	require.NoError(t, err)
	assert.Empty(t, timers)
}

// An archival sent again retires a subscription of the archived definition
// which is active, as one an earlier binary renewed while it archived.
func TestAnArchivalSentAgainRetiresASubscriptionLeftActive(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartXML("leaked-start-process"), 100, 1)
	require.NoError(t, err)
	archivedAt := time.Now()
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, archivedAt, true))

	definition, err := store.FindProcessDefinitionByKey(ctx, 100)
	require.NoError(t, err)
	startEvent := findStartEventById(&definition.Definitions.Process, "start")
	require.NotNil(t, startEvent)
	batch := store.NewBatch()
	require.NoError(t, engine.createMessageStartEventMessageSubscriptions(ctx, batch, startEvent.EventDefinitions[0], *startEvent, definition, nil))
	require.NoError(t, batch.Flush(ctx))
	require.Len(t, activeDefinitionMessageSubscriptionsOf(t, store, 100), 1)

	kept, err := engine.MarkProcessDefinitionArchived(ctx, 100, archivedAt.Add(time.Hour))
	require.NoError(t, err)
	assert.True(t, archivedAt.Equal(kept), "the moment of the first archival is kept")
	assert.Empty(t, activeDefinitionMessageSubscriptionsOf(t, store, 100))
}

// The archival or deletion of an older version registers nothing for the
// newer one, which keeps the start events it holds: a newer version whose
// registration fails, as one whose message name another process took, does
// not stop it.
func TestRetiringAnOlderVersionRegistersNothingForTheNewerOne(t *testing.T) {
	store := &refusingSubscriptionWrites{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("older-version-process", "first"), 100, 1)
	require.NoError(t, err)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("older-version-process", "second"), 150, 2)
	require.NoError(t, err)
	store.refuse(200)
	_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, messageStartXML("older-version-process"), 200, 3)
	require.ErrorIs(t, err, errRefusedWrite, "the start event of the newer version is not registered")
	_, err = store.FindProcessDefinitionByKey(ctx, 200)
	require.NoError(t, err, "the newer version is stored without its start event")

	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true))
	require.NoError(t, engine.DeleteProcessDefinition(ctx, 150, true))
	_, err = store.FindProcessDefinitionByKey(ctx, 150)
	assert.ErrorIs(t, err, storage.ErrNotFound)
}

// An instance which cannot be cancelled does not stop the cancellation of the
// others; the archival reports it, and sent again, cancels it.
func TestTheArchivalCancelsTheOtherInstancesWhereOneCannotBeCancelled(t *testing.T) {
	store := &unreadableInstance{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	defer engine.Stop()
	ctx := t.Context()
	_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, serviceTaskProcessXML("uncancellable-process", "only"), 100, 1)
	require.NoError(t, err)
	var keys []int64
	for range 3 {
		instance, err := engine.CreateInstanceByKey(ctx, 100, nil)
		require.NoError(t, err)
		keys = append(keys, instance.ProcessInstance().Key)
	}

	store.unreadableKey.Store(keys[0])
	err = engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true)
	require.ErrorIs(t, err, errUnreadableInstance)
	assert.Contains(t, err.Error(), "1 instances of archived process definition 100 are not cancelled")
	assert.Equal(t, runtime.ActivityStateActive, instanceState(t, store.Storage, keys[0]))
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store.Storage, keys[1]), "the instances after the one which failed are cancelled")
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store.Storage, keys[2]))

	store.unreadableKey.Store(0)
	require.NoError(t, engine.ArchiveProcessDefinition(ctx, 100, time.Now(), true))
	assert.Equal(t, runtime.ActivityStateTerminated, instanceState(t, store.Storage, keys[0]), "the archival sent again cancels it")
}

var errUnreadableInstance = errors.New("the instance cannot be read")

// unreadableInstance fails to read the instance with unreadableKey.
type unreadableInstance struct {
	*inmemory.Storage
	unreadableKey atomic.Int64
}

func (s *unreadableInstance) FindProcessInstanceByKey(ctx context.Context, processInstanceKey int64) (runtime.ProcessInstance, error) {
	if processInstanceKey == s.unreadableKey.Load() {
		return nil, errUnreadableInstance
	}
	return s.Storage.FindProcessInstanceByKey(ctx, processInstanceKey)
}

func activeDefinitionMessageSubscriptionsOf(t *testing.T, store *inmemory.Storage, definitionKey int64) []runtime.MessageSubscription {
	t.Helper()
	var active []runtime.MessageSubscription
	for _, subscription := range definitionMessageSubscriptionsOf(t, store, definitionKey) {
		if subscription.MessageSubscription().State == runtime.ActivityStateActive {
			active = append(active, subscription)
		}
	}
	return active
}
