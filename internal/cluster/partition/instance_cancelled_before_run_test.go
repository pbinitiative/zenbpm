package partition

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	"github.com/pbinitiative/zenbpm/pkg/bpmn"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A new instance which is cancelled between its save and its run, as the
// archival of its definition cancels it, does not run, and its start returns
// it in the state the partition stores, not in the state it was saved in.
func TestAStartReturnsTheStoredStateOfAnInstanceCancelledBeforeItRan(t *testing.T) {
	partition, conf, clientMgr, testStore, server := prepareTestSetup(t, false)
	t.Cleanup(func() {
		require.NoError(t, partition.Stop())
		require.NoError(t, server.Close())
	})
	db := newTestDB(t, partition, conf, clientMgr, testStore, "test-instance-cancelled-before-run")
	store := &cancellingSavedInstanceStorage{Storage: db}
	engine := bpmn.NewEngine(bpmn.EngineWithStorage(store))
	t.Cleanup(engine.Stop)
	require.NoError(t, engine.Start(t.Context()))
	definition, err := engine.LoadFromFile(t.Context(), filepath.Join("..", "..", "..", "pkg", "bpmn", "test-cases", "simple_task.bpmn"))
	require.NoError(t, err)

	store.cancelNextSavedInstance(func(instanceKey int64) error {
		return engine.CancelInstanceByKey(t.Context(), instanceKey)
	})
	instance, err := engine.CreateInstanceByKey(t.Context(), definition.Key, nil)
	require.NoError(t, err, "the instance started")
	require.NoError(t, store.cancelErr)

	assert.Equal(t, runtime.ActivityStateTerminated, instance.ProcessInstance().GetState(), "the start returns the stored state")
	persisted, err := db.FindProcessInstanceByKey(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	assert.Equal(t, runtime.ActivityStateTerminated, persisted.ProcessInstance().GetState())
	jobs, err := db.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	assert.Empty(t, jobs, "the instance ran nothing")
}

// cancellingSavedInstanceStorage cancels the next instance a batch saves, once
// the batch is flushed, before the instance runs.
type cancellingSavedInstanceStorage struct {
	storage.Storage
	mu        sync.Mutex
	cancel    func(instanceKey int64) error
	cancelErr error
}

func (store *cancellingSavedInstanceStorage) cancelNextSavedInstance(cancel func(instanceKey int64) error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	store.cancel = cancel
}

func (store *cancellingSavedInstanceStorage) NewBatch() storage.Batch {
	return &cancellingSavedInstanceBatch{Batch: store.Storage.NewBatch(), store: store}
}

func (store *cancellingSavedInstanceStorage) saved(instanceKey int64) {
	store.mu.Lock()
	cancel := store.cancel
	store.cancel = nil
	store.mu.Unlock()
	if cancel == nil {
		return
	}
	err := cancel(instanceKey)
	store.mu.Lock()
	store.cancelErr = err
	store.mu.Unlock()
}

type cancellingSavedInstanceBatch struct {
	storage.Batch
	store            *cancellingSavedInstanceStorage
	savedInstanceKey int64
}

func (batch *cancellingSavedInstanceBatch) SaveProcessInstance(ctx context.Context, instance runtime.ProcessInstance) error {
	batch.savedInstanceKey = instance.ProcessInstance().Key
	return batch.Batch.SaveProcessInstance(ctx, instance)
}

func (batch *cancellingSavedInstanceBatch) Flush(ctx context.Context) error {
	if err := batch.Batch.Flush(ctx); err != nil {
		return err
	}
	if batch.savedInstanceKey != 0 {
		batch.store.saved(batch.savedInstanceKey)
	}
	return nil
}
