package bpmn

import (
	"context"
	"errors"
	"testing"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAFailedWriteKeepsItsCause shows the caller of the engine can tell why a
// write failed, such as a partition which lost its leader, which is a passing
// condition, from a failure nobody expected.
func TestAFailedWriteKeepsItsCause(t *testing.T) {
	store := &failingWriteStorage{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	process, err := engine.LoadFromFile(t.Context(), "./test-cases/incident-job-input-refresh.bpmn")
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, map[string]any{"sourceValue": "original"})
	require.NoError(t, err)
	jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.NoError(t, engine.JobFailByKey(t.Context(), jobs[0].Key, "expected incident", nil, nil, nil, nil, nil))
	incidents, err := store.FindIncidentsByProcessInstanceKey(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, incidents, 1)
	store.failure = errors.New("not leader")

	assert.ErrorIs(t, engine.ResolveIncident(t.Context(), incidents[0].Key), store.failure)
	assert.ErrorIs(t, engine.JobAssignByKey(t.Context(), jobs[0].Key, new("jane")), store.failure)
}

// failingWriteStorage fails its writes with failure once that is set.
type failingWriteStorage struct {
	*inmemory.Storage
	failure error
}

func (s *failingWriteStorage) NewBatch() storage.Batch {
	return &failingWriteBatch{Batch: s.Storage.NewBatch(), store: s}
}

func (s *failingWriteStorage) SaveJob(ctx context.Context, job runtime.Job) error {
	if s.failure != nil {
		return s.failure
	}
	return s.Storage.SaveJob(ctx, job)
}

type failingWriteBatch struct {
	storage.Batch
	store *failingWriteStorage
}

func (b *failingWriteBatch) Flush(ctx context.Context) error {
	if b.store.failure != nil {
		return b.store.failure
	}
	return b.Batch.Flush(ctx)
}
