package bpmn

import (
	"context"
	"errors"
	"fmt"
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
	t.Cleanup(engine.Stop)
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

// TestAFailedReadKeepsItsCause shows the same of a read: a store which is not
// open (any more) is a passing condition as well.
func TestAFailedReadKeepsItsCause(t *testing.T) {
	store := &failingWriteStorage{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	t.Cleanup(engine.Stop)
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
	jobKey := jobs[0].Key

	store.jobReadFailure = errors.New("store not open")
	assert.ErrorIs(t, engine.JobAssignByKey(t.Context(), jobKey, new("jane")), store.jobReadFailure)
	assert.ErrorIs(t, engine.JobCompleteByKey(t.Context(), jobKey, nil), store.jobReadFailure)
	assert.ErrorIs(t, engine.JobFailByKey(t.Context(), jobKey, "failed", nil, nil, nil, nil, nil), store.jobReadFailure)
	assert.ErrorIs(t, engine.UpdateJobRetries(t.Context(), jobKey, 1, nil), store.jobReadFailure)
	assert.ErrorIs(t, engine.ResolveIncident(t.Context(), incidents[0].Key), store.jobReadFailure)

	// the cause is for the caller to classify, not for the requester to read:
	// the error of a statement quotes the statement and its parameters
	store.jobReadFailure = errors.New("error executing SQL statement SELECT secret")
	for name, err := range map[string]error{
		"assign":   engine.JobAssignByKey(t.Context(), jobKey, new("jane")),
		"complete": engine.JobCompleteByKey(t.Context(), jobKey, nil),
	} {
		require.ErrorIs(t, err, store.jobReadFailure, name)
		assert.NotContains(t, err.Error(), "SELECT secret", name)
	}
}

// TestAJobWhoseProcessInstanceIsNotFoundIsNotReportedAsNotFound shows a job
// which exists is not taken for one which does not when something it depends
// on is missing: its caller would answer 404 and give up the lock of the job.
// A store which cannot serve is still told apart there.
func TestAJobWhoseProcessInstanceIsNotFoundIsNotReportedAsNotFound(t *testing.T) {
	store := &failingWriteStorage{Storage: inmemory.NewStorage()}
	engine := NewEngine(EngineWithStorage(store))
	t.Cleanup(engine.Stop)
	process, err := engine.LoadFromFile(t.Context(), "./test-cases/incident-job-input-refresh.bpmn")
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, map[string]any{"sourceValue": "original"})
	require.NoError(t, err)
	jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	jobKey := jobs[0].Key

	store.instanceReadFailure = fmt.Errorf("failed to find process instance: %w", storage.ErrNotFound)
	for name, err := range map[string]error{
		"complete":       engine.JobCompleteByKey(t.Context(), jobKey, nil),
		"fail":           engine.JobFailByKey(t.Context(), jobKey, "failed", nil, nil, nil, nil, nil),
		"update retries": engine.UpdateJobRetries(t.Context(), jobKey, 1, nil),
	} {
		require.Error(t, err, name)
		assert.NotErrorIs(t, err, storage.ErrNotFound, name)
	}

	store.instanceReadFailure = errors.New("store not open")
	assert.ErrorIs(t, engine.JobCompleteByKey(t.Context(), jobKey, nil), store.instanceReadFailure)
	assert.ErrorIs(t, engine.JobFailByKey(t.Context(), jobKey, "failed", nil, nil, nil, nil, nil), store.instanceReadFailure)
}

// failingWriteStorage fails its writes with failure, and its reads of jobs
// with jobReadFailure, once they are set.
type failingWriteStorage struct {
	*inmemory.Storage
	failure             error
	jobReadFailure      error
	instanceReadFailure error
}

func (s *failingWriteStorage) FindProcessInstanceByKey(ctx context.Context, processInstanceKey int64) (runtime.ProcessInstance, error) {
	if s.instanceReadFailure != nil {
		return nil, s.instanceReadFailure
	}
	return s.Storage.FindProcessInstanceByKey(ctx, processInstanceKey)
}

func (s *failingWriteStorage) FindJobByJobKey(ctx context.Context, jobKey int64) (runtime.Job, error) {
	if s.jobReadFailure != nil {
		return runtime.Job{}, s.jobReadFailure
	}
	return s.Storage.FindJobByJobKey(ctx, jobKey)
}

func (s *failingWriteStorage) FindPendingProcessInstanceJobs(ctx context.Context, processInstanceKey int64) ([]runtime.Job, error) {
	if s.jobReadFailure != nil {
		return nil, s.jobReadFailure
	}
	return s.Storage.FindPendingProcessInstanceJobs(ctx, processInstanceKey)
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
