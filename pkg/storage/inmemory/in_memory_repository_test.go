package inmemory_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	bpmnruntime "github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/pbinitiative/zenbpm/pkg/storage/storagetest"
)

func TestFindLatestProcessDefinitionByIDAndVersionTagReturnsZeroKey(t *testing.T) {
	store := inmemory.NewStorage()
	definition := bpmnruntime.ProcessDefinition{
		Key:           0,
		BpmnProcessId: "zero-key-process",
		Version:       1,
		VersionTag:    "stable",
	}
	require.NoError(t, store.SaveProcessDefinition(t.Context(), definition))

	found, err := store.FindLatestProcessDefinitionByIDAndVersionTag(t.Context(), definition.BpmnProcessId, definition.VersionTag)

	assert.NotErrorIs(t, err, storage.ErrNotFound)
	require.NoError(t, err)
	assert.Equal(t, int64(0), found.Key)
}

func TestInMemoryStorage(t *testing.T) {
	var store storage.Storage = inmemory.NewStorage()

	tester := storagetest.StorageTester{}

	tests := tester.GetTests()
	tester.PrepareTestData(store, t)
	for name, testFunc := range tests {
		t.Run(name, testFunc(store, t))
	}
	t.Run("TestAdvanceTimers", tester.TestAdvanceTimers(store, t))
	t.Run("TestAnAdvanceTakesTheFiredTimersOfAWaitingCycleAlong", tester.TestAnAdvanceTakesTheFiredTimersOfAWaitingCycleAlong(store, t))
	t.Run("TestHasActiveSubProcessInstance", tester.TestHasActiveSubProcessInstance(store, t))
	t.Run("TestFindCancellableRootProcessInstanceKeys", tester.TestFindCancellableRootProcessInstanceKeys(store, t))
	t.Run("TestProcessDefinitionDeletion", tester.TestProcessDefinitionDeletion(store, t))
	t.Run("TestProcessDefinitionDeletionIsRecorded", tester.TestProcessDefinitionDeletionIsRecorded(store, t))
}

func TestBatchFlowNodeCountOperationsPreserveOrderAndPendingIncrement(t *testing.T) {
	store := inmemory.NewStorage()
	processInstanceKey := store.GenerateId()
	require.NoError(t, store.SaveProcessInstance(t.Context(), &bpmnruntime.DefaultProcessInstance{
		ProcessInstanceData: bpmnruntime.ProcessInstanceData{Key: processInstanceKey},
	}))

	batch := store.NewBatch()
	require.NoError(t, batch.IncrementFlowNodeCount(t.Context(), processInstanceKey))
	require.NoError(t, batch.ResetProcessInstanceFlowNodeCount(t.Context(), processInstanceKey))
	require.NoError(t, batch.Flush(t.Context()))
	count, err := store.GetFlowNodeCount(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.Zero(t, count, "a reset queued after an increment must run last")

	batch = store.NewBatch()
	require.NoError(t, batch.ResetProcessInstanceFlowNodeCount(t.Context(), processInstanceKey))
	require.NoError(t, batch.IncrementFlowNodeCount(t.Context(), processInstanceKey))
	require.NoError(t, batch.Flush(t.Context()))
	count, err = store.GetFlowNodeCount(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.Equal(t, int64(1), count, "an increment queued after a reset must run last")

	newProcessInstanceKey := store.GenerateId()
	batch = store.NewBatch()
	require.NoError(t, batch.IncrementFlowNodeCount(t.Context(), newProcessInstanceKey))
	require.NoError(t, batch.SaveProcessInstance(t.Context(), &bpmnruntime.DefaultProcessInstance{
		ProcessInstanceData: bpmnruntime.ProcessInstanceData{Key: newProcessInstanceKey},
	}))
	require.NoError(t, batch.Flush(t.Context()))
	count, err = store.GetFlowNodeCount(t.Context(), newProcessInstanceKey)
	require.NoError(t, err)
	require.Equal(t, int64(1), count, "an increment queued before process-instance creation must be retained")
}

func TestFlowNodeCountsAreConcurrentAndResetIsProcessScoped(t *testing.T) {
	const concurrentIncrements = 100
	store := inmemory.NewStorage()
	processInstanceKey := store.GenerateId()
	otherProcessInstanceKey := store.GenerateId()
	require.NoError(t, store.SaveProcessInstance(t.Context(), &bpmnruntime.DefaultProcessInstance{
		ProcessInstanceData: bpmnruntime.ProcessInstanceData{Key: processInstanceKey},
	}))
	require.NoError(t, store.SaveProcessInstance(t.Context(), &bpmnruntime.DefaultProcessInstance{
		ProcessInstanceData: bpmnruntime.ProcessInstanceData{Key: otherProcessInstanceKey},
	}))

	require.NoError(t, store.IncrementFlowNodeCount(t.Context(), otherProcessInstanceKey))
	var wg sync.WaitGroup
	errs := make(chan error, concurrentIncrements)
	for range concurrentIncrements {
		wg.Go(func() {
			errs <- store.IncrementFlowNodeCount(t.Context(), processInstanceKey)
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	count, err := store.GetFlowNodeCount(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.Equal(t, int64(concurrentIncrements), count)
	require.NoError(t, store.ResetProcessInstanceFlowNodeCount(t.Context(), processInstanceKey))
	count, err = store.GetFlowNodeCount(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.Zero(t, count)

	otherCount, err := store.GetFlowNodeCount(t.Context(), otherProcessInstanceKey)
	require.NoError(t, err)
	require.Equal(t, int64(1), otherCount)
}

func TestFlowNodeCountMutationForMissingProcessInstanceIsNoOp(t *testing.T) {
	store := inmemory.NewStorage()
	missingKey := store.GenerateId()

	require.NoError(t, store.IncrementFlowNodeCount(t.Context(), missingKey))
	require.NoError(t, store.ResetProcessInstanceFlowNodeCount(t.Context(), missingKey))
	count, err := store.GetFlowNodeCount(t.Context(), missingKey)
	require.NoError(t, err)
	assert.Zero(t, count)
}

// Verifies UpdateOutputFlowElementInstance mirrors SQL COALESCE on completed_at:
// once set, later updates (including nil) must not overwrite it.
func TestInMemoryUpdateOutputFlowElementInstancePreservesCompletedAt(t *testing.T) {
	store := inmemory.NewStorage()
	ctx := t.Context()

	first := time.Now().Truncate(time.Millisecond)
	second := first.Add(1 * time.Hour)

	saved := bpmnruntime.FlowElementInstance{
		Key:                store.GenerateId(),
		ProcessInstanceKey: store.GenerateId(),
		ElementId:          "preserve-completed-at",
		CreatedAt:          time.Now().Truncate(time.Millisecond),
		ExecutionTokenKey:  store.GenerateId(),
		InputVariables:     map[string]any{"in": "v"},
		OutputVariables:    map[string]any{},
	}
	assert.NoError(t, store.SaveFlowElementInstance(ctx, saved))

	assert.NoError(t, store.UpdateOutputFlowElementInstance(ctx, bpmnruntime.FlowElementInstance{
		Key:             saved.Key,
		OutputVariables: map[string]any{"out": "first"},
		CompletedAt:     &first,
	}))

	got, err := store.GetFlowElementInstanceByKey(ctx, saved.Key)
	assert.NoError(t, err)
	assert.NotNil(t, got.CompletedAt, "CompletedAt should be set after the first update")
	assert.True(t, got.CompletedAt.Equal(first), "CompletedAt should equal the first value, got %v want %v", *got.CompletedAt, first)
	assert.Equal(t, map[string]any{"out": "first"}, got.OutputVariables, "OutputVariables should reflect the first update")
	assert.Equal(t, saved.InputVariables, got.InputVariables, "InputVariables should be preserved")

	assert.NoError(t, store.UpdateOutputFlowElementInstance(ctx, bpmnruntime.FlowElementInstance{
		Key:             saved.Key,
		OutputVariables: map[string]any{"out": "second"},
		CompletedAt:     &second,
	}))

	got, err = store.GetFlowElementInstanceByKey(ctx, saved.Key)
	assert.NoError(t, err)
	if assert.NotNil(t, got.CompletedAt, "CompletedAt should remain set after a later update") {
		assert.True(t, got.CompletedAt.Equal(first),
			"CompletedAt must still be the first value (COALESCE), got %v want %v", *got.CompletedAt, first)
	}
	assert.Equal(t, map[string]any{"out": "second"}, got.OutputVariables, "OutputVariables should reflect the second update")

	assert.NoError(t, store.UpdateOutputFlowElementInstance(ctx, bpmnruntime.FlowElementInstance{
		Key:             saved.Key,
		OutputVariables: map[string]any{"out": "third"},
		CompletedAt:     nil,
	}))

	got, err = store.GetFlowElementInstanceByKey(ctx, saved.Key)
	assert.NoError(t, err)
	if assert.NotNil(t, got.CompletedAt, "CompletedAt must not be erased by a later nil update") {
		assert.True(t, got.CompletedAt.Equal(first),
			"CompletedAt must still be the first value after a nil update, got %v want %v", *got.CompletedAt, first)
	}
	assert.Equal(t, map[string]any{"out": "third"}, got.OutputVariables, "OutputVariables should reflect the third update")
}
