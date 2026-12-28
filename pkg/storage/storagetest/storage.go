package storagetest

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	stdruntime "runtime"

	"slices"

	bpmnruntime "github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	dmnruntime "github.com/pbinitiative/zenbpm/pkg/dmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type StorageTestFunc func(s storage.Storage, t *testing.T) func(t *testing.T)

type StorageTester struct {
	processDefinition bpmnruntime.ProcessDefinition
	processInstance   bpmnruntime.ProcessInstance
}

func (st *StorageTester) GetTests() map[string]StorageTestFunc {
	tests := map[string]StorageTestFunc{}

	// all test functions need to be registered here
	functions := []StorageTestFunc{
		st.TestProcessDefinitionStorageWriter,
		st.TestProcessDefinitionStorageReaderBasic,
		st.TestProcessDefinitionVersionTagLookup,
		st.TestProcessDefinitionVersionTagIsUnique,
		st.TestProcessDefinitionArchival,
		// st.TestProcessDefinitionStorageReaderFind,
		st.TestProcessInstanceStorageWriter,
		st.TestProcessInstanceStorageReader,
		st.TestFlowNodeCounter,
		st.TestTimerStorageWriter,
		st.TestTimerStorageReader,
		st.TestAStaleCopyDoesNotTakeAnAdvanceBack,
		st.TestJobStorageWriter,
		st.TestJobStorageReader,
		st.TestPendingJobsAreTheActiveCompletingAndFailedOnes,
		st.TestJobRetryStateRoundTrips,
		st.TestAJobLosesItsAssignee,
		st.TestAJobKeepsWhatItBelongsTo,
		st.TestActiveJobsLeaveOutJobsWaitingOutABackoff,
		st.TestJobFailuresAreListedNewestFirst,
		st.TestJobFailuresOfTheSameMomentAreListedByKey,
		st.TestAJobFailureIsFoundByTheDeliveryItNames,
		st.TestIncidentNamesItsJob,
		st.TestElementScopeRoundTrips,
		st.TestElementScopeIsSavedAndDeletedInABatch,
		st.TestAStoredElementScopeKeepsVariablesOfItsOwn,
		st.TestMessageStorageReader,
		st.TestMessageStorageWriter,
		st.TestTokenStorageReader,
		st.TestTokenStorageWriter,
		st.TestDecisionDefinitionStorageWriter,
		st.TestDecisionDefinitionStorageReaderGetSingle,
		st.TestDecisionDefinitionStorageReaderGetMultiple,
		st.TestDecisionStorageWriter,
		st.TestDecisionStorageReaderGetSingle,
		st.TestDecisionStorageReaderGetMultiple,
		st.TestSaveFlowElementInstanceWriter,
		st.TestFlowElementInstanceSaveUpdatesOnlyInputVariables,
		st.TestFlowElementInstanceReaderNotFound,
		st.TestFlowElementInstanceCompletedAt,
		st.TestFlowElementInstanceSaveWithCompletedAt,
		st.TestFlowElementInstanceUpdateOutputInsertPath,
		st.TestFlowElementInstanceExecutionTokenKeyPreserved,
		st.TestIncidentStorageWriter,
		st.TestIncidentStorageReader,
	}

	for _, function := range functions {
		funcName := getFunctionName(function)
		strippedName := funcName[strings.LastIndex(funcName, ".")+1:]
		tests[strippedName] = function
	}
	return tests
}

func getFunctionName(i any) string {
	return stdruntime.FuncForPC(reflect.ValueOf(i).Pointer()).Name()
}

func getProcessDefinition(r int64) bpmnruntime.ProcessDefinition {
	data := `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="Simple_Task_Process%d" name="aName" isExecutable="true"></bpmn:process></xml>`
	return bpmnruntime.ProcessDefinition{
		BpmnProcessId:   fmt.Sprintf("id-%d", r),
		Version:         1,
		Key:             r,
		BpmnData:        fmt.Sprintf(data, r),
		BpmnProcessName: fmt.Sprintf("process-%d", r),
		BpmnChecksum:    [16]byte{1},
	}
}

func getDmnResourceDefinition(r int64) dmnruntime.DmnResourceDefinition {
	data := `<?xml version="1.0" encoding="UTF-8"?><definitions xmlns="https://www.omg.org/spec/DMN/20191111/MODEL/" xmlns:dmndi="https://www.omg.org/spec/DMN/20191111/DMNDI/" xmlns:dc="http://www.omg.org/spec/DMN/20180521/DC/" id="Definitions_1e04521" name="DRD" namespace="http://camunda.org/schema/1.0/dmn" xmlns:modeler="http://camunda.org/schema/modeler/1.0" exporter="ZenBPM Modeler" exporterVersion="1.0.0"><decision id="Decision_0xcqx00" name="Decision 1"><decisionTable id="DecisionTable_0q2yhyz"><input id="Input_1"><inputExpression id="InputExpression_1" typeRef="string"><text></text></inputExpression></input><output id="Output_1" typeRef="string" /></decisionTable></decision><dmndi:DMNDI><dmndi:DMNDiagram><dmndi:DMNShape dmnElementRef="Decision_0xcqx00"><dc:Bounds height="80" width="180" x="160" y="100" /></dmndi:DMNShape></dmndi:DMNDiagram></dmndi:DMNDI></definitions>`
	return dmnruntime.DmnResourceDefinition{
		Id:                fmt.Sprintf("id-%d", r),
		Version:           1,
		Key:               r,
		DmnData:           []byte(fmt.Sprintf(data, r)),
		DmnChecksum:       [16]byte{1},
		DmnDefinitionName: fmt.Sprintf("resource-%d", r),
	}
}

func getDecisionDefinition(r int64, dmnResourceDefinitionKey int64) dmnruntime.DecisionDefinition {
	return dmnruntime.DecisionDefinition{
		Version:                  1,
		Id:                       fmt.Sprintf("id-%d", r),
		Key:                      r,
		VersionTag:               "123",
		DmnResourceDefinitionId:  fmt.Sprintf("id-%d", dmnResourceDefinitionKey),
		DmnResourceDefinitionKey: dmnResourceDefinitionKey,
	}
}

// prepareTestData will prepare common data for the tests
func (st *StorageTester) PrepareTestData(s storage.Storage, t *testing.T) {
	r := s.GenerateId()

	st.processDefinition = getProcessDefinition(r)
	err := s.SaveProcessDefinition(t.Context(), st.processDefinition)
	assert.NoError(t, err)

	st.processInstance = getProcessInstance(r, st.processDefinition)
	err = s.SaveProcessInstance(t.Context(), st.processInstance)
	assert.NoError(t, err)
}

func (st *StorageTester) TestProcessDefinitionStorageWriter(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		r := s.GenerateId()

		def := getProcessDefinition(r)

		err := s.SaveProcessDefinition(t.Context(), def)
		assert.NoError(t, err)

		definition, err := s.FindProcessDefinitionByKey(t.Context(), r)
		assert.NoError(t, err)
		assert.Equal(t, r, definition.Key)
	}
}

func (st *StorageTester) TestProcessDefinitionStorageReaderBasic(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()

		def := getProcessDefinition(r)

		err := s.SaveProcessDefinition(t.Context(), def)
		assert.NoError(t, err)

		secondVersion := def
		secondVersion.Key = s.GenerateId()
		secondVersion.Version = 2
		err = s.SaveProcessDefinition(t.Context(), secondVersion)
		assert.NoError(t, err)

		duplicateVersion := def
		duplicateVersion.Key = s.GenerateId()
		err = s.SaveProcessDefinition(t.Context(), duplicateVersion)
		assert.Error(t, err)

		definition, err := s.FindLatestProcessDefinitionById(t.Context(), def.BpmnProcessId)
		assert.NoError(t, err)
		assert.Equal(t, secondVersion.Key, definition.Key)
		assert.Equal(t, secondVersion.BpmnProcessName, definition.BpmnProcessName)

		// Exact version lookup is an optional optimization, not part of the public
		// Storage contract. Exercise it for stores that provide the capability.
		if exactReader, ok := s.(interface {
			FindProcessDefinitionByIDAndVersion(ctx context.Context, processDefinitionID string, version int32) (bpmnruntime.ProcessDefinition, error)
		}); ok {
			definition, err = exactReader.FindProcessDefinitionByIDAndVersion(t.Context(), def.BpmnProcessId, def.Version)
			assert.NoError(t, err)
			assert.Equal(t, def.Key, definition.Key)
			assert.Equal(t, def.BpmnProcessName, definition.BpmnProcessName)

			definition, err = exactReader.FindProcessDefinitionByIDAndVersion(t.Context(), def.BpmnProcessId, secondVersion.Version)
			assert.NoError(t, err)
			assert.Equal(t, secondVersion.Key, definition.Key)
			assert.Equal(t, secondVersion.BpmnProcessName, definition.BpmnProcessName)

			_, err = exactReader.FindProcessDefinitionByIDAndVersion(t.Context(), def.BpmnProcessId, 3)
			assert.ErrorIs(t, err, storage.ErrNotFound)
		}

		definition, err = s.FindProcessDefinitionByKey(t.Context(), def.Key)
		assert.NoError(t, err)
		assert.Equal(t, r, definition.Key)
		assert.Equal(t, def.BpmnProcessName, definition.BpmnProcessName)

		definitions, err := s.FindProcessDefinitionsById(t.Context(), def.BpmnProcessId)
		assert.NoError(t, err)
		assert.Len(t, definitions, 2)
		assert.Equal(t, definitions[0].Key, definition.Key)
		assert.Equal(t, def.BpmnProcessName, definitions[0].BpmnProcessName)

	}
}

func (st *StorageTester) TestProcessDefinitionVersionTagIsUnique(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		processID := fmt.Sprintf("unique-version-tag-process-%d", s.GenerateId())
		first := getProcessDefinition(s.GenerateId())
		first.BpmnProcessId = processID
		first.VersionTag = "stable"
		require.NoError(t, s.SaveProcessDefinition(t.Context(), first))

		conflicting := first
		conflicting.Key = s.GenerateId()
		conflicting.Version++
		assert.Error(t, s.SaveProcessDefinition(t.Context(), conflicting))
	}
}

func (st *StorageTester) TestProcessDefinitionVersionTagLookup(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		tagReader, ok := s.(interface {
			FindLatestProcessDefinitionByIDAndVersionTag(ctx context.Context, processDefinitionID string, versionTag string) (bpmnruntime.ProcessDefinition, error)
		})
		if !ok {
			t.Skip("storage does not implement version-tag lookup")
		}

		processID := fmt.Sprintf("version-tag-process-%d", s.GenerateId())
		v1 := getProcessDefinition(s.GenerateId())
		v1.BpmnProcessId = processID
		v1.Version = 1
		v1.VersionTag = "stable"
		require.NoError(t, s.SaveProcessDefinition(t.Context(), v1))

		v2 := v1
		v2.Key = s.GenerateId()
		v2.Version = 2
		v2.VersionTag = "beta"
		require.NoError(t, s.SaveProcessDefinition(t.Context(), v2))

		v3 := v1
		v3.Key = s.GenerateId()
		v3.Version = 3
		v3.VersionTag = "candidate"
		require.NoError(t, s.SaveProcessDefinition(t.Context(), v3))

		definition, err := tagReader.FindLatestProcessDefinitionByIDAndVersionTag(t.Context(), processID, "stable")
		require.NoError(t, err)
		assert.Equal(t, v1.Key, definition.Key)
		assert.Equal(t, int32(1), definition.Version)
		assert.Equal(t, "stable", definition.VersionTag)

		definition, err = tagReader.FindLatestProcessDefinitionByIDAndVersionTag(t.Context(), processID, "beta")
		require.NoError(t, err)
		assert.Equal(t, v2.Key, definition.Key)
		assert.Equal(t, int32(2), definition.Version)
		assert.Equal(t, "beta", definition.VersionTag)

		definition, err = tagReader.FindLatestProcessDefinitionByIDAndVersionTag(t.Context(), processID, "candidate")
		require.NoError(t, err)
		assert.Equal(t, v3.Key, definition.Key)
		assert.Equal(t, int32(3), definition.Version)
		assert.Equal(t, "candidate", definition.VersionTag)

		_, err = tagReader.FindLatestProcessDefinitionByIDAndVersionTag(t.Context(), processID, "missing")
		assert.ErrorIs(t, err, storage.ErrNotFound)
	}
}

// TestFindCancellableRootProcessInstanceKeys verifies that the active, the
// failed and the ready root instances of a definition are found by key, page by
// page. It
// stores process instances, so it is not one of GetTests, which are run on
// shared data, but is run after them, as TestHasActiveSubProcessInstance is.
func (st *StorageTester) TestFindCancellableRootProcessInstanceKeys(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		ctx := t.Context()
		definition := getProcessDefinition(s.GenerateId())
		require.NoError(t, s.SaveProcessDefinition(ctx, definition))
		other := getProcessDefinition(s.GenerateId())
		require.NoError(t, s.SaveProcessDefinition(ctx, other))

		var cancellable []int64
		for _, state := range []bpmnruntime.ActivityState{bpmnruntime.ActivityStateActive, bpmnruntime.ActivityStateFailed, bpmnruntime.ActivityStateReady} {
			instance := getProcessInstance(s.GenerateId(), definition)
			instance.ProcessInstance().State = state
			require.NoError(t, s.SaveProcessInstance(ctx, instance))
			cancellable = append(cancellable, instance.ProcessInstance().Key)
		}
		slices.Sort(cancellable)
		completed := getProcessInstance(s.GenerateId(), definition)
		completed.ProcessInstance().State = bpmnruntime.ActivityStateCompleted
		require.NoError(t, s.SaveProcessInstance(ctx, completed))
		require.NoError(t, s.SaveProcessInstance(ctx, getProcessInstance(s.GenerateId(), other)))

		first, err := s.FindCancellableRootProcessInstanceKeys(ctx, definition.Key, 0, 2)
		require.NoError(t, err)
		assert.Equal(t, cancellable[:2], first)
		rest, err := s.FindCancellableRootProcessInstanceKeys(ctx, definition.Key, first[len(first)-1], 2)
		require.NoError(t, err)
		assert.Equal(t, cancellable[2:], rest)
	}
}

// TestProcessDefinitionArchival verifies that an archived process definition
// carries the moment it was archived, also where the storage cached it before,
// that the latest version of its process is the newest one which is not
// archived, and that the mark can be taken back.
func (st *StorageTester) TestProcessDefinitionArchival(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		ctx := t.Context()
		processID := fmt.Sprintf("archived-process-%d", s.GenerateId())
		first := getProcessDefinition(s.GenerateId())
		first.BpmnProcessId = processID
		require.NoError(t, s.SaveProcessDefinition(ctx, first))
		second := getProcessDefinition(s.GenerateId())
		second.BpmnProcessId = processID
		second.Version = 2
		require.NoError(t, s.SaveProcessDefinition(ctx, second))
		latest, err := s.FindLatestProcessDefinitionById(ctx, processID)
		require.NoError(t, err)
		require.Equal(t, second.Key, latest.Key)
		require.Nil(t, latest.ArchivedAt)

		archivedAt := time.UnixMilli(time.Now().UnixMilli())
		batch := s.NewBatch()
		require.NoError(t, batch.UpdateProcessDefinitionArchivedAt(ctx, second.Key, &archivedAt))
		require.NoError(t, batch.Flush(ctx))

		archived, err := s.FindProcessDefinitionByKey(ctx, second.Key)
		require.NoError(t, err)
		require.NotNil(t, archived.ArchivedAt)
		assert.True(t, archivedAt.Equal(*archived.ArchivedAt))
		latest, err = s.FindLatestProcessDefinitionById(ctx, processID)
		require.NoError(t, err)
		assert.Equal(t, first.Key, latest.Key, "the latest version is the newest one which is not archived")
		versions, err := s.FindProcessDefinitionsById(ctx, processID)
		require.NoError(t, err)
		assert.Len(t, versions, 2, "an archived definition is still listed")

		require.NoError(t, s.UpdateProcessDefinitionArchivedAt(ctx, second.Key, nil))
		restored, err := s.FindProcessDefinitionByKey(ctx, second.Key)
		require.NoError(t, err)
		assert.Nil(t, restored.ArchivedAt)
		latest, err = s.FindLatestProcessDefinitionById(ctx, processID)
		require.NoError(t, err)
		assert.Equal(t, second.Key, latest.Key)
	}
}

// TestProcessDefinitionDeletion verifies that a process definition is deleted
// only while none of its instances, in whatever state, is left, after which
// the version before is the latest version of its process. It stores process
// instances, so it is run after GetTests, as TestHasActiveSubProcessInstance is.
func (st *StorageTester) TestProcessDefinitionDeletion(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		ctx := t.Context()
		processID := fmt.Sprintf("deleted-process-%d", s.GenerateId())
		first := getProcessDefinition(s.GenerateId())
		first.BpmnProcessId = processID
		require.NoError(t, s.SaveProcessDefinition(ctx, first))
		second := getProcessDefinition(s.GenerateId())
		second.BpmnProcessId = processID
		second.Version = 2
		require.NoError(t, s.SaveProcessDefinition(ctx, second))
		completed := getProcessInstance(s.GenerateId(), first)
		completed.ProcessInstance().State = bpmnruntime.ActivityStateCompleted
		require.NoError(t, s.SaveProcessInstance(ctx, completed))
		// a copy the storage keeps of the definition must not outlive it
		_, err := s.FindProcessDefinitionByKey(ctx, second.Key)
		require.NoError(t, err)

		deleted, err := s.DeleteProcessDefinition(ctx, first.Key)
		require.NoError(t, err)
		assert.False(t, deleted, "a definition an instance of which is left is not deleted")
		_, err = s.FindProcessDefinitionByKey(ctx, first.Key)
		require.NoError(t, err)

		deleted, err = s.DeleteProcessDefinition(ctx, second.Key)
		require.NoError(t, err)
		assert.True(t, deleted)
		_, err = s.FindProcessDefinitionByKey(ctx, second.Key)
		assert.ErrorIs(t, err, storage.ErrNotFound)
		latest, err := s.FindLatestProcessDefinitionById(ctx, processID)
		require.NoError(t, err)
		assert.Equal(t, first.Key, latest.Key)
	}
}

// TestProcessDefinitionDeletionIsRecorded verifies that the storage records
// the key of a deleted process definition, only of one it deleted, refuses to
// store a definition under the key, also in a batch, and stores one under it
// again once it forgot the deletion.
func (st *StorageTester) TestProcessDefinitionDeletionIsRecorded(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		ctx := t.Context()
		definition := getProcessDefinition(s.GenerateId())
		definition.BpmnProcessId = fmt.Sprintf("recorded-deletion-%d", s.GenerateId())
		require.NoError(t, s.SaveProcessDefinition(ctx, definition))
		inUse := getProcessDefinition(s.GenerateId())
		inUse.BpmnProcessId = definition.BpmnProcessId
		inUse.Version = 2
		require.NoError(t, s.SaveProcessDefinition(ctx, inUse))
		require.NoError(t, s.SaveProcessInstance(ctx, getProcessInstance(s.GenerateId(), inUse)))

		deleted, err := s.IsProcessDefinitionDeleted(ctx, definition.Key)
		require.NoError(t, err)
		assert.False(t, deleted, "a stored definition is not deleted")

		removed, err := s.DeleteProcessDefinition(ctx, inUse.Key)
		require.NoError(t, err)
		require.False(t, removed)
		deleted, err = s.IsProcessDefinitionDeleted(ctx, inUse.Key)
		require.NoError(t, err)
		assert.False(t, deleted, "a definition the storage did not delete is not recorded")

		removed, err = s.DeleteProcessDefinition(ctx, definition.Key)
		require.NoError(t, err)
		require.True(t, removed)
		deleted, err = s.IsProcessDefinitionDeleted(ctx, definition.Key)
		require.NoError(t, err)
		assert.True(t, deleted)

		assert.ErrorIs(t, s.SaveProcessDefinition(ctx, definition), storage.ErrProcessDefinitionDeleted)
		refused := s.NewBatch()
		require.NoError(t, refused.SaveProcessDefinition(ctx, definition))
		assert.ErrorIs(t, refused.Flush(ctx), storage.ErrProcessDefinitionDeleted)
		_, err = s.FindProcessDefinitionByKey(ctx, definition.Key)
		assert.ErrorIs(t, err, storage.ErrNotFound, "the key of a deleted definition is refused")
		deleted, err = s.IsProcessDefinitionDeleted(ctx, definition.Key)
		require.NoError(t, err)
		assert.True(t, deleted)

		restored := s.NewBatch()
		require.NoError(t, restored.ForgetProcessDefinitionDeletion(ctx, definition.Key))
		require.NoError(t, restored.SaveProcessDefinition(ctx, definition))
		require.NoError(t, restored.Flush(ctx))
		stored, err := s.FindProcessDefinitionByKey(ctx, definition.Key)
		require.NoError(t, err, "a definition whose deletion is forgotten is stored")
		assert.Equal(t, definition.Key, stored.Key)
		deleted, err = s.IsProcessDefinitionDeleted(ctx, definition.Key)
		require.NoError(t, err)
		assert.False(t, deleted, "a definition stored again is not deleted")
	}
}

func getProcessInstance(r int64, d bpmnruntime.ProcessDefinition, jobs ...bpmnruntime.Job) bpmnruntime.ProcessInstance {
	return &bpmnruntime.DefaultProcessInstance{
		ProcessInstanceData: bpmnruntime.ProcessInstanceData{
			Definition: &d,
			Key:        r,
			VariableHolder: bpmnruntime.NewVariableHolder(nil, map[string]interface{}{
				"v1":   float64(123),
				"var2": "val2",
			}),
			CreatedAt: time.Now().Truncate(time.Millisecond),
			State:     bpmnruntime.ActivityStateActive,
		},
	}
}

func getJob(key, piKey int64, token bpmnruntime.ExecutionToken) bpmnruntime.Job {
	return bpmnruntime.Job{
		ElementId:          fmt.Sprintf("job-%d", key),
		ElementType:        "USER_TASK",
		ElementInstanceKey: key + 200,
		ProcessInstanceKey: piKey,
		Key:                key,
		Type:               "test-job",
		State:              bpmnruntime.ActivityStateActive,
		CreatedAt:          time.Now().Truncate(time.Millisecond),
		Token:              token,
		InputVariables:     map[string]any{"foo": "bar"},
		Headers:            map[string]string{"content-type": "application/json", "retries-hint": "5"},
	}
}

func (st *StorageTester) TestProcessInstanceStorageWriter(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()
		token := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		}
		require.NoError(t, s.SaveToken(t.Context(), token))

		inst := getProcessInstance(r, st.processDefinition, getJob(r, st.processInstance.ProcessInstance().Key, token))

		err := s.SaveProcessInstance(t.Context(), inst)
		assert.NoError(t, err)
	}
}

func (st *StorageTester) TestProcessInstanceStorageReader(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()
		token := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		}
		require.NoError(t, s.SaveToken(t.Context(), token))

		inst := getProcessInstance(r, st.processDefinition, getJob(r, st.processInstance.ProcessInstance().Key, token))

		err := s.SaveProcessInstance(t.Context(), inst)
		assert.NoError(t, err)

		instance, err := s.FindProcessInstanceByKey(t.Context(), inst.ProcessInstance().Key)
		assert.NoError(t, err)
		assert.Equal(t, inst.ProcessInstance().Key, instance.ProcessInstance().Key)
		assert.Equal(t, inst.ProcessInstance().CreatedAt.Truncate(time.Millisecond), instance.ProcessInstance().CreatedAt.Truncate(time.Millisecond))
		assert.Equal(t, inst.ProcessInstance().VariableHolder, instance.ProcessInstance().VariableHolder)

		inst.ProcessInstance().StartElementId = new("storage-test-start")
		err = s.SaveProcessInstance(t.Context(), inst)
		assert.NoError(t, err)

		activeByDef, err := s.FindActiveProcessInstancesByDefinitionKeyAndStartElementId(t.Context(), st.processDefinition.Key, "storage-test-start")
		assert.NoError(t, err)
		assert.True(t, containsProcessInstanceKey(activeByDef, inst.ProcessInstance().Key),
			"active instance must be returned by FindActiveProcessInstancesByDefinitionKeyAndStartElementId")

		activeByOtherStart, err := s.FindActiveProcessInstancesByDefinitionKeyAndStartElementId(t.Context(), st.processDefinition.Key, "other-start")
		assert.NoError(t, err)
		assert.False(t, containsProcessInstanceKey(activeByOtherStart, inst.ProcessInstance().Key),
			"active instance must not be returned for a different start element")

		//testRefresh
		instance.ProcessInstance().State = bpmnruntime.ActivityStateTerminated
		err = s.SaveProcessInstance(t.Context(), instance)
		assert.NoError(t, err)
		err = s.RefreshProcessInstance(t.Context(), inst)
		assert.NoError(t, err)
		assert.Equal(t, bpmnruntime.ActivityStateTerminated, inst.ProcessInstance().State)

		activeByDef, err = s.FindActiveProcessInstancesByDefinitionKeyAndStartElementId(t.Context(), st.processDefinition.Key, "storage-test-start")
		assert.NoError(t, err)
		assert.False(t, containsProcessInstanceKey(activeByDef, inst.ProcessInstance().Key),
			"terminated instance must not be returned by FindActiveProcessInstancesByDefinitionKeyAndStartElementId")
	}
}

func (st *StorageTester) TestFlowNodeCounter(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		missingKey := s.GenerateId()
		require.NoError(t, s.IncrementFlowNodeCount(t.Context(), missingKey))
		count, err := s.GetFlowNodeCount(t.Context(), missingKey)
		require.NoError(t, err)
		assert.Zero(t, count, "incrementing a missing process instance must be a no-op")

		instanceKey := st.processInstance.ProcessInstance().Key
		require.NoError(t, s.IncrementFlowNodeCount(t.Context(), instanceKey))
		count, err = s.GetFlowNodeCount(t.Context(), instanceKey)
		require.NoError(t, err)
		assert.Equal(t, int64(1), count)
		require.NoError(t, s.ResetProcessInstanceFlowNodeCount(t.Context(), instanceKey))
		count, err = s.GetFlowNodeCount(t.Context(), instanceKey)
		require.NoError(t, err)
		assert.Zero(t, count)
	}
}

// TestHasActiveSubProcessInstance verifies that HasActiveSubProcessInstance
// reports child subprocess instances in both the ready and active states.
func (st *StorageTester) TestHasActiveSubProcessInstance(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		parentKey := s.GenerateId()
		parent := getProcessInstance(parentKey, st.processDefinition)
		assert.NoError(t, s.SaveProcessInstance(t.Context(), parent))

		parentToken := bpmnruntime.ExecutionToken{
			Key:                s.GenerateId(),
			ElementInstanceKey: s.GenerateId(),
			ProcessInstanceKey: parentKey,
			State:              bpmnruntime.TokenStateWaiting,
		}
		assert.NoError(t, s.SaveToken(t.Context(), parentToken))

		child := &bpmnruntime.SubProcessInstance{
			ParentProcessExecutionToken: parentToken,
			ProcessInstanceData: bpmnruntime.ProcessInstanceData{
				Definition: &st.processDefinition,
				Key:        s.GenerateId(),
				CreatedAt:  time.Now().Truncate(time.Millisecond),
				State:      bpmnruntime.ActivityStateReady,
			},
		}
		assert.NoError(t, s.SaveProcessInstance(t.Context(), child))

		hasActiveChild, err := s.HasActiveSubProcessInstance(t.Context(), parentKey)
		assert.NoError(t, err)
		assert.True(t, hasActiveChild, "a READY subprocess must keep its parent alive")

		child.ProcessInstance().State = bpmnruntime.ActivityStateActive
		assert.NoError(t, s.SaveProcessInstance(t.Context(), child))

		hasActiveChild, err = s.HasActiveSubProcessInstance(t.Context(), parentKey)
		assert.NoError(t, err)
		assert.True(t, hasActiveChild, "an ACTIVE subprocess must keep its parent alive")

		child.ProcessInstance().State = bpmnruntime.ActivityStateCompleted
		assert.NoError(t, s.SaveProcessInstance(t.Context(), child))

		hasActiveChild, err = s.HasActiveSubProcessInstance(t.Context(), parentKey)
		assert.NoError(t, err)
		assert.False(t, hasActiveChild, "a completed subprocess must not keep its parent alive")
	}
}

func getTimer(key, pdKey, piKey int64, originActivity bpmnruntime.Job) bpmnruntime.Timer {
	return bpmnruntime.Timer{
		ElementId:            fmt.Sprintf("timer-%d", key),
		Key:                  key,
		ElementInstanceKey:   &key,
		ProcessDefinitionKey: pdKey,
		ProcessInstanceKey:   &piKey,
		TimerState:           bpmnruntime.TimerStateCreated,
		CreatedAt:            time.Now().Truncate(time.Millisecond),
		DueAt:                time.Now().Add(1 * time.Hour).Truncate(time.Millisecond),
		Token: &bpmnruntime.ExecutionToken{
			Key:                key,
			ElementInstanceKey: key,
			ElementId:          "",
			ProcessInstanceKey: piKey,
			State:              bpmnruntime.TokenStateWaiting,
		},
		Duration: 1 * time.Hour,
		// what a timeCycle expression evaluated to is stored with the timer
		ResolvedCycle: "R3/PT1H",
	}
}

func (st *StorageTester) TestTimerStorageWriter(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()
		token := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		}
		require.NoError(t, s.SaveToken(t.Context(), token))

		job := getJob(r, st.processInstance.ProcessInstance().Key, token)
		err := s.SaveJob(t.Context(), job)
		assert.NoError(t, err)

		timer := getTimer(r, st.processDefinition.Key, st.processInstance.ProcessInstance().Key, job)

		err = s.SaveTimer(t.Context(), timer)
		assert.NoError(t, err)

		t.Run("Create and delete process definitions timers", func(t *testing.T) {
			pdTimerKey := s.GenerateId()
			pdTimer := bpmnruntime.Timer{
				ElementId:            fmt.Sprintf("timer-start-%d", pdTimerKey),
				Key:                  pdTimerKey,
				ElementInstanceKey:   nil,
				ProcessDefinitionKey: st.processDefinition.Key,
				ProcessInstanceKey:   nil,
				TimerState:           bpmnruntime.TimerStateCreated,
				CreatedAt:            time.Now().Truncate(time.Millisecond),
				DueAt:                time.Now().Add(1 * time.Hour).Truncate(time.Millisecond),
				Token:                nil,
			}
			err = s.SaveTimer(t.Context(), pdTimer)
			assert.NoError(t, err)

			err = s.DeleteProcessDefinitionsTimers(t.Context(), []int64{st.processDefinition.Key})
			assert.NoError(t, err)

			timers, err := s.FindTimersTo(t.Context(), pdTimer.DueAt.Add(1*time.Second))
			assert.NoError(t, err)
			foundProcessInstanceTimer := false
			for _, found := range timers {
				assert.NotEqual(t, pdTimerKey, found.Key, "process-definition-level timer should have been deleted")
				if found.Key == timer.Key {
					foundProcessInstanceTimer = true
				}
			}
			assert.True(t, foundProcessInstanceTimer, "process-instance timer should not have been deleted")
		})
	}
}

func (st *StorageTester) TestAdvanceTimers(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		// a called process below a sub process below the root, and an instance beside them
		newInstance := func(parent *bpmnruntime.ExecutionToken, processType bpmnruntime.ProcessType) bpmnruntime.ExecutionToken {
			data := bpmnruntime.ProcessInstanceData{
				Definition:     &st.processDefinition,
				Key:            s.GenerateId(),
				VariableHolder: bpmnruntime.NewVariableHolder(nil, map[string]any{}),
				CreatedAt:      time.Now().Truncate(time.Millisecond),
				State:          bpmnruntime.ActivityStateActive,
			}
			var instance bpmnruntime.ProcessInstance = &bpmnruntime.DefaultProcessInstance{ProcessInstanceData: data}
			switch processType {
			case bpmnruntime.ProcessTypeSubProcess:
				instance = &bpmnruntime.SubProcessInstance{ProcessInstanceData: data, ParentProcessExecutionToken: *parent}
			case bpmnruntime.ProcessTypeCallActivity:
				instance = &bpmnruntime.CallActivityInstance{ProcessInstanceData: data, ParentProcessExecutionToken: *parent}
			}
			require.NoError(t, s.SaveProcessInstance(t.Context(), instance))
			token := bpmnruntime.ExecutionToken{Key: s.GenerateId(), ProcessInstanceKey: data.Key, State: bpmnruntime.TokenStateWaiting}
			require.NoError(t, s.SaveToken(t.Context(), token))
			return token
		}
		newTimer := func(token *bpmnruntime.ExecutionToken, state bpmnruntime.TimerState) bpmnruntime.Timer {
			key := s.GenerateId()
			timer := getTimer(key, st.processDefinition.Key, 0, bpmnruntime.Job{})
			timer.TimerState = state
			timer.Token = token
			timer.ProcessInstanceKey = nil
			timer.ElementInstanceKey = nil
			if token != nil {
				timer.ProcessInstanceKey = &token.ProcessInstanceKey
				timer.ElementInstanceKey = &key
			}
			require.NoError(t, s.SaveTimer(t.Context(), timer))
			return timer
		}
		root := newInstance(nil, bpmnruntime.ProcessTypeDefault)
		subProcess := newInstance(&root, bpmnruntime.ProcessTypeSubProcess)
		called := newInstance(&subProcess, bpmnruntime.ProcessTypeCallActivity)
		other := newInstance(nil, bpmnruntime.ProcessTypeDefault)
		timers := map[string]bpmnruntime.Timer{
			"root":        newTimer(&root, bpmnruntime.TimerStateCreated),
			"sub process": newTimer(&subProcess, bpmnruntime.TimerStateCreated),
			"called":      newTimer(&called, bpmnruntime.TimerStateCreated),
			"other":       newTimer(&other, bpmnruntime.TimerStateCreated),
			"start event": newTimer(nil, bpmnruntime.TimerStateCreated),
			"triggered":   newTimer(&root, bpmnruntime.TimerStateTriggered),
			"cancelled":   newTimer(&root, bpmnruntime.TimerStateCancelled),
		}
		requireMoved := func(moved map[string]time.Duration) {
			t.Helper()
			for name, timer := range timers {
				stored, err := s.GetTimer(t.Context(), timer.Key)
				require.NoError(t, err)
				assert.Equal(t, moved[name].String(), timer.DueAt.Sub(stored.DueAt).String(), "%s", name)
				assert.Equal(t, timer.TimerState, stored.TimerState, "%s", name)
			}
		}

		advanced, err := s.AdvanceTimers(t.Context(), 5*time.Minute, &root.ProcessInstanceKey)
		require.NoError(t, err)
		assert.Equal(t, int64(3), advanced)
		requireMoved(map[string]time.Duration{"root": 5 * time.Minute, "sub process": 5 * time.Minute, "called": 5 * time.Minute})

		advanced, err = s.AdvanceTimers(t.Context(), 1500*time.Millisecond, &subProcess.ProcessInstanceKey)
		require.NoError(t, err)
		assert.Equal(t, int64(2), advanced, "the instance above a sub process is not below it")
		below := 5*time.Minute + 1500*time.Millisecond
		requireMoved(map[string]time.Duration{"root": 5 * time.Minute, "sub process": below, "called": below})

		advanced, err = s.AdvanceTimers(t.Context(), 5*time.Minute, new(s.GenerateId()))
		require.NoError(t, err)
		assert.Zero(t, advanced)

		// the other tests have left timers in the storage
		waiting, err := s.FindTimersTo(t.Context(), time.Now().AddDate(100, 0, 0))
		require.NoError(t, err)
		advanced, err = s.AdvanceTimers(t.Context(), 10*time.Minute, nil)
		require.NoError(t, err)
		assert.Equal(t, int64(len(waiting)), advanced)
		requireMoved(map[string]time.Duration{
			"root": 15 * time.Minute, "sub process": below + 10*time.Minute, "called": below + 10*time.Minute,
			"other": 10 * time.Minute, "start event": 10 * time.Minute,
		})
	}
}

// A cycle is counted from its first due date, which its fired timers have.
func (st *StorageTester) TestAnAdvanceTakesTheFiredTimersOfAWaitingCycleAlong(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		newTimer := func(elementId string, processInstanceKey *int64, state bpmnruntime.TimerState) bpmnruntime.Timer {
			timer := getTimer(s.GenerateId(), st.processDefinition.Key, 0, bpmnruntime.Job{})
			timer.ElementId, timer.ProcessInstanceKey, timer.TimerState = elementId, processInstanceKey, state
			timer.Token, timer.ElementInstanceKey = nil, nil
			require.NoError(t, s.SaveTimer(t.Context(), timer))
			return timer
		}
		requireMovedBy := func(timer bpmnruntime.Timer, by time.Duration, name string) {
			t.Helper()
			stored, err := s.GetTimer(t.Context(), timer.Key)
			require.NoError(t, err)
			assert.Equal(t, by.String(), timer.DueAt.Sub(stored.DueAt).String(), name)
		}
		instance, other := new(s.GenerateId()), new(s.GenerateId())
		for _, key := range []*int64{instance, other} {
			require.NoError(t, s.SaveProcessInstance(t.Context(), &bpmnruntime.DefaultProcessInstance{ProcessInstanceData: bpmnruntime.ProcessInstanceData{
				Definition: &st.processDefinition, Key: *key, VariableHolder: bpmnruntime.NewVariableHolder(nil, map[string]any{}),
				CreatedAt: time.Now().Truncate(time.Millisecond), State: bpmnruntime.ActivityStateActive,
			}}))
		}
		cycle, ended := fmt.Sprintf("cycle-%d", *instance), fmt.Sprintf("ended-%d", *instance)
		newTimer(cycle, instance, bpmnruntime.TimerStateCreated)
		fired := newTimer(cycle, instance, bpmnruntime.TimerStateTriggered)
		cancelled := newTimer(cycle, instance, bpmnruntime.TimerStateCancelled)
		firedOfEnded := newTimer(ended, instance, bpmnruntime.TimerStateTriggered)
		firedOfOther := newTimer(cycle, other, bpmnruntime.TimerStateTriggered)
		newTimer(cycle, nil, bpmnruntime.TimerStateCreated)
		firedOfDefinition := newTimer(cycle, nil, bpmnruntime.TimerStateTriggered)

		advanced, err := s.AdvanceTimers(t.Context(), 5*time.Minute, instance)
		require.NoError(t, err)
		assert.Equal(t, int64(1), advanced, "only the waiting timer counts")
		requireMovedBy(fired, 5*time.Minute, "fired timer of the cycle")
		requireMovedBy(firedOfDefinition, 0, "start event of the definition")

		_, err = s.AdvanceTimers(t.Context(), 5*time.Minute, nil)
		require.NoError(t, err)
		requireMovedBy(fired, 10*time.Minute, "fired timer of the cycle")
		requireMovedBy(firedOfDefinition, 5*time.Minute, "start event of the definition")
		requireMovedBy(cancelled, 0, "cancelled timer")
		requireMovedBy(firedOfEnded, 0, "cycle which has ended")
		requireMovedBy(firedOfOther, 0, "instance without a waiting timer")
	}
}

// Whoever fires or cancels a timer saves a copy which may have been read before the timer was moved.
func (st *StorageTester) TestAStaleCopyDoesNotTakeAnAdvanceBack(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		key := s.GenerateId()
		timer := getTimer(key, st.processDefinition.Key, 0, bpmnruntime.Job{})
		timer.Token, timer.ProcessInstanceKey, timer.ElementInstanceKey = nil, nil, nil
		require.NoError(t, s.SaveTimer(t.Context(), timer))
		_, err := s.AdvanceTimers(t.Context(), 5*time.Minute, nil)
		require.NoError(t, err)

		timer.TimerState = bpmnruntime.TimerStateTriggered
		require.NoError(t, s.SaveTimer(t.Context(), timer))

		stored, err := s.GetTimer(t.Context(), key)
		require.NoError(t, err)
		assert.Equal(t, bpmnruntime.TimerStateTriggered, stored.TimerState)
		assert.WithinDuration(t, timer.DueAt.Add(-5*time.Minute), stored.DueAt, 0)
	}
}

func (st *StorageTester) TestTimerStorageReader(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()
		token := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		}
		require.NoError(t, s.SaveToken(t.Context(), token))

		job := getJob(r, st.processInstance.ProcessInstance().Key, token)
		err := s.SaveJob(t.Context(), job)
		assert.NoError(t, err)

		timer := getTimer(r, st.processDefinition.Key, st.processInstance.ProcessInstance().Key, job)

		err = s.SaveToken(t.Context(), *timer.Token)
		assert.NoError(t, err)

		err = s.SaveTimer(t.Context(), timer)
		assert.NoError(t, err)

		timers, err := s.FindTimersTo(t.Context(), timer.DueAt.Add(1*time.Second))
		assert.NoError(t, err)
		assert.Truef(t, slices.ContainsFunc(timers, timer.EqualTo), "expected to find timer %v in timers array: %+v", timer, timers)

		timers, err = s.FindTokenActiveTimerSubscriptions(t.Context(), timer.Token.Key)
		assert.NoError(t, err)
		assert.Truef(t, slices.ContainsFunc(timers, timer.EqualTo), "expected to find timer %v in timers array: %+v", timer, timers)

		timers, err = s.FindProcessDefinitionTimers(t.Context(), st.processDefinition.Key, bpmnruntime.TimerStateCreated)
		assert.NoError(t, err)
		assert.Truef(t, slices.ContainsFunc(timers, timer.EqualTo), "expected to find timer %v in FindProcessDefinitionTimers result: %+v", timer, timers)

		timers, err = s.FindProcessDefinitionTimers(t.Context(), st.processDefinition.Key, bpmnruntime.TimerStateTriggered)
		assert.NoError(t, err)
		assert.Falsef(t, slices.ContainsFunc(timers, timer.EqualTo), "timer in TimerStateCreated should not appear in TimerStateTriggered results: %+v", timers)

		// Element-aware instance query returns the timer for its element only.
		timers, err = s.FindProcessInstanceTimersByElement(t.Context(), *timer.ProcessInstanceKey, timer.ElementId, bpmnruntime.TimerStateCreated)
		assert.NoError(t, err)
		assert.Truef(t, slices.ContainsFunc(timers, timer.EqualTo), "expected to find timer %v in FindProcessInstanceTimersByElement result: %+v", timer, timers)

		timers, err = s.FindProcessInstanceTimersByElement(t.Context(), *timer.ProcessInstanceKey, timer.ElementId+"-other", bpmnruntime.TimerStateCreated)
		assert.NoError(t, err)
		assert.Falsef(t, slices.ContainsFunc(timers, timer.EqualTo), "timer should not be returned for a different element id: %+v", timers)

		// Definition-level (process_instance_key IS NULL) element-aware query.
		defTimerKey := s.GenerateId()
		defTimer := bpmnruntime.Timer{
			ElementId:            fmt.Sprintf("def-timer-%d", defTimerKey),
			Key:                  defTimerKey,
			ProcessDefinitionKey: st.processDefinition.Key,
			TimerState:           bpmnruntime.TimerStateCreated,
			CreatedAt:            time.Now().Truncate(time.Millisecond),
			DueAt:                time.Now().Add(1 * time.Hour).Truncate(time.Millisecond),
			Duration:             1 * time.Hour,
		}
		err = s.SaveTimer(t.Context(), defTimer)
		assert.NoError(t, err)

		timers, err = s.FindProcessDefinitionTimersByElement(t.Context(), st.processDefinition.Key, defTimer.ElementId, bpmnruntime.TimerStateCreated)
		assert.NoError(t, err)
		assert.Truef(t, slices.ContainsFunc(timers, defTimer.EqualTo), "expected to find definition timer %v in FindProcessDefinitionTimersByElement result: %+v", defTimer, timers)
		assert.Falsef(t, slices.ContainsFunc(timers, timer.EqualTo), "instance-scoped timer must not appear in definition-level element results: %+v", timers)

		timerTest, err := s.GetTimer(t.Context(), timer.Token.Key)
		assert.NoError(t, err)
		assert.Equal(t, timer.Key, timerTest.Key)
	}
}

func (st *StorageTester) TestJobStorageWriter(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()
		token := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		}
		require.NoError(t, s.SaveToken(t.Context(), token))

		job := getJob(r, st.processInstance.ProcessInstance().Key, token)

		err := s.SaveJob(t.Context(), job)
		assert.Nil(t, err)
	}
}

func (st *StorageTester) TestJobStorageReader(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()
		token := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		}
		require.NoError(t, s.SaveToken(t.Context(), token))

		job := getJob(r, st.processInstance.ProcessInstance().Key, token)
		err := s.SaveJob(t.Context(), job)
		assert.NoError(t, err)

		jobs, err := s.FindPendingProcessInstanceJobs(t.Context(), st.processInstance.ProcessInstance().Key)
		assert.NoError(t, err)
		assert.Contains(t, jobs, job)

		storeJob, err := s.FindJobByJobKey(t.Context(), job.Key)
		assert.NoError(t, err)
		assert.Equal(t, job, storeJob)
		assert.NotEmpty(t, job.Type)

		storeJobs, err := s.GetJobsInStateByTokenKey(t.Context(), token.Key, []bpmnruntime.ActivityState{bpmnruntime.ActivityStateActive})
		assert.NoError(t, err)
		assert.Equal(t, 1, len(storeJobs))
		assert.Equal(t, job, storeJobs[0])
		assert.NotEmpty(t, storeJobs[0].Type)
	}
}

func (st *StorageTester) TestPendingJobsAreTheActiveCompletingAndFailedOnes(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		keysByState := map[bpmnruntime.ActivityState]int64{}
		for _, state := range []bpmnruntime.ActivityState{
			bpmnruntime.ActivityStateActive,
			bpmnruntime.ActivityStateCompleting,
			bpmnruntime.ActivityStateFailed,
			bpmnruntime.ActivityStateCompleted,
			bpmnruntime.ActivityStateTerminated,
		} {
			keysByState[state] = st.saveJobWithToken(t, s, func(job *bpmnruntime.Job) {
				job.State = state
			}).Key
		}

		jobs, err := s.FindPendingProcessInstanceJobs(t.Context(), st.processInstance.ProcessInstance().Key)
		require.NoError(t, err)
		pendingKeys := make([]int64, len(jobs))
		for i, job := range jobs {
			pendingKeys[i] = job.Key
		}
		assert.Contains(t, pendingKeys, keysByState[bpmnruntime.ActivityStateActive])
		assert.Contains(t, pendingKeys, keysByState[bpmnruntime.ActivityStateCompleting])
		assert.Contains(t, pendingKeys, keysByState[bpmnruntime.ActivityStateFailed], "the resolution of an incident finds its failed job here")
		assert.NotContains(t, pendingKeys, keysByState[bpmnruntime.ActivityStateCompleted])
		assert.NotContains(t, pendingKeys, keysByState[bpmnruntime.ActivityStateTerminated])
	}
}

func (st *StorageTester) TestJobRetryStateRoundTrips(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		job := st.saveJobWithToken(t, s, func(job *bpmnruntime.Job) {
			job.Retries = 2
			job.Attempts = 1
			job.RetryAt = new(time.Now().Add(time.Minute).Truncate(time.Millisecond))
			job.LastFailureMessage = new("payment service unavailable")
			job.RetryBackoff = []time.Duration{time.Second, 3 * time.Second}
			job.RetriesSetByOperator = true
			job.DeliveryToken = 3
			job.FailedDeliveryToken = 2
		})

		stored, err := s.FindJobByJobKey(t.Context(), job.Key)
		require.NoError(t, err)
		assert.Equal(t, job, stored)

		job.Retries = 0
		job.RetryAt = nil
		job.RetriesSetByOperator = false
		job.State = bpmnruntime.ActivityStateFailed
		job.FailedDeliveryToken = 3
		// a copy read before a delivery was recorded carries the token before it
		job.DeliveryToken = 2
		require.NoError(t, s.SaveJob(t.Context(), job))
		stored, err = s.FindJobByJobKey(t.Context(), job.Key)
		require.NoError(t, err)
		assert.Zero(t, stored.Retries)
		assert.Nil(t, stored.RetryAt)
		assert.False(t, stored.RetriesSetByOperator)
		assert.Equal(t, bpmnruntime.ActivityStateFailed, stored.State)
		assert.Equal(t, int32(1), stored.Attempts)
		assert.Equal(t, int64(3), stored.FailedDeliveryToken)
		assert.Equal(t, int64(3), stored.DeliveryToken, "saving a job never takes its delivery token back")
	}
}

// TestAJobLosesItsAssignee shows a job saved without its assignee is stored as
// assigned to nobody, not to an empty name.
func (st *StorageTester) TestAJobLosesItsAssignee(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		job := st.saveJobWithToken(t, s, func(job *bpmnruntime.Job) { job.Assignee = new("jane") })
		stored, err := s.FindJobByJobKey(t.Context(), job.Key)
		require.NoError(t, err)
		require.Equal(t, new("jane"), stored.Assignee)

		job.Assignee = nil
		require.NoError(t, s.SaveJob(t.Context(), job))
		stored, err = s.FindJobByJobKey(t.Context(), job.Key)
		require.NoError(t, err)
		assert.Nil(t, stored.Assignee)
	}
}

func (st *StorageTester) TestAJobKeepsWhatItBelongsTo(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		ofAnElement := st.saveJobWithToken(t, s, func(*bpmnruntime.Job) {})
		ofAListener := st.saveJobWithToken(t, s, func(job *bpmnruntime.Job) {
			job.Kind = bpmnruntime.JobKindExecutionListener
			job.ListenerEventType = "start"
		})

		stored, err := s.FindJobByJobKey(t.Context(), ofAnElement.Key)
		require.NoError(t, err)
		assert.Equal(t, bpmnruntime.JobKindElement, stored.Kind)
		assert.Empty(t, stored.ListenerEventType)

		stored, err = s.FindJobByJobKey(t.Context(), ofAListener.Key)
		require.NoError(t, err)
		assert.Equal(t, bpmnruntime.JobKindExecutionListener, stored.Kind)
		assert.Equal(t, "start", stored.ListenerEventType)

		ofAListener.State = bpmnruntime.ActivityStateCompleted
		ofAListener.Kind = bpmnruntime.JobKindElement
		ofAListener.ListenerEventType = ""
		require.NoError(t, s.SaveJob(t.Context(), ofAListener))
		stored, err = s.FindJobByJobKey(t.Context(), ofAListener.Key)
		require.NoError(t, err)
		assert.Equal(t, bpmnruntime.ActivityStateCompleted, stored.State)
		assert.Equal(t, bpmnruntime.JobKindExecutionListener, stored.Kind, "an update leaves what the job belongs to")
		assert.Equal(t, "start", stored.ListenerEventType)
	}
}

func (st *StorageTester) TestElementScopeRoundTrips(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		elementInstanceKey := s.GenerateId()
		_, err := s.FindElementScope(t.Context(), elementInstanceKey)
		require.ErrorIs(t, err, storage.ErrNotFound, "an element instance without a scope")

		scope := bpmnruntime.ElementScope{
			ElementInstanceKey: elementInstanceKey,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			Phase:              bpmnruntime.ElementPhaseActivating,
			ListenerIndex:      1,
			InputVariables:     map[string]any{"mapped": "value"},
			LocalVariables:     map[string]any{"fromListener": map[string]any{"nested": true}},
		}
		require.NoError(t, s.SaveElementScope(t.Context(), scope))
		stored, err := s.FindElementScope(t.Context(), elementInstanceKey)
		require.NoError(t, err)
		assert.Equal(t, scope, stored)

		scope.Phase = bpmnruntime.ElementPhaseCompleting
		scope.ListenerIndex = 0
		scope.InputVariables = nil
		scope.LocalVariables = nil
		require.NoError(t, s.SaveElementScope(t.Context(), scope), "saving again replaces the scope")
		stored, err = s.FindElementScope(t.Context(), elementInstanceKey)
		require.NoError(t, err)
		assert.Equal(t, bpmnruntime.ElementPhaseCompleting, stored.Phase)
		assert.Zero(t, stored.ListenerIndex)
		assert.Equal(t, map[string]any{}, stored.InputVariables, "a scope without variables reads back with maps to write to")
		assert.Equal(t, map[string]any{}, stored.LocalVariables)

		require.NoError(t, s.DeleteElementScope(t.Context(), elementInstanceKey))
		_, err = s.FindElementScope(t.Context(), elementInstanceKey)
		require.ErrorIs(t, err, storage.ErrNotFound)
		require.NoError(t, s.DeleteElementScope(t.Context(), elementInstanceKey), "deleting a scope which is gone succeeds")
	}
}

func (st *StorageTester) TestElementScopeIsSavedAndDeletedInABatch(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		kept := bpmnruntime.NewElementScope(bpmnruntime.ExecutionToken{
			ElementInstanceKey: s.GenerateId(), ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
		})
		left := bpmnruntime.NewElementScope(bpmnruntime.ExecutionToken{
			ElementInstanceKey: s.GenerateId(), ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
		})
		require.NoError(t, s.SaveElementScope(t.Context(), left))

		// as the completion of a listener's job writes them: the scope which
		// moved on, the completed job and the token set running, all or none
		listenerJob := st.saveJobWithToken(t, s, func(job *bpmnruntime.Job) {
			job.Kind = bpmnruntime.JobKindExecutionListener
			job.ListenerEventType = "start"
			job.ElementInstanceKey = kept.ElementInstanceKey
		})
		listenerJob.State = bpmnruntime.ActivityStateCompleted
		listenerJob.Token.State = bpmnruntime.TokenStateRunning
		// the tests share one storage, and those of the running tokens expect
		// to find no running token but their own
		t.Cleanup(func() {
			ended := listenerJob.Token
			ended.State = bpmnruntime.TokenStateCompleted
			assert.NoError(t, s.SaveToken(context.Background(), ended))
		})

		batch := s.NewBatch()
		require.NoError(t, batch.SaveElementScope(t.Context(), kept))
		require.NoError(t, batch.DeleteElementScope(t.Context(), left.ElementInstanceKey))
		require.NoError(t, batch.SaveJob(t.Context(), listenerJob))
		require.NoError(t, batch.SaveToken(t.Context(), listenerJob.Token))
		_, err := s.FindElementScope(t.Context(), kept.ElementInstanceKey)
		require.ErrorIs(t, err, storage.ErrNotFound, "nothing is written before the batch is flushed")
		_, err = s.FindElementScope(t.Context(), left.ElementInstanceKey)
		require.NoError(t, err, "nothing is deleted before the batch is flushed")
		storedJob, err := s.FindJobByJobKey(t.Context(), listenerJob.Key)
		require.NoError(t, err)
		assert.Equal(t, bpmnruntime.ActivityStateActive, storedJob.State, "the job of the batch is not written alone")
		storedToken, err := s.GetTokenByKey(t.Context(), listenerJob.Token.Key)
		require.NoError(t, err)
		assert.Equal(t, bpmnruntime.TokenStateWaiting, storedToken.State, "the token of the batch is not written alone")
		require.NoError(t, batch.Flush(t.Context()))

		stored, err := s.FindElementScope(t.Context(), kept.ElementInstanceKey)
		require.NoError(t, err)
		assert.Equal(t, kept, stored)
		_, err = s.FindElementScope(t.Context(), left.ElementInstanceKey)
		require.ErrorIs(t, err, storage.ErrNotFound)
		storedJob, err = s.FindJobByJobKey(t.Context(), listenerJob.Key)
		require.NoError(t, err)
		assert.Equal(t, bpmnruntime.ActivityStateCompleted, storedJob.State)
		storedToken, err = s.GetTokenByKey(t.Context(), listenerJob.Token.Key)
		require.NoError(t, err)
		assert.Equal(t, bpmnruntime.TokenStateRunning, storedToken.State)
	}
}

func (st *StorageTester) TestActiveJobsLeaveOutJobsWaitingOutABackoff(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		jobType := fmt.Sprintf("backoff-test-%d", s.GenerateId())
		inBackoff := st.saveJobWithToken(t, s, func(job *bpmnruntime.Job) {
			job.Type = jobType
			job.RetryAt = new(time.Now().Add(time.Hour).Truncate(time.Millisecond))
		})
		backoffPassed := st.saveJobWithToken(t, s, func(job *bpmnruntime.Job) {
			job.Type = jobType
			job.RetryAt = new(time.Now().Add(-time.Second).Truncate(time.Millisecond))
		})
		neverFailed := st.saveJobWithToken(t, s, func(job *bpmnruntime.Job) {
			job.Type = jobType
		})

		jobs, err := s.FindActiveJobsByType(t.Context(), jobType)
		require.NoError(t, err)
		keys := make([]int64, len(jobs))
		for i, job := range jobs {
			keys[i] = job.Key
		}
		assert.ElementsMatch(t, []int64{backoffPassed.Key, neverFailed.Key}, keys)
		assert.NotContains(t, keys, inBackoff.Key)
	}
}

func (st *StorageTester) TestJobFailuresAreListedNewestFirst(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		job := st.saveJobWithToken(t, s, nil)
		failedAt := time.Now().Truncate(time.Millisecond)
		first := bpmnruntime.JobFailure{
			Key:                s.GenerateId(),
			JobKey:             job.Key,
			ProcessInstanceKey: job.ProcessInstanceKey,
			Attempt:            1,
			FailedAt:           failedAt.Add(-time.Minute),
			RetryAt:            new(failedAt.Add(-50 * time.Second)),
			Message:            "first",
		}
		second := bpmnruntime.JobFailure{
			Key:                s.GenerateId(),
			JobKey:             job.Key,
			ProcessInstanceKey: job.ProcessInstanceKey,
			Attempt:            2,
			FailedAt:           failedAt,
			Message:            "second",
			IncidentKey:        new(s.GenerateId()),
			DeliveryToken:      new(int64(2)),
		}
		batch := s.NewBatch()
		require.NoError(t, batch.SaveJobFailure(t.Context(), first))
		require.NoError(t, batch.SaveJobFailure(t.Context(), second))
		require.NoError(t, batch.Flush(t.Context()))

		failures, err := s.FindJobFailures(t.Context(), job.Key)
		require.NoError(t, err)
		assert.Equal(t, []bpmnruntime.JobFailure{second, first}, failures)

		failures, err = s.FindJobFailures(t.Context(), s.GenerateId())
		require.NoError(t, err)
		assert.Empty(t, failures)
	}
}

// TestJobFailuresOfTheSameMomentAreListedByKey shows failures recorded within
// one tick of a coarse clock are listed by key, the order they were recorded
// in, and not by attempt: after a resolution the attempts start again at 1,
// so the newest failure may carry the lowest attempt.
func (st *StorageTester) TestJobFailuresOfTheSameMomentAreListedByKey(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		job := st.saveJobWithToken(t, s, nil)
		failedAt := time.Now().Truncate(time.Millisecond)
		// the engine's keys grow with time; a storage's own ids need not
		firstKey := s.GenerateId()
		exhausting := bpmnruntime.JobFailure{
			Key:                firstKey,
			JobKey:             job.Key,
			ProcessInstanceKey: job.ProcessInstanceKey,
			Attempt:            3,
			FailedAt:           failedAt,
			Message:            "the last of the first series",
			IncidentKey:        new(s.GenerateId()),
		}
		afterResolution := bpmnruntime.JobFailure{
			Key:                firstKey + 1,
			JobKey:             job.Key,
			ProcessInstanceKey: job.ProcessInstanceKey,
			Attempt:            1,
			FailedAt:           failedAt,
			Message:            "the first of the next series",
		}
		batch := s.NewBatch()
		require.NoError(t, batch.SaveJobFailure(t.Context(), exhausting))
		require.NoError(t, batch.SaveJobFailure(t.Context(), afterResolution))
		require.NoError(t, batch.Flush(t.Context()))

		failures, err := s.FindJobFailures(t.Context(), job.Key)
		require.NoError(t, err)
		assert.Equal(t, []bpmnruntime.JobFailure{afterResolution, exhausting}, failures)
	}
}

// TestAJobFailureIsFoundByTheDeliveryItNames shows the lookup the engine makes
// for the late failure of an earlier delivery: only a failure of the job which
// names that delivery counts, not one naming another or none.
func (st *StorageTester) TestAJobFailureIsFoundByTheDeliveryItNames(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		job := st.saveJobWithToken(t, s, nil)
		otherJob := st.saveJobWithToken(t, s, nil)
		failedAt := time.Now().Truncate(time.Millisecond)
		batch := s.NewBatch()
		for _, failure := range []bpmnruntime.JobFailure{
			{JobKey: job.Key, Attempt: 1, DeliveryToken: new(int64(2))},
			{JobKey: job.Key, Attempt: 2},
			{JobKey: otherJob.Key, Attempt: 1, DeliveryToken: new(int64(3))},
		} {
			failure.Key = s.GenerateId()
			failure.ProcessInstanceKey = job.ProcessInstanceKey
			failure.FailedAt = failedAt
			failure.Message = "down"
			require.NoError(t, batch.SaveJobFailure(t.Context(), failure))
		}
		require.NoError(t, batch.Flush(t.Context()))

		for token, expected := range map[int64]bool{2: true, 1: false, 3: false} {
			recorded, err := s.HasJobFailureOfDelivery(t.Context(), job.Key, token)
			require.NoError(t, err)
			assert.Equal(t, expected, recorded, "delivery %d", token)
		}
	}
}

func (st *StorageTester) TestIncidentNamesItsJob(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		job := st.saveJobWithToken(t, s, nil)
		incident := bpmnruntime.Incident{
			Key:                s.GenerateId(),
			ElementInstanceKey: job.ElementInstanceKey,
			ElementId:          job.ElementId,
			ProcessInstanceKey: job.ProcessInstanceKey,
			Message:            "down (job: 3 attempts, retries exhausted)",
			CreatedAt:          time.Now().Truncate(time.Millisecond),
			Token:              job.Token,
			JobKey:             &job.Key,
		}
		require.NoError(t, s.SaveIncident(t.Context(), incident))

		stored, err := s.FindIncidentByKey(t.Context(), incident.Key)
		require.NoError(t, err)
		assert.Equal(t, &job.Key, stored.JobKey)
	}
}

// saveJobWithToken saves an active job of the tester's process instance, with
// its own waiting token, after adjust changed it.
func (st *StorageTester) saveJobWithToken(t *testing.T, s storage.Storage, adjust func(*bpmnruntime.Job)) bpmnruntime.Job {
	t.Helper()
	r := s.GenerateId()
	token := bpmnruntime.ExecutionToken{
		Key:                r,
		ElementInstanceKey: r,
		ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
		State:              bpmnruntime.TokenStateWaiting,
	}
	require.NoError(t, s.SaveToken(t.Context(), token))
	job := getJob(r, st.processInstance.ProcessInstance().Key, token)
	if adjust != nil {
		adjust(&job)
	}
	require.NoError(t, s.SaveJob(t.Context(), job))
	return job
}

func getMessage(r int64, piKey int64, pdKey int64, token bpmnruntime.ExecutionToken) bpmnruntime.MessageSubscription {
	return &bpmnruntime.TokenMessageSubscription{
		Token:              token,
		ProcessInstanceKey: piKey,
		CorrelationKey:     fmt.Sprintf("correlation-%d", r),
		MessageSubscriptionData: bpmnruntime.MessageSubscriptionData{
			ElementId:            fmt.Sprintf("message-%d", r),
			ElementInstanceKey:   &token.ElementInstanceKey,
			Key:                  r + 400,
			ProcessDefinitionKey: pdKey,
			Name:                 fmt.Sprintf("message-%d", r),
			State:                bpmnruntime.ActivityStateActive,
			CreatedAt:            time.Now().Truncate(time.Millisecond),
		},
	}
}

func (st *StorageTester) TestMessageStorageWriter(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()
		token := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		}
		require.NoError(t, s.SaveToken(t.Context(), token))

		job := getJob(r, st.processInstance.ProcessInstance().Key, token)
		err := s.SaveJob(t.Context(), job)
		assert.NoError(t, err)

		message := getMessage(r, st.processInstance.ProcessInstance().Key, st.processDefinition.Key, bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ElementId:          "messageElementId",
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		})

		err = s.SaveMessageSubscription(t.Context(), message)
		assert.NoError(t, err)

		t.Run("Create and delete process definition message subscriptions", func(t *testing.T) {
			defSubKey := s.GenerateId()
			defSub := &bpmnruntime.DefinitionMessageSubscription{
				MessageSubscriptionData: bpmnruntime.MessageSubscriptionData{
					ElementId:            fmt.Sprintf("message-start-%d", defSubKey),
					Key:                  defSubKey,
					ProcessDefinitionKey: st.processDefinition.Key,
					Name:                 fmt.Sprintf("message-start-%d", defSubKey),
					State:                bpmnruntime.ActivityStateActive,
					CreatedAt:            time.Now().Truncate(time.Millisecond),
				},
			}
			err = s.SaveMessageSubscription(t.Context(), defSub)
			assert.NoError(t, err)

			err = s.DeleteProcessDefinitionsMessageSubscriptions(t.Context(), []int64{st.processDefinition.Key})
			assert.NoError(t, err)

			// definition-level subscription should be gone
			_, err = s.FindMessageSubscriptionByKey(t.Context(), defSubKey, bpmnruntime.ActivityStateActive)
			assert.ErrorIs(t, err, storage.ErrNotFound, "definition-level message subscription should have been deleted")

			// token/process-instance level subscriptions for the same process definition
			// must be preserved (only subscriptions without a process_instance_key and
			// execution_token are deleted).
			gotMsg, err := s.FindMessageSubscriptionByKey(t.Context(), message.MessageSubscription().Key, bpmnruntime.ActivityStateActive)
			assert.NoError(t, err, "token-level message subscription should not have been deleted")
			assert.Equal(t, message.MessageSubscription().Key, gotMsg.MessageSubscription().Key)
		})
	}
}

func (st *StorageTester) TestAStoredElementScopeKeepsVariablesOfItsOwn(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		scopeWithNestedVariables := func() bpmnruntime.ElementScope {
			scope := bpmnruntime.NewElementScope(bpmnruntime.ExecutionToken{
				ElementInstanceKey: s.GenerateId(), ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			})
			scope.InputVariables = map[string]any{"order": map[string]any{"lines": []any{map[string]any{"article": "ordered"}}}}
			scope.LocalVariables = map[string]any{"reservation": map[string]any{"state": "reserved"}}
			return scope
		}
		// what a caller may do to a scope it holds: to a map and to a list among
		// its variables, and to its variables themselves
		changeVariablesOf := func(scope bpmnruntime.ElementScope) {
			order := scope.InputVariables["order"].(map[string]any)
			order["lines"].([]any)[0].(map[string]any)["article"] = "changed"
			order["lines"].([]any)[0] = "replaced"
			scope.LocalVariables["reservation"].(map[string]any)["state"] = "changed"
			scope.LocalVariables["added"] = "later"
		}

		saved, expected := scopeWithNestedVariables(), scopeWithNestedVariables()
		expected.ElementInstanceKey = saved.ElementInstanceKey
		require.NoError(t, s.SaveElementScope(t.Context(), saved))
		changeVariablesOf(saved)
		stored, err := s.FindElementScope(t.Context(), saved.ElementInstanceKey)
		require.NoError(t, err)
		assert.Equal(t, expected, stored, "a scope is stored as it was when it was saved")

		changeVariablesOf(stored)
		stored, err = s.FindElementScope(t.Context(), saved.ElementInstanceKey)
		require.NoError(t, err)
		assert.Equal(t, expected, stored, "a scope which was read is the reader's own")

		batched, expected := scopeWithNestedVariables(), scopeWithNestedVariables()
		expected.ElementInstanceKey = batched.ElementInstanceKey
		batch := s.NewBatch()
		require.NoError(t, batch.SaveElementScope(t.Context(), batched))
		changeVariablesOf(batched)
		require.NoError(t, batch.Flush(t.Context()))
		stored, err = s.FindElementScope(t.Context(), batched.ElementInstanceKey)
		require.NoError(t, err)
		assert.Equal(t, expected, stored, "a batch writes a scope as it was when the batch took it")
	}
}

func (st *StorageTester) TestMessageStorageReader(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()

		token := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ElementId:          "47b623dd-54ab-407e-86dc-847b62d22318",
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		}
		require.NoError(t, s.SaveToken(t.Context(), token))

		messageSub := getMessage(r, st.processInstance.ProcessInstance().Key, st.processDefinition.Key, token)
		err := s.SaveMessageSubscription(t.Context(), messageSub)
		assert.NoError(t, err)

		messageSubs, err := s.FindProcessInstanceMessageSubscriptions(t.Context(), st.processInstance.ProcessInstance().Key, bpmnruntime.ActivityStateActive)
		assert.NoError(t, err)
		assert.Truef(t, slices.ContainsFunc(messageSubs, func(sub bpmnruntime.MessageSubscription) bool {
			return bpmnruntime.EqualTo(messageSub, sub)
		}), "expected to find message subscription in message subscriptions array: %+v", messageSubs)

		messageSubs, err = s.FindTokenMessageSubscriptions(t.Context(), token.Key, bpmnruntime.ActivityStateActive)
		assert.NoError(t, err)
		assert.Truef(t, slices.ContainsFunc(messageSubs, func(sub bpmnruntime.MessageSubscription) bool {
			return bpmnruntime.EqualTo(messageSub, sub)
		}), "expected to find message subscription in message subscriptions array: %+v", messageSubs)

		// Backend-parity coverage for the message-start-event hot path:
		// FindMessageSubscriptionByName(name, nil, Active) must locate a definition-level
		// subscription (correlation_key IS NULL) for inbound messages without a correlation key.
		defSubKey := s.GenerateId()
		defSubName := fmt.Sprintf("msg-start-no-correlation-%d", defSubKey)
		defSub := &bpmnruntime.DefinitionMessageSubscription{
			MessageSubscriptionData: bpmnruntime.MessageSubscriptionData{
				ElementId:            fmt.Sprintf("startEvt-%d", defSubKey),
				Key:                  defSubKey,
				ProcessDefinitionKey: st.processDefinition.Key,
				Name:                 defSubName,
				State:                bpmnruntime.ActivityStateActive,
				CreatedAt:            time.Now().Truncate(time.Millisecond),
			},
		}
		assert.NoError(t, s.SaveMessageSubscription(t.Context(), defSub))

		foundDefSub, err := s.FindMessageSubscriptionByName(t.Context(), defSubName, nil, bpmnruntime.ActivityStateActive)
		assert.NoError(t, err, "FindMessageSubscriptionByName(name, nil, Active) must locate a definition-level subscription")
		if assert.NotNil(t, foundDefSub) {
			assert.Equal(t, defSubKey, foundDefSub.MessageSubscription().Key)
			_, isDef := foundDefSub.(*bpmnruntime.DefinitionMessageSubscription)
			assert.True(t, isDef, "expected returned subscription to be a DefinitionMessageSubscription, got %T", foundDefSub)
		}
	}
}

func (st *StorageTester) TestTokenStorageWriter(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()

		token1 := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ElementId:          "test-elem",
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		}

		err := s.SaveToken(t.Context(), token1)
		assert.Nil(t, err)
	}
}

func (st *StorageTester) TestTokenStorageReader(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()
		token1 := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ElementId:          "test-elem",
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateRunning,
		}
		err := s.SaveToken(t.Context(), token1)
		assert.NoError(t, err)

		r = s.GenerateId()
		token2 := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ElementId:          "test-elem",
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateCompleted,
		}
		err = s.SaveToken(t.Context(), token2)
		assert.NoError(t, err)

		r = s.GenerateId()
		token3 := bpmnruntime.ExecutionToken{
			Key:                r,
			ElementInstanceKey: r,
			ElementId:          "test-elem",
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		}
		err = s.SaveToken(t.Context(), token3)
		assert.NoError(t, err)

		tokens, err := s.GetRunningTokens(t.Context())
		assert.NoError(t, err)
		matched := false
		for _, tok := range tokens {
			if tok.ElementInstanceKey == token1.ElementInstanceKey {
				matched = true
				break
			}
		}
		assert.True(t, matched, "expected to find created token among active tokens for partition")

		tokens, err = s.FindRunningTokensAfter(t.Context(), token1.Key-1, 1)
		assert.NoError(t, err)
		assert.Len(t, tokens, 1)
		if len(tokens) == 1 {
			assert.Equal(t, token1.Key, tokens[0].Key)
		}

		recentActivity := time.Now().Truncate(time.Millisecond)
		err = s.SaveFlowElementInstance(t.Context(), bpmnruntime.FlowElementInstance{
			Key:                s.GenerateId(),
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			ElementId:          "recent-token-activity",
			CreatedAt:          recentActivity,
			ExecutionTokenKey:  token1.Key,
		})
		assert.NoError(t, err)

		tokens, err = s.FindRecoverableRunningTokens(t.Context(), token1.Key-1, recentActivity.Add(-time.Second), 1)
		assert.NoError(t, err)
		assert.Empty(t, tokens, "recent token activity must remain inside the reconciliation grace period")

		tokens, err = s.FindRecoverableRunningTokens(t.Context(), token1.Key-1, recentActivity.Add(time.Second), 1)
		assert.NoError(t, err)
		assert.Len(t, tokens, 1)
		if len(tokens) == 1 {
			assert.Equal(t, token1.Key, tokens[0].Key)
		}

		tokens, err = s.GetAllTokensForProcessInstance(t.Context(), st.processInstance.ProcessInstance().Key)
		assert.NoError(t, err)
		matchedTwice := 0
		for _, tok := range tokens {
			if tok.ElementInstanceKey == token1.ElementInstanceKey || tok.ElementInstanceKey == token2.ElementInstanceKey {
				matchedTwice++
			}
		}
		assert.Equal(t, 2, matchedTwice, "expected to find created tokens among tokens for partition")

		tokens, err = s.GetActiveTokensForProcessInstance(t.Context(), st.processInstance.ProcessInstance().Key)
		assert.NoError(t, err)
		matchedTwice = 0
		for _, tok := range tokens {
			if tok.ElementInstanceKey == token1.ElementInstanceKey || tok.ElementInstanceKey == token3.ElementInstanceKey {
				matchedTwice++
			}
		}
		assert.Equal(t, 2, matchedTwice, "expected to find created tokens among tokens for partition")
	}
}

func (st *StorageTester) TestSaveFlowElementInstanceWriter(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		r := s.GenerateId()

		historyItem := bpmnruntime.FlowElementInstance{
			Key:                r,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			ElementId:          "test-elem",
			CreatedAt:          time.Now().Truncate(time.Millisecond),
			ExecutionTokenKey:  r,
			InputVariables:     map[string]any{"test": "test"},
			OutputVariables:    map[string]any{"test": "test"},
		}
		err := s.SaveFlowElementInstance(t.Context(), historyItem)
		assert.Nil(t, err)
	}
}

// TestFlowElementInstanceReaderNotFound verifies that an exact lookup of a missing
// flow element instance follows the storage contract and returns storage.ErrNotFound.
func (st *StorageTester) TestFlowElementInstanceReaderNotFound(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		_, err := s.GetFlowElementInstanceByKey(t.Context(), s.GenerateId())
		assert.ErrorIs(t, err, storage.ErrNotFound)
	}
}

// TestFlowElementInstanceSaveUpdatesOnlyInputVariables verifies that saving an
// existing flow element instance preserves every field except input variables.
func (st *StorageTester) TestFlowElementInstanceSaveUpdatesOnlyInputVariables(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		key := s.GenerateId()
		createdAt := time.Now().Truncate(time.Millisecond)
		completedAt := createdAt.Add(time.Second)
		saved := bpmnruntime.FlowElementInstance{
			Key:                key,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			ElementId:          "test-elem-input-update",
			ElementType:        "INTERMEDIATE_CATCH_EVENT",
			CreatedAt:          createdAt,
			ExecutionTokenKey:  s.GenerateId(),
			InputVariables:     map[string]any{"input": "before"},
			OutputVariables:    map[string]any{"output": "preserved"},
			CompletedAt:        &completedAt,
		}
		require.NoError(t, s.SaveFlowElementInstance(t.Context(), saved))

		require.NoError(t, s.SaveFlowElementInstance(t.Context(), bpmnruntime.FlowElementInstance{
			Key:            key,
			InputVariables: map[string]any{"input": "after"},
		}))

		updated, err := s.GetFlowElementInstanceByKey(t.Context(), key)
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"input": "after"}, updated.InputVariables)
		assert.Equal(t, saved.ProcessInstanceKey, updated.ProcessInstanceKey)
		assert.Equal(t, saved.ElementId, updated.ElementId)
		assert.Equal(t, saved.ElementType, updated.ElementType)
		assert.Equal(t, saved.CreatedAt, updated.CreatedAt)
		assert.Equal(t, saved.ExecutionTokenKey, updated.ExecutionTokenKey)
		assert.Equal(t, saved.OutputVariables, updated.OutputVariables)
		if assert.NotNil(t, updated.CompletedAt) {
			assert.Equal(t, *saved.CompletedAt, *updated.CompletedAt)
		}
	}
}

func (st *StorageTester) TestFlowElementInstanceCompletedAt(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		r := s.GenerateId()

		saved := bpmnruntime.FlowElementInstance{
			Key:                r,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			ElementId:          "test-elem-completed",
			CreatedAt:          time.Now().Truncate(time.Millisecond),
			ExecutionTokenKey:  r,
			InputVariables:     map[string]any{"in": "v"},
			OutputVariables:    map[string]any{},
		}
		err := s.SaveFlowElementInstance(t.Context(), saved)
		assert.Nil(t, err)

		read, err := s.GetFlowElementInstanceByKey(t.Context(), r)
		assert.Nil(t, err)
		assert.Equal(t, saved.ElementId, read.ElementId)
		assert.Nil(t, read.CompletedAt, "CompletedAt should be nil after Save with no completion")

		completed := time.Now().Truncate(time.Millisecond)
		err = s.UpdateOutputFlowElementInstance(t.Context(), bpmnruntime.FlowElementInstance{
			Key:             r,
			OutputVariables: map[string]any{"out": "put"},
			CompletedAt:     &completed,
		})
		assert.Nil(t, err)

		updated, err := s.GetFlowElementInstanceByKey(t.Context(), r)
		assert.Nil(t, err)
		assert.NotNil(t, updated.CompletedAt, "CompletedAt should be set after Update")
		if updated.CompletedAt != nil {
			assert.True(t, updated.CompletedAt.Equal(completed), "CompletedAt mismatch: got %v want %v", *updated.CompletedAt, completed)
		}
		assert.Equal(t, map[string]any{"out": "put"}, updated.OutputVariables, "OutputVariables should be updated")
		assert.Equal(t, saved.InputVariables, updated.InputVariables, "InputVariables should be preserved")
	}
}

func (st *StorageTester) TestFlowElementInstanceSaveWithCompletedAt(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		r := s.GenerateId()

		completedAt := time.Now().Truncate(time.Millisecond)
		historyItem := bpmnruntime.FlowElementInstance{
			Key:                r,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			ElementId:          "test-elem-completed-at-on-save",
			CreatedAt:          time.Now().Truncate(time.Millisecond),
			ExecutionTokenKey:  r,
			InputVariables:     map[string]any{"in": "v"},
			OutputVariables:    map[string]any{"out": "v"},
			CompletedAt:        &completedAt,
		}
		assert.NoError(t, s.SaveFlowElementInstance(t.Context(), historyItem))

		read, err := s.GetFlowElementInstanceByKey(t.Context(), r)
		assert.NoError(t, err)
		assert.NotNil(t, read.CompletedAt, "CompletedAt should be preserved when saved via SaveFlowElementInstance")
		assert.True(t, read.CompletedAt.Equal(completedAt), "CompletedAt mismatch: got %v want %v", *read.CompletedAt, completedAt)
	}
}

func (st *StorageTester) TestFlowElementInstanceUpdateOutputInsertPath(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		r := s.GenerateId()

		completed := time.Now().Truncate(time.Millisecond)
		err := s.UpdateOutputFlowElementInstance(t.Context(), bpmnruntime.FlowElementInstance{
			Key:                r,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			ElementId:          "test-elem-update-insert",
			CreatedAt:          time.Now().Truncate(time.Millisecond),
			ExecutionTokenKey:  r,
			InputVariables:     map[string]any{"in": "v"},
			OutputVariables:    map[string]any{"out": "put"},
			CompletedAt:        &completed,
		})
		assert.Nil(t, err)

		read, err := s.GetFlowElementInstanceByKey(t.Context(), r)
		assert.Nil(t, err)
		assert.Equal(t, "test-elem-update-insert", read.ElementId)
		assert.Equal(t, map[string]any{"in": "v"}, read.InputVariables,
			"InputVariables should be populated even when the row was created via UpdateOutput")
		assert.Equal(t, map[string]any{"out": "put"}, read.OutputVariables,
			"OutputVariables should be populated")
		assert.NotNil(t, read.CompletedAt, "CompletedAt should be set")
	}
}

func (st *StorageTester) TestFlowElementInstanceExecutionTokenKeyPreserved(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		// Use distinct ids for the flow element instance key and the execution
		// token key. The previous test cases all used the same value for both,
		// which hid a bug where GetFlowElementInstanceByKey echoed the element
		// instance key back as the execution-token key.
		feiKey := s.GenerateId()
		tokenKey := s.GenerateId()

		historyItem := bpmnruntime.FlowElementInstance{
			Key:                feiKey,
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			ElementId:          "test-elem-token-key",
			CreatedAt:          time.Now().Truncate(time.Millisecond),
			ExecutionTokenKey:  tokenKey,
			InputVariables:     map[string]any{},
			OutputVariables:    map[string]any{},
		}
		assert.NoError(t, s.SaveFlowElementInstance(t.Context(), historyItem))

		read, err := s.GetFlowElementInstanceByKey(t.Context(), feiKey)
		assert.NoError(t, err)
		assert.Equal(t, feiKey, read.Key, "Key should be preserved")
		assert.Equal(t, tokenKey, read.ExecutionTokenKey,
			"ExecutionTokenKey should be preserved (not echoed from Key)")
		assert.NotEqual(t, feiKey, tokenKey,
			"sanity: distinct ids must be used to detect the bug")
	}
}

func (st *StorageTester) TestIncidentStorageWriter(s storage.Storage, t *testing.T) func(_ *testing.T) {
	return func(t *testing.T) {
		r := s.GenerateId()
		tok := s.GenerateId()

		incident := bpmnruntime.Incident{
			Key:                r,
			ElementInstanceKey: r,
			ElementId:          "test-elem",
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			Type:               bpmnruntime.IncidentTypeMaxProcessInstanceFlowNodeCountExceeded,
			Message:            "test-message",
			Token: bpmnruntime.ExecutionToken{
				Key:                tok,
				ElementInstanceKey: tok,
				ElementId:          "test-elem",
				ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
				State:              bpmnruntime.TokenStateWaiting,
			},
		}

		err := s.SaveIncident(t.Context(), incident)
		assert.Nil(t, err)

	}
}

func (st *StorageTester) TestIncidentStorageReader(s storage.Storage, t *testing.T) func(_ *testing.T) {
	return func(t *testing.T) {

		r := s.GenerateId()
		tok := s.GenerateId()

		token := bpmnruntime.ExecutionToken{
			Key:                tok,
			ElementInstanceKey: tok,
			ElementId:          "test-elem",
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			State:              bpmnruntime.TokenStateWaiting,
		}

		incident := bpmnruntime.Incident{
			Key:                r,
			ElementInstanceKey: r,
			ElementId:          "test-elem",
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			Type:               bpmnruntime.IncidentTypeMaxProcessInstanceFlowNodeCountExceeded,
			Message:            "test-message",
			CreatedAt:          time.Time{}.Local(),
			ResolvedAt:         nil,
			Token:              token,
		}

		err := s.SaveIncident(t.Context(), incident)
		assert.Nil(t, err)

		err = s.SaveToken(t.Context(), token)
		assert.Nil(t, err)

		testIncident, err := s.FindIncidentByKey(t.Context(), r)
		assert.Nil(t, err)
		assert.Equal(t, incident, testIncident)

		testIncidents, err := s.FindIncidentsByProcessInstanceKey(t.Context(), st.processInstance.ProcessInstance().Key)
		assert.Nil(t, err)
		assert.NotEmpty(t, testIncidents)
		for _, testIncident := range testIncidents {
			if testIncident.Token.Key == token.Key {
				assert.Equal(t, incident, testIncident)
			}
		}

		testIncidents, err = s.FindIncidentsByExecutionTokenKey(t.Context(), tok)
		assert.Nil(t, err)
		assert.Equal(t, 1, len(testIncidents))
		assert.Equal(t, incident, testIncidents[0])

		// Verify that FindIncidentByKey returns the current token state
		updatedToken := token
		updatedToken.State = bpmnruntime.TokenStateFailed
		err = s.SaveToken(t.Context(), updatedToken)
		assert.Nil(t, err)

		refreshedIncident, err := s.FindIncidentByKey(t.Context(), r)
		assert.Nil(t, err)
		assert.Equal(t, bpmnruntime.TokenStateFailed, refreshedIncident.Token.State, "FindIncidentByKey should return the current token state, not a stale snapshot")

		// The list readers must expose the same current token state as FindIncidentByKey.
		byProcessInstance, err := s.FindIncidentsByProcessInstanceKey(t.Context(), st.processInstance.ProcessInstance().Key)
		assert.Nil(t, err)
		for _, listed := range byProcessInstance {
			if listed.Key == r {
				assert.Equal(t, bpmnruntime.TokenStateFailed, listed.Token.State, "FindIncidentsByProcessInstanceKey should return the current token state, not a stale snapshot")
			}
		}

		byToken, err := s.FindIncidentsByExecutionTokenKey(t.Context(), tok)
		assert.Nil(t, err)
		assert.Equal(t, 1, len(byToken))
		assert.Equal(t, bpmnruntime.TokenStateFailed, byToken[0].Token.State, "FindIncidentsByExecutionTokenKey should return the current token state, not a stale snapshot")

		// Incidents created for event subprocess start event subscriptions have no
		// execution token yet, so the token is left as a zero value. FindIncidentByKey
		// must still be able to return such incidents instead of failing to load a token.
		noTokenIncidentKey := s.GenerateId()
		noTokenIncident := bpmnruntime.Incident{
			Key:                noTokenIncidentKey,
			ElementInstanceKey: noTokenIncidentKey,
			ElementId:          "event-subprocess-start",
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			Message:            "failed to evaluate correlation key",
			CreatedAt:          time.Time{}.Local(),
			ResolvedAt:         nil,
			Token:              bpmnruntime.ExecutionToken{},
		}

		err = s.SaveIncident(t.Context(), noTokenIncident)
		assert.Nil(t, err)

		testNoTokenIncident, err := s.FindIncidentByKey(t.Context(), noTokenIncidentKey)
		assert.Nil(t, err)
		assert.Equal(t, noTokenIncident, testNoTokenIncident)
		assert.Equal(t, int64(0), testNoTokenIncident.Token.Key)

		// Incidents that reference a token which is no longer persisted must remain readable
		// for history/listing purposes. Callers that need to act on the token are responsible
		// for loading the current token state explicitly.
		danglingIncidentKey := s.GenerateId()
		danglingTokenKey := s.GenerateId()
		danglingIncident := bpmnruntime.Incident{
			Key:                danglingIncidentKey,
			ElementInstanceKey: danglingIncidentKey,
			ElementId:          "dangling-token-incident",
			ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			Message:            "referenced token was removed",
			CreatedAt:          time.Time{}.Local(),
			ResolvedAt:         nil,
			Token: bpmnruntime.ExecutionToken{
				Key:                danglingTokenKey,
				ElementInstanceKey: danglingIncidentKey,
				ElementId:          "dangling-token-incident",
				ProcessInstanceKey: st.processInstance.ProcessInstance().Key,
			},
		}

		err = s.SaveIncident(t.Context(), danglingIncident)
		assert.Nil(t, err)

		testDanglingIncident, err := s.FindIncidentByKey(t.Context(), danglingIncidentKey)
		assert.Nil(t, err)
		assert.Equal(t, danglingIncident, testDanglingIncident)
	}
}

func (st *StorageTester) TestDecisionDefinitionStorageWriter(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		//setup
		r := s.GenerateId()
		def := getDmnResourceDefinition(r)
		err := s.SaveDmnResourceDefinition(t.Context(), def)
		assert.NoError(t, err)

		//run
		definition, err := s.FindDmnResourceDefinitionByKey(t.Context(), def.Key)
		assert.NoError(t, err)
		assert.Equal(t, def.Key, definition.Key)
	}
}

func (st *StorageTester) TestDecisionDefinitionStorageReaderGetSingle(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		//setup
		r := s.GenerateId()
		def := getDmnResourceDefinition(r)
		err := s.SaveDmnResourceDefinition(t.Context(), def)
		assert.NoError(t, err)

		r2 := s.GenerateId()
		def2 := getDmnResourceDefinition(r2)
		err = s.SaveDmnResourceDefinition(t.Context(), def2)
		assert.NoError(t, err)

		//run
		definition, err := s.FindLatestDmnResourceDefinitionById(t.Context(), def.Id)
		assert.NoError(t, err)
		assert.Equal(t, r, definition.Key)

		definition, err = s.FindDmnResourceDefinitionByKey(t.Context(), def.Key)
		assert.NoError(t, err)
		assert.Equal(t, r, definition.Key)
	}
}

func (st *StorageTester) TestDecisionDefinitionStorageReaderGetMultiple(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		//setup
		r := s.GenerateId()
		def := getDmnResourceDefinition(r)
		err := s.SaveDmnResourceDefinition(t.Context(), def)
		assert.NoError(t, err)

		r2 := s.GenerateId()
		def2 := getDmnResourceDefinition(r2)
		err = s.SaveDmnResourceDefinition(t.Context(), def2)
		assert.NoError(t, err)

		//run
		definitions, err := s.FindDmnResourceDefinitionsById(t.Context(), def.Id)
		assert.NoError(t, err)
		assert.Len(t, definitions, 1)
		assert.Equal(t, definitions[0].Key, def.Key)
		assert.Equal(t, definitions[0].Id, def.Id)
	}
}

func (st *StorageTester) TestDecisionStorageWriter(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		//setup
		dmnResourceDefinitionKey := s.GenerateId()
		def := getDmnResourceDefinition(dmnResourceDefinitionKey)
		err := s.SaveDmnResourceDefinition(t.Context(), def)
		assert.NoError(t, err)

		r := s.GenerateId()
		dec := getDecisionDefinition(r, dmnResourceDefinitionKey)
		err = s.SaveDecisionDefinition(t.Context(), dec)
		assert.NoError(t, err)

		r2 := s.GenerateId()
		dec2 := getDecisionDefinition(r2, dmnResourceDefinitionKey)
		err = s.SaveDecisionDefinition(t.Context(), dec2)
		assert.NoError(t, err)

		//run
		decisionDefinition, err := s.GetDecisionDefinitionByIdAndDmnResourceDefinitionKey(t.Context(), dec.Id, dmnResourceDefinitionKey)
		assert.NoError(t, err)
		assert.Equal(t, dmnResourceDefinitionKey, dec.DmnResourceDefinitionKey)
		assert.Equal(t, dec.Id, decisionDefinition.Id)
	}
}

func (st *StorageTester) TestDecisionStorageReaderGetSingle(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		//setup
		decisionDefinitionKey := s.GenerateId()
		def := getDmnResourceDefinition(decisionDefinitionKey)
		err := s.SaveDmnResourceDefinition(t.Context(), def)
		assert.NoError(t, err)

		r := s.GenerateId()
		dec := getDecisionDefinition(r, decisionDefinitionKey)
		err = s.SaveDecisionDefinition(t.Context(), dec)
		assert.NoError(t, err)

		r2 := s.GenerateId()
		dec2 := getDecisionDefinition(r2, decisionDefinitionKey)
		err = s.SaveDecisionDefinition(t.Context(), dec2)
		assert.NoError(t, err)

		//run
		decisionDefinition, err := s.GetLatestDecisionDefinitionById(t.Context(), dec.Id)
		assert.NoError(t, err)
		assert.Equal(t, decisionDefinitionKey, decisionDefinition.DmnResourceDefinitionKey)
		assert.Equal(t, dec.Id, decisionDefinition.Id)
		assert.Equal(t, dec.DmnResourceDefinitionId, decisionDefinition.DmnResourceDefinitionId)

		decisionDefinition, err = s.GetLatestDecisionDefinitionByIdAndDmnResourceDefinitionId(t.Context(), dec.Id, dec.DmnResourceDefinitionId)
		assert.NoError(t, err)
		assert.Equal(t, decisionDefinitionKey, decisionDefinition.DmnResourceDefinitionKey)
		assert.Equal(t, dec.Id, decisionDefinition.Id)
		assert.Equal(t, dec.DmnResourceDefinitionId, decisionDefinition.DmnResourceDefinitionId)

		decisionDefinition, err = s.GetLatestDecisionDefinitionByIdAndVersionTag(t.Context(), dec.Id, dec.VersionTag)
		assert.NoError(t, err)
		assert.Equal(t, decisionDefinitionKey, decisionDefinition.DmnResourceDefinitionKey)
		assert.Equal(t, dec.Id, decisionDefinition.Id)
		assert.Equal(t, dec.VersionTag, decisionDefinition.VersionTag)
	}
}

func (st *StorageTester) TestDecisionStorageReaderGetMultiple(s storage.Storage, _ *testing.T) func(t *testing.T) {
	return func(t *testing.T) {
		//setup
		dmnResourceDefinitionKey := s.GenerateId()
		def := getDmnResourceDefinition(dmnResourceDefinitionKey)
		err := s.SaveDmnResourceDefinition(t.Context(), def)
		assert.NoError(t, err)

		r := s.GenerateId()
		dec := getDecisionDefinition(r, dmnResourceDefinitionKey)
		err = s.SaveDecisionDefinition(t.Context(), dec)
		assert.NoError(t, err)

		r2 := s.GenerateId()
		dec2 := getDecisionDefinition(r2, dmnResourceDefinitionKey)
		err = s.SaveDecisionDefinition(t.Context(), dec2)
		assert.NoError(t, err)

		//run
		decisionDefinitions, err := s.GetDecisionDefinitionsById(t.Context(), dec.Id)
		assert.NoError(t, err)
		assert.Len(t, decisionDefinitions, 1)
		assert.Equal(t, dmnResourceDefinitionKey, decisionDefinitions[0].DmnResourceDefinitionKey)
		assert.Equal(t, dec.Id, decisionDefinitions[0].Id)
	}
}

// containsProcessInstanceKey reports whether the given slice of process instances contains an instance with the supplied key.
func containsProcessInstanceKey(instances []bpmnruntime.ProcessInstance, key int64) bool {
	for _, inst := range instances {
		if inst.ProcessInstance().Key == key {
			return true
		}
	}
	return false
}
