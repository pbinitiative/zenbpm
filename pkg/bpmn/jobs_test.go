package bpmn

import (
	"context"
	"errors"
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

const (
	varCounter                  = "counter"
	varEngineValidationAttempts = "engineValidationAttempts"
	varHasReachedMaxAttempts    = "hasReachedMaxAttempts"
)

func TestAJobCarriesTheMappedInputsAndItsElementsHistoryTheVariablesBeforeThem(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	process, err := engine.LoadFromFile(t.Context(), "./test-cases/incident-job-input-refresh.bpmn")
	require.NoError(t, err)

	instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, map[string]any{"sourceValue": "original"})
	require.NoError(t, err)

	jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	assert.Equal(t, map[string]any{"sourceValue": "original", "workerValue": "original"}, jobs[0].InputVariables)
	history, err := store.GetFlowElementInstanceByKey(t.Context(), jobs[0].ElementInstanceKey)
	require.NoError(t, err)
	assert.Equal(t, map[string]any{"sourceValue": "original"}, history.InputVariables,
		"the history row shows what the element was entered with, not what its input mappings made of it")
	assert.Nil(t, history.CompletedAt)
}

func TestJobCompleteReturnsErrorSubscriptionTechnicalFailureRepresentedByIncident(t *testing.T) {
	injectedErr := errors.New("injected error subscription save failure")
	store := &failingContinuationStorage{Storage: inmemory.NewStorage(), err: injectedErr}
	engine := NewEngine(EngineWithStorage(store))
	require.NoError(t, engine.Start(t.Context()))
	t.Cleanup(engine.Stop)

	process, err := engine.LoadFromFile(t.Context(), "./test-cases/technical-failure-error-subscription.bpmn")
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, nil)
	require.NoError(t, err)
	jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, "first-task", jobs[0].ElementId)

	store.failSaveErrorSubscription.Store(true)
	err = engine.JobCompleteByKey(t.Context(), jobs[0].Key, nil)
	require.ErrorIs(t, err, injectedErr)
	assert.ErrorContains(t, err, "failed to continue process instance")

	incidents, err := store.FindIncidentsByProcessInstanceKey(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, incidents, 1)
	assert.Contains(t, incidents[0].Message, injectedErr.Error())
}

func TestJobCompleteReturnsParentRefreshTechnicalFailureRepresentedByIncident(t *testing.T) {
	injectedErr := errors.New("injected parent refresh failure")
	store := &failingContinuationStorage{Storage: inmemory.NewStorage(), err: injectedErr}
	engine := NewEngine(EngineWithStorage(store))
	require.NoError(t, engine.Start(t.Context()))
	t.Cleanup(engine.Stop)

	_, err := engine.LoadFromFile(t.Context(), "./test-cases/simple_task.bpmn")
	require.NoError(t, err)
	process, err := engine.LoadFromFile(t.Context(), "./test-cases/call-activity/call-activity-simple.bpmn")
	require.NoError(t, err)
	parent, err := engine.CreateInstanceByKey(t.Context(), process.Key, nil)
	require.NoError(t, err)

	var childKey int64
	require.Eventually(t, func() bool {
		key, found := store.firstCallActivityChildKey()
		childKey = key
		return found
	}, time.Second, 10*time.Millisecond)
	var job runtime.Job
	require.Eventually(t, func() bool {
		jobs, findErr := store.FindPendingProcessInstanceJobs(t.Context(), childKey)
		if findErr != nil || len(jobs) != 1 {
			return false
		}
		job = jobs[0]
		return true
	}, time.Second, 10*time.Millisecond)

	store.failRefreshProcessInstanceKey.Store(parent.ProcessInstance().Key)
	err = engine.JobCompleteByKey(t.Context(), job.Key, nil)
	require.ErrorIs(t, err, injectedErr)
	assert.ErrorContains(t, err, "failed to continue process instance")

	incidents, err := store.FindIncidentsByProcessInstanceKey(t.Context(), childKey)
	require.NoError(t, err)
	require.Len(t, incidents, 1)
	assert.Contains(t, incidents[0].Message, injectedErr.Error())
}

func TestJobCompleteTreatsPersistedFlowNodeCountIncidentAsDomainOutcome(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(
		EngineWithStorage(store),
		EngineWithMaxProcessInstanceFlowNodeCount(2),
	)
	require.NoError(t, engine.Start(t.Context()))
	t.Cleanup(engine.Stop)

	process, err := engine.LoadFromFile(t.Context(), "./test-cases/service-task-input-output.bpmn")
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, nil)
	require.NoError(t, err)

	jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	require.Equal(t, "service-task-1", jobs[0].ElementId)

	require.NoError(t, engine.JobCompleteByKey(t.Context(), jobs[0].Key, jobs[0].InputVariables))

	incidents, err := store.FindIncidentsByProcessInstanceKey(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, incidents, 1)
	assert.Equal(t, runtime.IncidentTypeMaxProcessInstanceFlowNodeCountExceeded, incidents[0].Type)
}

func TestJobCompleteReturnsPostCommitTechnicalContinuationFailure(t *testing.T) {
	injectedErr := errors.New("injected continuation save failure")
	store := &failingContinuationStorage{
		Storage: inmemory.NewStorage(),
		err:     injectedErr,
	}
	engine := NewEngine(EngineWithStorage(store))
	require.NoError(t, engine.Start(t.Context()))
	t.Cleanup(engine.Stop)

	process, err := engine.LoadFromFile(t.Context(), "./test-cases/service-task-input-output.bpmn")
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, nil)
	require.NoError(t, err)
	jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)

	store.failSave = true
	err = engine.JobCompleteByKey(t.Context(), jobs[0].Key, jobs[0].InputVariables)
	require.ErrorIs(t, err, injectedErr)
	assert.ErrorContains(t, err, "failed to continue process instance")

	persistedJob, err := store.FindJobByJobKey(t.Context(), jobs[0].Key)
	require.NoError(t, err)
	assert.Equal(t, runtime.ActivityStateCompleted, persistedJob.State,
		"the job transaction was committed before continuation failed")
	incidents, err := store.FindIncidentsByProcessInstanceKey(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	assert.Empty(t, incidents, "the initial continuation save failure cannot be represented as an incident")
}

func TestJobCompleteReturnsIncidentPersistenceFailure(t *testing.T) {
	injectedErr := errors.New("injected incident flush failure")
	store := &failingContinuationStorage{
		Storage: inmemory.NewStorage(),
		err:     injectedErr,
	}
	engine := NewEngine(
		EngineWithStorage(store),
		EngineWithMaxProcessInstanceFlowNodeCount(2),
	)
	require.NoError(t, engine.Start(t.Context()))
	t.Cleanup(engine.Stop)

	process, err := engine.LoadFromFile(t.Context(), "./test-cases/service-task-input-output.bpmn")
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, nil)
	require.NoError(t, err)
	jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)

	store.failIncidentFlush = true
	err = engine.JobCompleteByKey(t.Context(), jobs[0].Key, jobs[0].InputVariables)
	require.ErrorIs(t, err, injectedErr)
	assert.ErrorContains(t, err, "failed to continue process instance")

	persistedJob, err := store.FindJobByJobKey(t.Context(), jobs[0].Key)
	require.NoError(t, err)
	assert.Equal(t, runtime.ActivityStateCompleted, persistedJob.State)
	incidents, err := store.FindIncidentsByProcessInstanceKey(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	assert.Empty(t, incidents, "a failed incident batch must not be reported as a durable domain outcome")
}

func TestJobCompleteReturnsTechnicalFlowElementFailureRepresentedByIncident(t *testing.T) {
	injectedErr := errors.New("injected flow element save failure")
	store := &failingContinuationStorage{Storage: inmemory.NewStorage(), err: injectedErr}
	engine := NewEngine(EngineWithStorage(store))
	require.NoError(t, engine.Start(t.Context()))
	t.Cleanup(engine.Stop)

	process, err := engine.LoadFromFile(t.Context(), "./test-cases/service-task-input-output.bpmn")
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, nil)
	require.NoError(t, err)
	jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)

	store.failSaveFlowElement = true
	store.saveFlowElementsBeforeFailure = 1
	err = engine.JobCompleteByKey(t.Context(), jobs[0].Key, jobs[0].InputVariables)
	require.ErrorIs(t, err, injectedErr)
	assert.ErrorContains(t, err, "failed to continue process instance")

	incidents, err := store.FindIncidentsByProcessInstanceKey(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, incidents, 1)
	assert.Contains(t, incidents[0].Message, injectedErr.Error())
}

func TestJobCompleteReturnsFlowNodeCounterTechnicalFailure(t *testing.T) {
	tests := []struct {
		name       string
		setFailure func(*failingContinuationStorage)
	}{
		{
			name: "increment",
			setFailure: func(store *failingContinuationStorage) {
				store.failFlowNodeCountIncrement = true
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			injectedErr := errors.New("injected flow node counter failure")
			store := &failingContinuationStorage{
				Storage: inmemory.NewStorage(),
				err:     injectedErr,
			}
			engine := NewEngine(
				EngineWithStorage(store),
				EngineWithMaxProcessInstanceFlowNodeCount(100),
			)
			require.NoError(t, engine.Start(t.Context()))
			t.Cleanup(engine.Stop)

			process, err := engine.LoadFromFile(t.Context(), "./test-cases/service-task-input-output.bpmn")
			require.NoError(t, err)
			instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, nil)
			require.NoError(t, err)
			jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
			require.NoError(t, err)
			require.Len(t, jobs, 1)

			tt.setFailure(store)
			err = engine.JobCompleteByKey(t.Context(), jobs[0].Key, jobs[0].InputVariables)
			require.ErrorIs(t, err, injectedErr)
			assert.ErrorContains(t, err, "failed to continue process instance")

			persistedJob, err := store.FindJobByJobKey(t.Context(), jobs[0].Key)
			require.NoError(t, err)
			assert.Equal(t, runtime.ActivityStateCompleted, persistedJob.State,
				"the job transaction was committed before continuation failed")
			incidents, err := store.FindIncidentsByProcessInstanceKey(t.Context(), instance.ProcessInstance().Key)
			require.NoError(t, err)
			assert.Len(t, incidents, 1, "the technical continuation failure should remain durably recorded")
		})
	}
}

func increaseCounterHandler(job ActivatedJob) {
	counter := job.Variable(varCounter)
	counter = counter.(int64) + 1
	job.SetOutputVariable(varCounter, counter)
	job.Complete()
}

func jobFailHandler(job ActivatedJob) {
	job.Fail("just because I can")
}

func jobCompleteHandler(job ActivatedJob) {
	job.Complete()
}

func TestAJobCanFailAndMovesProcessToFailedState(t *testing.T) {
	// setup
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/simple_task.bpmn")
	assert.NoError(t, err)
	h := bpmnEngine.NewTaskHandler().Id("id").Handler(jobFailHandler)
	defer bpmnEngine.RemoveHandler(h)

	instance, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.Error(t, err)

	incidents, err := bpmnEngine.persistence.FindIncidentsByProcessInstanceKey(t.Context(), instance.ProcessInstance().Key)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(incidents))

	tokens, err := bpmnEngine.persistence.GetAllTokensForProcessInstance(t.Context(), instance.ProcessInstance().Key)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(tokens))

	jobs, err := bpmnEngine.persistence.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(jobs))

	assert.Equal(t, runtime.TokenStateFailed, tokens[0].State)
	assert.Equal(t, runtime.ActivityStateFailed, instance.ProcessInstance().State)
}

// TestSimpleCountLoop asserts correct Task-Output-Mapping in the BPMN file
func TestSimpleCountLoop(t *testing.T) {
	// setup
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/simple-count-loop.bpmn")
	assert.NoError(t, err)
	h := bpmnEngine.NewTaskHandler().Id("id-increaseCounter").Handler(increaseCounterHandler)
	defer bpmnEngine.RemoveHandler(h)

	vars := map[string]interface{}{}
	vars[varCounter] = int64(0)
	instance, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, vars)
	assert.NoError(t, err)

	assert.Equal(t, int64(4), instance.ProcessInstance().GetVariable(varCounter))
	assert.Equal(t, runtime.ActivityStateCompleted, instance.ProcessInstance().State)
}

func TestSimpleCountLoopWithMessage(t *testing.T) {
	cleanUpMessageSubscriptions()
	// setup
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/simple-count-loop-with-message.bpmn")
	assert.NoError(t, err)

	vars := map[string]interface{}{}
	vars[varEngineValidationAttempts] = int64(0)
	nothingH := bpmnEngine.NewTaskHandler().Id("do-nothing").Handler(jobCompleteHandler)
	defer bpmnEngine.RemoveHandler(nothingH)
	validate := bpmnEngine.NewTaskHandler().Id("validate").Handler(func(job ActivatedJob) {
		attemptsVariable := job.Variable(varEngineValidationAttempts)
		attempts := attemptsVariable.(int64)
		foobar := attempts >= 1
		attempts++
		job.SetOutputVariable(varEngineValidationAttempts, attempts)
		job.SetOutputVariable(varHasReachedMaxAttempts, foobar)
		job.Complete()
	})
	defer bpmnEngine.RemoveHandler(validate)

	instance, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, vars) // should stop at the intermediate message catch event
	assert.NoError(t, err)

	for _, message := range engineStorage.MessageSubscriptions {
		if message.MessageSubscription().Name == "msg" {
			_, err := bpmnEngine.PublishMessage(t.Context(), message, nil)
			assert.NoError(t, err)
		}
	}

	for _, message := range engineStorage.MessageSubscriptions {
		if message.MessageSubscription().Name == "msg" && message.MessageSubscription().State == runtime.ActivityStateActive {
			_, err := bpmnEngine.PublishMessage(t.Context(), message, nil)
			assert.NoError(t, err)
		}
	}

	instance, err = bpmnEngine.persistence.FindProcessInstanceByKey(t.Context(), instance.ProcessInstance().Key)
	assert.NoError(t, err)

	assert.True(t, instance.ProcessInstance().GetVariable(varHasReachedMaxAttempts).(bool))
	assert.Equal(t, int64(2), instance.ProcessInstance().GetVariable(varEngineValidationAttempts))
	assert.Equal(t, runtime.ActivityStateCompleted, instance.ProcessInstance().State)

	// internal State expected
	messages := make([]runtime.MessageSubscription, int64(0))
	for _, mes := range engineStorage.MessageSubscriptions {
		if mes, ok := mes.(*runtime.TokenMessageSubscription); ok && mes.ProcessInstanceKey == instance.ProcessInstance().Key {
			messages = append(messages, mes)
		}

	}
	assert.Len(t, messages, 2)
	assert.Equal(t, runtime.ActivityStateCompleted, messages[0].MessageSubscription().State)
	assert.Equal(t, runtime.ActivityStateCompleted, messages[1].MessageSubscription().State)
}

func TestActivatedJobData(t *testing.T) {
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/simple_task.bpmn")
	assert.NoError(t, err)

	h := bpmnEngine.NewTaskHandler().Id("id").Handler(func(aj ActivatedJob) {
		assert.NotEmpty(t, aj.ElementId())
		assert.NotNil(t, aj.CreatedAt())
		assert.NotEqual(t, int64(0), aj.Key())
		assert.NotEmpty(t, aj.BpmnProcessId())
		assert.NotEqual(t, int64(0), aj.ProcessDefinitionKey())
		assert.NotEqual(t, int32(0), aj.ProcessDefinitionVersion())
		assert.NotEqual(t, int64(0), aj.ProcessInstanceKey())
	})
	defer bpmnEngine.RemoveHandler(h)

	instance, _ := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)

	assert.Equal(t, runtime.ActivityStateActive, instance.ProcessInstance().State)
}

func TestTaskInputOutputMappingHappyPath(t *testing.T) {
	// setup
	cp := CallPath{}

	// give
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/service-task-input-output.bpmn")
	assert.NoError(t, err)
	st1 := bpmnEngine.NewTaskHandler().Id("service-task-1").Handler(cp.TaskHandler)
	defer bpmnEngine.RemoveHandler(st1)
	ut1 := bpmnEngine.NewTaskHandler().Id("user-task-2").Handler(cp.TaskHandler)
	defer bpmnEngine.RemoveHandler(ut1)

	// when
	pi, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.Nil(t, err)

	// then
	jobs := make([]runtime.Job, 0)
	for _, job := range engineStorage.Jobs {
		if job.ProcessInstanceKey == pi.ProcessInstance().Key {
			jobs = append(jobs, job)
		}
	}
	for _, job := range jobs {
		assert.Equal(t, runtime.ActivityStateCompleted, job.State)
	}
	assert.Equal(t, "service-task-1,user-task-2", cp.CallPath)
	// id from input should not exist in instance scope
	assert.Nil(t, pi.ProcessInstance().GetVariable("id"))
	// output should exist in instance scope
	assert.Equal(t, "beijing", pi.ProcessInstance().GetVariable("dstcity"))
	assert.Equal(t, pi.ProcessInstance().GetVariable("order"), map[string]interface{}{
		"name": "order1",
		"id":   "1234",
	})
	assert.Equal(t, int64(1234), pi.ProcessInstance().GetVariable("orderId"))
	assert.Equal(t, runtime.ActivityStateCompleted, pi.ProcessInstance().State)

	//input is not supposed to propagated into process instance
	assert.Nil(t, pi.ProcessInstance().GetVariable("orderName"))
}

func TestJobOutputMappingSeesParentVariablesUpdatedAfterJobCreation(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	process, err := engine.LoadFromFile(t.Context(), "./test-cases/simple_task.bpmn")
	require.NoError(t, err)

	instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, nil)
	require.NoError(t, err)
	jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)

	instance.ProcessInstance().VariableHolder.SetLocalVariable("variable_name", "introduced-after-job-creation")
	require.NoError(t, engine.JobCompleteByKey(t.Context(), jobs[0].Key, nil))

	assert.Equal(t, "introduced-after-job-creation", instance.ProcessInstance().VariableHolder.GetLocalVariable("variable_name"))
}

func TestActivatedJobLocalVariablesDoNotMutateStoredInputVariables(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	process, err := engine.LoadFromFile(t.Context(), "./test-cases/simple_task.bpmn")
	require.NoError(t, err)

	_, err = engine.CreateInstanceByKey(t.Context(), process.Key, map[string]interface{}{"input": "original"})
	require.NoError(t, err)

	activatedJobs, err := engine.ActivateJobs(t.Context(), "TestType")
	require.NoError(t, err)
	require.Len(t, activatedJobs, 1)
	activatedJobs[0].GetLocalVariables()["input"] = "worker-change"

	storedJob, err := store.FindJobByJobKey(t.Context(), activatedJobs[0].Key())
	require.NoError(t, err)
	assert.Equal(t, "original", storedJob.InputVariables["input"])
}

func TestInstanceFailsOnInvalidInputMapping(t *testing.T) {
	// setup
	cp := CallPath{}

	// give
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/service-task-invalid-input.bpmn")
	assert.NoError(t, err)
	h := bpmnEngine.NewTaskHandler().Id("invalid-input").Handler(cp.TaskHandler)
	defer bpmnEngine.RemoveHandler(h)

	// when
	pi, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.ErrorContains(t, err, "failed to evaluate input variables")

	// then
	jobs := make([]runtime.Job, 0)
	for _, job := range engineStorage.Jobs {
		if job.ProcessInstanceKey == pi.ProcessInstance().Key {
			jobs = append(jobs, job)
		}
	}
	assert.Equal(t, "", cp.CallPath)
	assert.Len(t, jobs, 0)
	assert.Equal(t, runtime.ActivityStateFailed, pi.ProcessInstance().GetState())
}

func TestJobFailsOnInvalidOutputMapping(t *testing.T) {
	// setup
	cp := CallPath{}

	// give
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/service-task-invalid-output.bpmn")
	assert.NoError(t, err)
	h := bpmnEngine.NewTaskHandler().Id("invalid-output").Handler(cp.TaskHandler)
	defer bpmnEngine.RemoveHandler(h)

	// when
	pi, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.Error(t, err)

	// then
	assert.Equal(t, "invalid-output", cp.CallPath)
	assert.Nil(t, pi.ProcessInstance().GetVariable("order"))

	jobs := make([]runtime.Job, 0)
	for _, job := range engineStorage.Jobs {
		if job.ProcessInstanceKey == pi.ProcessInstance().Key {
			jobs = append(jobs, job)
		}
	}
	tokens, err := engineStorage.GetAllTokensForProcessInstance(t.Context(), pi.ProcessInstance().Key)
	assert.NoError(t, err)
	assert.Equal(t, 0, len(jobs))
	assert.Equal(t, 1, len(tokens))
	assert.Equal(t, runtime.TokenStateFailed.String(), tokens[0].State.String())
	assert.Equal(t, runtime.ActivityStateFailed.String(), pi.ProcessInstance().GetState().String())

	incidents, err := engineStorage.FindIncidentsByExecutionTokenKey(t.Context(), tokens[0].Key)
	assert.NoError(t, err)
	assert.Equal(t, 1, len(incidents))
}

func TestJobCompletionFailingOnItsOutputMappingNamesTheCause(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	require.NoError(t, engine.Start(t.Context()))
	t.Cleanup(engine.Stop)
	process, err := engine.LoadFromFile(t.Context(), "./test-cases/service-task-invalid-output.bpmn")
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, nil)
	require.NoError(t, err)
	job := requireSinglePendingJob(t, store, instance.ProcessInstance().Key)

	err = engine.JobCompleteByKey(t.Context(), job.Key, nil)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to map output variables for job")
	assert.Contains(t, err.Error(), `failed to evaluate expression iban: "DE456"`, "the error carries its cause")
}

// TestCustomUserTaskJobTypePreservesBPMNElementType asserts that a User Task configured with zenbpm:taskDefinition persists both the configured worker-routing Type and the BPMN ElementType ("USER_TASK") on the created Job.
func TestCustomUserTaskJobTypePreservesBPMNElementType(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	process, err := engine.LoadFromBytes(t.Context(), []byte(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zenbpm="http://zenbpm.pbinitiative.org/1.0" targetNamespace="http://bpmn.io/schema/bpmn">
  <bpmn:process id="custom-user-task-job-type" isExecutable="true">
    <bpmn:startEvent id="start">
      <bpmn:outgoing>to-approval</bpmn:outgoing>
    </bpmn:startEvent>
    <bpmn:sequenceFlow id="to-approval" sourceRef="start" targetRef="approve" />
    <bpmn:userTask id="approve">
      <bpmn:extensionElements>
        <zenbpm:taskDefinition type="approval" />
      </bpmn:extensionElements>
      <bpmn:incoming>to-approval</bpmn:incoming>
    </bpmn:userTask>
  </bpmn:process>
</bpmn:definitions>`), engine.generateKey())
	require.NoError(t, err)

	instance, err := engine.CreateInstanceByKey(t.Context(), process.Key, nil)
	require.NoError(t, err)
	jobs, err := store.FindPendingProcessInstanceJobs(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	assert.Equal(t, "approval", jobs[0].Type)
	assert.Equal(t, "USER_TASK", jobs[0].ElementType)
}

func TestTaskTypeHandler(t *testing.T) {
	// setup
	store := inmemory.NewStorage()
	bpmnEngine := NewEngine(EngineWithStorage(store))
	cp := CallPath{}

	// give
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/simple-task-with-type.bpmn")
	assert.NoError(t, err)
	h := bpmnEngine.NewTaskHandler().Type("foobar").Handler(cp.TaskHandler)
	defer bpmnEngine.RemoveHandler(h)

	// when
	pi, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.Nil(t, err)

	// then
	assert.Equal(t, "id", cp.CallPath)
	assert.Equal(t, runtime.ActivityStateCompleted, pi.ProcessInstance().GetState())
}

func TestTaskTypeHandlerIDHandlerHasPrecedence(t *testing.T) {
	// setup
	store := inmemory.NewStorage()
	bpmnEngine := NewEngine(EngineWithStorage(store))
	calledHandler := "none"
	idHandler := func(job ActivatedJob) {
		calledHandler = "ID"
		job.Complete()
	}
	typeHandler := func(job ActivatedJob) {
		calledHandler = "TYPE"
		job.Complete()
	}
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/simple-task-with-type.bpmn")
	assert.NoError(t, err)

	// given reverse order of definition, means 'type:foobar' before 'id'
	foobarH := bpmnEngine.NewTaskHandler().Type("foobar").Handler(typeHandler)
	defer bpmnEngine.RemoveHandler(foobarH)
	idH := bpmnEngine.NewTaskHandler().Id("id").Handler(idHandler)
	defer bpmnEngine.RemoveHandler(idH)

	// when
	pi, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.Nil(t, err)

	// then
	assert.Equal(t, "ID", calledHandler)
	assert.Equal(t, runtime.ActivityStateCompleted, pi.ProcessInstance().GetState())
}

func TestJustOneHandlerCalled(t *testing.T) {
	// setup
	store := inmemory.NewStorage()
	bpmnEngine := NewEngine(EngineWithStorage(store))
	cp := CallPath{}
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/simple-task-with-type.bpmn")
	assert.NoError(t, err)

	// given multiple matching handlers executed
	id1H := bpmnEngine.NewTaskHandler().Id("id").Handler(cp.TaskHandler)
	defer bpmnEngine.RemoveHandler(id1H)
	id2H := bpmnEngine.NewTaskHandler().Id("id").Handler(cp.TaskHandler)
	defer bpmnEngine.RemoveHandler(id2H)
	foobarH := bpmnEngine.NewTaskHandler().Type("foobar").Handler(cp.TaskHandler)
	defer bpmnEngine.RemoveHandler(foobarH)

	// when
	pi, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.Nil(t, err)

	// then
	assert.Equal(t, "id", cp.CallPath, "just one execution")
	assert.Equal(t, runtime.ActivityStateCompleted, pi.ProcessInstance().GetState())
}

func TestAssigneeAndCandidateGroupsAreAssignedToHandler(t *testing.T) {
	// setup
	store := inmemory.NewStorage()
	bpmnEngine := NewEngine(EngineWithStorage(store))
	cp := CallPath{}
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/user-tasks-with-assignments.bpmn")
	assert.NoError(t, err)

	// given multiple matching handlers executed
	johnH := bpmnEngine.NewTaskHandler().Assignee("john.doe").Handler(cp.TaskHandler)
	defer bpmnEngine.RemoveHandler(johnH)
	markH := bpmnEngine.NewTaskHandler().CandidateGroups("marketing", "support").Handler(cp.TaskHandler)
	defer bpmnEngine.RemoveHandler(markH)

	// when
	pi, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.Nil(t, err)

	// then
	assert.Equal(t, "assignee-task,group-task", cp.CallPath)
	assert.Equal(t, runtime.ActivityStateCompleted, pi.ProcessInstance().GetState())
}

func TestTaskWithoutOutputMappingDoesNotMapOutputVariablesToProcessInstance(t *testing.T) {
	// setup
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/simple_task-no_output_mapping.bpmn")
	assert.NoError(t, err)
	h := bpmnEngine.NewTaskHandler().Id("id").Handler(func(job ActivatedJob) {
		job.SetOutputVariable("aVariable", true)
		job.Complete()
	})
	defer bpmnEngine.RemoveHandler(h)

	instance, _ := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.Equal(t, runtime.ActivityStateCompleted, instance.ProcessInstance().State)

	assert.Nil(t, instance.ProcessInstance().GetVariable("aVariable"))
}

func TestTaskNoOutputVariablesMappingOnFailure(t *testing.T) {
	// setup
	store := inmemory.NewStorage()
	bpmnEngine := NewEngine(EngineWithStorage(store))
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/simple_task-no_output_mapping.bpmn")
	assert.NoError(t, err)
	h := bpmnEngine.NewTaskHandler().Id("id").Handler(func(job ActivatedJob) {
		job.SetOutputVariable("aVariable", true)
		job.Fail("because I can")
	})
	defer bpmnEngine.RemoveHandler(h)

	instance, _ := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.Equal(t, runtime.ActivityStateFailed, instance.ProcessInstance().State)
	assert.Nil(t, instance.ProcessInstance().GetVariable("aVariable"))
}

func TestTaskJustDeclaredOutputVariablesMapToProcessInstance(t *testing.T) {
	// setup
	store := inmemory.NewStorage()
	bpmnEngine := NewEngine(EngineWithStorage(store))
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/simple_task-with_output_mapping.bpmn")
	assert.NoError(t, err)
	h := bpmnEngine.NewTaskHandler().Id("id").Handler(func(job ActivatedJob) {
		job.SetOutputVariable("valueFromHandler", true)
		job.SetOutputVariable("otherVariable", "value")
		job.Complete()
	})
	defer bpmnEngine.RemoveHandler(h)

	instance, _ := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.Equal(t, runtime.ActivityStateCompleted, instance.ProcessInstance().State)

	assert.True(t, instance.ProcessInstance().GetVariable("valueFromHandler").(bool))
	assert.Nil(t, instance.ProcessInstance().GetVariable("otherVariable"))
}

func TestMissingTaskHandlersBreakExecutionAndCanBeContinuedLater(t *testing.T) {
	t.Skip("runtime handler changes are unsupported; restarting Waiting tokens cannot trigger newly registered handlers")
}

func TestJobCompleteIsHandledCorrectly(t *testing.T) {
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/service-task-input-output.bpmn")
	assert.NoError(t, err)

	pi, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.NoError(t, err)

	foundServiceJob := runtime.Job{}
	for _, job := range engineStorage.Jobs {
		if job.ProcessInstanceKey == pi.ProcessInstance().Key && job.ElementId == "service-task-1" {
			foundServiceJob = job
			break
		}
	}
	assert.NotZero(t, foundServiceJob, "expected to find service-task-1 job created for process instance")

	err = bpmnEngine.JobCompleteByKey(t.Context(), foundServiceJob.Key, foundServiceJob.InputVariables)
	assert.NoError(t, err)

	serviceToken := runtime.ExecutionToken{}
	for _, tok := range engineStorage.ExecutionTokens {
		if tok.Key == foundServiceJob.Token.Key {
			serviceToken = tok
		}
	}
	assert.NotZero(t, serviceToken, "expected to find token from service-task-1 job")
	assert.NotEqual(t, foundServiceJob.ElementId, serviceToken.ElementId)

	foundUserJob := runtime.Job{}
	for _, job := range engineStorage.Jobs {
		if job.ProcessInstanceKey == pi.ProcessInstance().Key && job.ElementId == "user-task-2" {
			foundUserJob = job
			break
		}
	}
	assert.NotZero(t, foundUserJob, "expected to find user-task-2 job created for process instance")

	err = bpmnEngine.JobCompleteByKey(t.Context(), foundUserJob.Key, foundUserJob.InputVariables)
	assert.NoError(t, err)

	userToken := runtime.ExecutionToken{}
	for _, tok := range engineStorage.ExecutionTokens {
		if tok.Key == foundUserJob.Token.Key {
			userToken = tok
		}
	}
	assert.NotZero(t, userToken, "expected to find token from user-task-2 job")
	assert.NotEqual(t, foundUserJob.ElementId, userToken.ElementId)

	pi, err = engineStorage.FindProcessInstanceByKey(t.Context(), pi.ProcessInstance().Key)
	assert.NoError(t, err)

	// id from input should not exist in instance scope
	assert.Nil(t, pi.ProcessInstance().GetVariable("id"))
	// explicitly output-mapped variables should exist in instance scope
	assert.Equal(t, "beijing", pi.ProcessInstance().GetVariable("dstcity"))
	assert.Equal(t, pi.ProcessInstance().GetVariable("order"), map[string]interface{}{
		"name": "order1",
		"id":   "1234",
	})
	assert.Equal(t, int64(1234), pi.ProcessInstance().GetVariable("orderId"))
	assert.Nil(t, pi.ProcessInstance().GetVariable("orderName"))
	assert.Equal(t, runtime.ActivityStateCompleted, pi.ProcessInstance().State)
}

func TestJobFailIsHandledCorrectly(t *testing.T) {
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/service-task-input-output.bpmn")
	assert.NoError(t, err)

	pi, err := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)
	assert.NoError(t, err)

	foundServiceJob := runtime.Job{}
	for _, job := range engineStorage.Jobs {
		if job.ProcessInstanceKey == pi.ProcessInstance().Key && job.ElementId == "service-task-1" {
			foundServiceJob = job
			break
		}
	}
	assert.NotZero(t, foundServiceJob, "expected to find service-task-1 job created for process instance")

	err = bpmnEngine.JobFailByKey(t.Context(), foundServiceJob.Key, "testing fail job", nil, nil, nil, nil, nil)
	assert.NoError(t, err)

	for _, job := range engineStorage.Jobs {
		if job.ProcessInstanceKey == pi.ProcessInstance().Key && job.ElementId == "service-task-1" {
			foundServiceJob = job
			break
		}
	}

	assert.Equal(t, foundServiceJob.State, runtime.ActivityStateFailed)

	var incidents []runtime.Incident
	incidents, err = engineStorage.FindIncidentsByProcessInstanceKey(t.Context(), pi.ProcessInstance().Key)
	assert.NoError(t, err)
	assert.Len(t, incidents, 1)
	assert.Contains(t, incidents[0].Message, "testing fail job")

}

func TestFailJobWithIncidentPreservesNilVariablesWhenNoneProvided(t *testing.T) {
	store := inmemory.NewStorage()
	bpmnEngine := NewEngine(EngineWithStorage(store))
	batch, err := bpmnEngine.NewEngineBatchClean()
	require.NoError(t, err)

	job := runtime.Job{
		Key:                1,
		ElementId:          "task",
		ElementInstanceKey: 2,
		ProcessInstanceKey: 3,
		State:              runtime.ActivityStateActive,
		Token: runtime.ExecutionToken{
			Key:                4,
			ElementId:          "task",
			ElementInstanceKey: 2,
			ProcessInstanceKey: 3,
		},
	}

	err = bpmnEngine.failJobWithIncident(t.Context(), &batch, job, "testing fail job", nil, nil)
	require.NoError(t, err)

	savedJob, err := store.FindJobByJobKey(t.Context(), job.Key)
	require.NoError(t, err)
	assert.Equal(t, runtime.ActivityStateFailed, savedJob.State)
	assert.Nil(t, savedJob.InputVariables)
	assert.Nil(t, savedJob.OutputVariables)
}

func TestBusinessRuleTaskExternalActivated(t *testing.T) {
	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/business_rule/simple-business-rule-task-external.bpmn")
	assert.NoError(t, err)

	h := bpmnEngine.NewTaskHandler().Type("test-business-rule-task-job").Handler(func(aj ActivatedJob) {
		assert.NotEmpty(t, aj.ElementId())
		assert.NotNil(t, aj.CreatedAt())
		assert.NotEqual(t, int64(0), aj.Key())
		assert.NotEmpty(t, aj.BpmnProcessId())
		assert.NotEqual(t, int64(0), aj.ProcessDefinitionKey())
		assert.NotEqual(t, int32(0), aj.ProcessDefinitionVersion())
		assert.NotEqual(t, int64(0), aj.ProcessInstanceKey())
	})
	defer bpmnEngine.RemoveHandler(h)

	instance, _ := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)

	assert.Equal(t, runtime.ActivityStateActive, instance.ProcessInstance().State)
}

func TestBusinessRuleTaskExternalComplete(t *testing.T) {
	cp := CallPath{}

	process, err := bpmnEngine.LoadFromFile(t.Context(), "./test-cases/business_rule/simple-business-rule-task-external.bpmn")
	assert.NoError(t, err)

	st1 := bpmnEngine.NewTaskHandler().Id("BusinessRuleTask1").Handler(cp.TaskHandler)
	defer bpmnEngine.RemoveHandler(st1)

	instance, _ := bpmnEngine.CreateInstanceByKey(t.Context(), process.Key, nil)

	assert.Equal(t, "BusinessRuleTask1", cp.CallPath)
	assert.Equal(t, runtime.ActivityStateCompleted, instance.ProcessInstance().State)
}

type failingContinuationStorage struct {
	*inmemory.Storage
	failSave                      bool
	failIncidentFlush             bool
	failFlowNodeCountIncrement    bool
	failSaveFlowElement           bool
	failSaveErrorSubscription     atomic.Bool
	failRefreshProcessInstanceKey atomic.Int64
	saveFlowElementsBeforeFailure int
	err                           error
	mu                            sync.Mutex
	callActivityChildKeys         []int64
}

func (s *failingContinuationStorage) SaveProcessInstance(ctx context.Context, instance runtime.ProcessInstance) error {
	if _, ok := instance.(*runtime.CallActivityInstance); ok {
		s.mu.Lock()
		s.callActivityChildKeys = append(s.callActivityChildKeys, instance.ProcessInstance().Key)
		s.mu.Unlock()
	}
	if s.failSave {
		return s.err
	}
	return s.Storage.SaveProcessInstance(ctx, instance)
}

// firstCallActivityChildKey returns the key of the first call-activity child instance saved to the
// storage. It exists so tests can discover the child key without touching live engine-owned
// process instance objects, which would race with engine goroutines mutating them.
func (s *failingContinuationStorage) firstCallActivityChildKey() (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.callActivityChildKeys) == 0 {
		return 0, false
	}
	return s.callActivityChildKeys[0], true
}

func (s *failingContinuationStorage) RefreshProcessInstance(ctx context.Context, instance runtime.ProcessInstance) error {
	if instance.ProcessInstance().Key == s.failRefreshProcessInstanceKey.Load() {
		return s.err
	}
	return s.Storage.RefreshProcessInstance(ctx, instance)
}

func (s *failingContinuationStorage) NewBatch() storage.Batch {
	return &failingContinuationBatch{Batch: s.Storage.NewBatch(), store: s}
}

type failingContinuationBatch struct {
	storage.Batch
	store            *failingContinuationStorage
	containsIncident bool
}

func (b *failingContinuationBatch) SaveIncident(ctx context.Context, incident runtime.Incident) error {
	b.containsIncident = true
	return b.Batch.SaveIncident(ctx, incident)
}

func (b *failingContinuationBatch) IncrementFlowNodeCount(ctx context.Context, processInstanceKey int64) error {
	if b.store.failFlowNodeCountIncrement {
		return b.store.err
	}
	return b.Batch.IncrementFlowNodeCount(ctx, processInstanceKey)
}

func (b *failingContinuationBatch) SaveErrorSubscription(ctx context.Context, subscription runtime.ErrorSubscription) error {
	if b.store.failSaveErrorSubscription.Load() {
		return b.store.err
	}
	return b.Batch.SaveErrorSubscription(ctx, subscription)
}

func (b *failingContinuationBatch) SaveFlowElementInstance(ctx context.Context, instance runtime.FlowElementInstance) error {
	if b.store.failSaveFlowElement {
		if b.store.saveFlowElementsBeforeFailure > 0 {
			b.store.saveFlowElementsBeforeFailure--
			return b.Batch.SaveFlowElementInstance(ctx, instance)
		}
		return b.store.err
	}
	return b.Batch.SaveFlowElementInstance(ctx, instance)
}

func (b *failingContinuationBatch) Flush(ctx context.Context) error {
	if b.containsIncident && b.store.failIncidentFlush {
		return b.store.err
	}
	return b.Batch.Flush(ctx)
}
