package storage

import (
	"context"
	"time"

	bpmnruntime "github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	dmnruntime "github.com/pbinitiative/zenbpm/pkg/dmn/runtime"
)

// Storage interface for reading and writing process data into a (persistent) state.
// Interface is used by bpmn & dmn engines to interact with state.
//
// Methods that are expected to return exactly one match MUST return ErrNotFound when the result does not exist
type Storage interface {
	ProcessDefinitionStorageReader
	ProcessDefinitionStorageWriter
	ProcessDefinitionDeleter
	ProcessInstanceStorageReader
	ProcessInstanceStorageWriter
	TimerStorageReader
	TimerStorageWriter
	TimerAdvancer
	JobStorageReader
	JobStorageWriter
	MessageStorageReader
	MessageStorageWriter
	TokenStorageReader
	TokenStorageWriter
	DecisionStorage
	FlowElementInstanceReader
	FlowElementInstanceWriter
	FlowNodeCounterReader
	FlowNodeCounterWriter
	IncidentStorageReader
	IncidentStorageWriter
	ErrorSubscriptionStorageReader
	ErrorSubscriptionStorageWriter
	ElementScopeStorageReader
	ElementScopeStorageWriter

	GenerateId() int64
	NewBatch() Batch
}

type DecisionStorage interface {
	DmnResourceDefinitionStorageReader
	DmnResourceDefinitionStorageWriter
	DecisionDefinitionStorageReader
	DecisionDefinitionStorageWriter
	DecisionInstanceStorageReader
	DecisionInstanceStorageWriter

	GenerateId() int64
	NewBatch() Batch
}

// Batch holds an array of operations that need to be run when Flush is called.
type Batch interface {
	ProcessDefinitionStorageWriter
	ProcessInstanceStorageWriter
	TimerStorageWriter
	JobStorageWriter
	MessageStorageWriter
	TokenStorageWriter
	FlowElementInstanceWriter
	FlowNodeCounterWriter
	IncidentStorageWriter
	ErrorSubscriptionStorageWriter
	ElementScopeStorageWriter
	DmnResourceDefinitionStorageWriter
	DecisionDefinitionStorageWriter

	// Close will flush the batch into the storage and prepares the batch for new statements
	Flush(ctx context.Context) error

	// AddPreFlushAction registers a function f that will be called after a before flush. If error is returned flush is not performed
	AddPreFlushAction(ctx context.Context, f func() error)

	// AddPostFlushAction registers a function f that will be called after a successful flush has been performed
	AddPostFlushAction(ctx context.Context, f func())
}

type DecisionDefinitionStorageReader interface {
	GetLatestDecisionDefinitionById(ctx context.Context, decisionId string) (dmnruntime.DecisionDefinition, error)

	GetDecisionDefinitionsById(ctx context.Context, decisionId string) ([]dmnruntime.DecisionDefinition, error)

	GetLatestDecisionDefinitionByIdAndVersionTag(ctx context.Context, decisionId string, versionTag string) (dmnruntime.DecisionDefinition, error)

	GetLatestDecisionDefinitionByIdAndDmnResourceDefinitionId(ctx context.Context, decisionId string, dmnResourceDefinitionId string) (dmnruntime.DecisionDefinition, error)

	GetDecisionDefinitionByIdAndDmnResourceDefinitionKey(ctx context.Context, decisionId string, decisionDefinitionKey int64) (dmnruntime.DecisionDefinition, error)
}

type DecisionDefinitionStorageWriter interface {
	SaveDecisionDefinition(ctx context.Context, decision dmnruntime.DecisionDefinition) error
}

type DmnResourceDefinitionStorageReader interface {
	FindLatestDmnResourceDefinitionById(ctx context.Context, dmnResourceDefinitionId string) (dmnruntime.DmnResourceDefinition, error)

	FindDmnResourceDefinitionByKey(ctx context.Context, decisionDefinitionKey int64) (dmnruntime.DmnResourceDefinition, error)

	// FindDmnResourceDefinitionsById return zero or many registered DmnResourceDefinitions with given ID
	// result array is ordered by version number desc
	FindDmnResourceDefinitionsById(ctx context.Context, dmnResourceDefinitionId string) ([]dmnruntime.DmnResourceDefinition, error)
}

type DmnResourceDefinitionStorageWriter interface {
	// SaveDmnResourceDefinition persists a DmnResourceDefinition
	// and potentially overwrites prior data stored with the given DecisionKey
	SaveDmnResourceDefinition(ctx context.Context, definition dmnruntime.DmnResourceDefinition) error
}

type DecisionInstanceStorageWriter interface {
	SaveDecisionInstance(ctx context.Context, result dmnruntime.DecisionInstance) error
}

type DecisionInstanceStorageReader interface {
	FindDecisionInstanceByKey(ctx context.Context, key int64) (dmnruntime.DecisionInstance, error)
}

type ProcessDefinitionStorageReader interface {
	FindLatestProcessDefinitionById(ctx context.Context, ProcessDefinitionId string) (bpmnruntime.ProcessDefinition, error)

	FindProcessDefinitionByKey(ctx context.Context, ProcessDefinitionKey int64) (bpmnruntime.ProcessDefinition, error)

	// FindProcessDefinitionsById return zero or many registered processes with given ID
	// result array is ordered by version number, from 1 (first) and largest version (last)
	FindProcessDefinitionsById(ctx context.Context, processId string) ([]bpmnruntime.ProcessDefinition, error)

	// FindAllProcessDefinitions returns every registered process definition (all versions).
	FindAllProcessDefinitions(ctx context.Context) ([]bpmnruntime.ProcessDefinition, error)
}

type ProcessDefinitionStorageWriter interface {
	// SaveProcessDefinition persists a ProcessDefinition
	// and potentially overwrites prior data stored with the given ProcessKey.
	// The key of a definition the storage deleted is refused with
	// ErrProcessDefinitionDeleted by the write itself, so that a deletion
	// between a check of the key and the write does not let the definition
	// back; ForgetProcessDefinitionDeletion before the save stores it again.
	SaveProcessDefinition(ctx context.Context, definition bpmnruntime.ProcessDefinition) error
	// ForgetProcessDefinitionDeletion forgets that the storage deleted the
	// process definition with the key, so that a definition is stored under
	// the key again: one put back after its deletion failed, or one a restore
	// imports.
	ForgetProcessDefinitionDeletion(ctx context.Context, processDefinitionKey int64) error
	// UpdateProcessDefinitionArchivedAt marks the process definition archived
	// at archivedAt, or takes the mark back with nil.
	UpdateProcessDefinitionArchivedAt(ctx context.Context, processDefinitionKey int64, archivedAt *time.Time) error
}

// ProcessDefinitionDeleter deletes a process definition none of whose process
// instances is left.
type ProcessDefinitionDeleter interface {
	// DeleteProcessDefinition deletes the process definition with its
	// definition-level timers and message subscriptions, and records that its
	// key is deleted. It deletes nothing and reports false while an instance of
	// the definition, in whatever state, is left.
	DeleteProcessDefinition(ctx context.Context, processDefinitionKey int64) (bool, error)
	// IsProcessDefinitionDeleted tells whether the process definition with the
	// key was deleted, and the deletion not forgotten since
	// (ForgetProcessDefinitionDeletion).
	IsProcessDefinitionDeleted(ctx context.Context, processDefinitionKey int64) (bool, error)
}

type ProcessInstanceStorageReader interface {
	FindProcessInstanceByKey(ctx context.Context, processInstanceKey int64) (bpmnruntime.ProcessInstance, error)
	FindProcessInstancesByParentExecutionTokenKey(ctx context.Context, parentExecutionTokenKey int64) ([]bpmnruntime.ProcessInstance, error)
	// HasActiveSubProcessInstance returns true for child subprocesses that are ready or active.
	HasActiveSubProcessInstance(ctx context.Context, processInstanceKey int64) (bool, error)
	// FindActiveProcessInstancesByDefinitionKeyAndStartElementId returns all process instances of the given
	// process definition that are still alive (Active or Ready state) and were created from the supplied starting element.
	FindActiveProcessInstancesByDefinitionKeyAndStartElementId(ctx context.Context, processDefinitionKey int64, startElementId string) ([]bpmnruntime.ProcessInstance, error)
	// FindCancellableRootProcessInstanceKeys returns, ordered by key, up to
	// limit keys greater than afterKey of the root process instances (not
	// started by a call activity, a sub process or a multi instance activity)
	// of the given process definition which a cancellation ends: the active
	// ones, the failed ones and the ready ones, which started but have not run
	// yet.
	FindCancellableRootProcessInstanceKeys(ctx context.Context, processDefinitionKey int64, afterKey int64, limit int) ([]int64, error)
	RefreshProcessInstance(ctx context.Context, processInstance bpmnruntime.ProcessInstance) (err error)
}

// CompleteProcessInstanceSnapshot marks storage whose FindProcessInstanceByKey
// returns every current field that RefreshProcessInstance would apply. The
// engine may skip a second read when it already holds the instance lock.
type CompleteProcessInstanceSnapshot interface {
	CompleteProcessInstanceSnapshot()
}

type ProcessInstanceStorageWriter interface {
	// SaveProcessInstance persists the instance
	// and potentially overwrites prior data stored with given process instance key
	SaveProcessInstance(ctx context.Context, processInstance bpmnruntime.ProcessInstance) error
}

type TimerStorageReader interface {
	GetTimer(ctx context.Context, timerKey int64) (bpmnruntime.Timer, error)

	// FindTimersTo returns a list of timers that have dueDate before end and are in CREATED state
	FindTimersTo(ctx context.Context, end time.Time) ([]bpmnruntime.Timer, error)

	FindProcessInstanceTimers(ctx context.Context, processInstanceKey int64, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error)

	FindProcessDefinitionTimers(ctx context.Context, processDefinitionKey int64, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error)

	FindProcessInstanceTimersByElement(ctx context.Context, processInstanceKey int64, elementId string, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error)

	FindProcessDefinitionTimersByElement(ctx context.Context, processDefinitionKey int64, elementId string, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error)

	FindTokenActiveTimerSubscriptions(ctx context.Context, tokenKey int64) ([]bpmnruntime.Timer, error)
}

type TimerStorageWriter interface {
	// SaveTimer persists the Timer. Of a timer stored with the given key
	// already only the state changes, so that a copy read before AdvanceTimers
	// does not bring the old due date back.
	SaveTimer(ctx context.Context, timer bpmnruntime.Timer) error

	// DeleteProcessDefinitionsTimers deletes all timers associated with the given process definition keys
	DeleteProcessDefinitionsTimers(ctx context.Context, processDefinitionKeys []int64) error
}

// TimerAdvancer moves the due dates of waiting timers, for tests of processes.
type TimerAdvancer interface {
	// AdvanceTimers moves the due date of every timer in CREATED state earlier
	// by the given duration, in one write, and returns how many it moved.
	//
	// The timers of the same element, instance and definition which have been
	// TRIGGERED move along and are not counted: a cycle is counted from its
	// first due date, so the wait between its occurrences would grow otherwise.
	//
	// With a process instance key it moves only the timers of that instance and
	// of every instance below it: a sub process, an event sub process, a multi
	// instance body and a called process are instances of their own. The timers
	// of process definitions stay then.
	AdvanceTimers(ctx context.Context, by time.Duration, processInstanceKey *int64) (int64, error)
}

type JobStorageReader interface {
	// FindPendingProcessInstanceJobs returns the jobs of the process instance which are Active,
	// Completing or Failed, and none in another state. A Failed job waits for the resolution of its
	// incident, which finds the job here to hand it out again; one left out would leave the incident
	// resolved and the job failed for good.
	FindPendingProcessInstanceJobs(ctx context.Context, processInstanceKey int64) ([]bpmnruntime.Job, error)

	GetJobsInStateByTokenKey(ctx context.Context, tokenKey int64, states []bpmnruntime.ActivityState) ([]bpmnruntime.Job, error)

	FindJobByJobKey(ctx context.Context, jobKey int64) (bpmnruntime.Job, error)

	// FindActiveJobsByType returns the active jobs of the type which are deliverable now,
	// leaving out those waiting out a retry backoff.
	FindActiveJobsByType(ctx context.Context, jobType string) ([]bpmnruntime.Job, error)

	// FindJobFailures returns the failures without an error code reported for the job, newest first.
	FindJobFailures(ctx context.Context, jobKey int64) ([]bpmnruntime.JobFailure, error)

	// HasJobFailureOfDelivery reports whether the job recorded a failure naming the delivery token.
	HasJobFailureOfDelivery(ctx context.Context, jobKey int64, deliveryToken int64) (bool, error)
}

type JobStorageWriter interface {
	// SaveJob persists the Job
	// and potentially overwrites prior data stored with given JobKey
	SaveJob(ctx context.Context, job bpmnruntime.Job) error

	// SaveJobFailure records one failure without an error code of a job.
	SaveJobFailure(ctx context.Context, failure bpmnruntime.JobFailure) error
}

type MessageStorageReader interface {
	FindMessageSubscriptionByKey(ctx context.Context, key int64, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error)

	FindMessageSubscriptionByName(ctx context.Context, name string, correlationKey *string, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error)

	FindDefinitionMessageSubscription(ctx context.Context, processDefinitionKey int64, elementId string, name string, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error)

	// FindProcessInstanceMessageSubscriptions return message subscriptions for process instance that are in Active or Ready state
	FindProcessInstanceMessageSubscriptions(ctx context.Context, processInstanceKey int64, state bpmnruntime.ActivityState) ([]bpmnruntime.MessageSubscription, error)

	FindTokenMessageSubscriptions(ctx context.Context, tokenKey int64, state bpmnruntime.ActivityState) ([]bpmnruntime.MessageSubscription, error)
}

// CommittedMessageSubscriptionReader is implemented by a storage whose reads
// may be answered from a state which is behind its writes, as those of a
// replicated storage are which reads the database of the node it runs on.
//
// A write of such a storage can report an error and be made all the same, and
// not yet be there when the error is reported: the node lost its leadership
// while the write was on its way, and the next leader may still commit it. The
// ordinary readers would answer ErrNotFound then, and a caller which undoes
// what it wrote before would undo it next to the write which lands after all.
type CommittedMessageSubscriptionReader interface {
	// FindCommittedMessageSubscriptionByKey is FindMessageSubscriptionByKey
	// answered after every write the storage took before the call: one which
	// is still on its way is waited for, whether it is committed or not in
	// the end. ErrNotFound therefore says that no such write saved the
	// subscription, nor will. Where the storage cannot vouch for that, as on
	// a node which does not lead, it returns another error.
	FindCommittedMessageSubscriptionByKey(ctx context.Context, key int64, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error)
}

type MessageStorageWriter interface {
	// SaveMessageSubscription persists the MessageSubscription
	// returns an error if there is already an active conflicting message present.
	SaveMessageSubscription(ctx context.Context, subscription bpmnruntime.MessageSubscription) error

	DeleteProcessDefinitionsMessageSubscriptions(ctx context.Context, processDefinitionKeys []int64) error
}

type TokenStorageReader interface {
	GetRunningTokens(ctx context.Context) ([]bpmnruntime.ExecutionToken, error)
	FindRunningTokensAfter(ctx context.Context, afterTokenKey int64, limit int64) ([]bpmnruntime.ExecutionToken, error)
	FindRecoverableRunningTokens(ctx context.Context, afterTokenKey int64, runningBefore time.Time, limit int64) ([]bpmnruntime.ExecutionToken, error)
	GetActiveTokensForProcessInstance(ctx context.Context, processInstanceKey int64) ([]bpmnruntime.ExecutionToken, error)
	GetCompletedTokensForProcessInstance(ctx context.Context, processInstanceKey int64) ([]bpmnruntime.ExecutionToken, error)
	GetAllTokensForProcessInstance(ctx context.Context, processInstanceKey int64) ([]bpmnruntime.ExecutionToken, error)
	GetTokenByKey(ctx context.Context, key int64) (bpmnruntime.ExecutionToken, error)
}

type TokenStorageWriter interface {
	SaveToken(ctx context.Context, token bpmnruntime.ExecutionToken) error
}

type FlowElementInstanceReader interface {
	GetFlowElementInstanceCountByProcessInstanceKey(ctx context.Context, processInstanceKey int64) (int64, error)
	GetFlowElementInstancesByProcessInstanceKey(ctx context.Context, processInstanceKey int64, orderByTimeCreated bool) ([]bpmnruntime.FlowElementInstance, error)
	GetFlowElementInstanceByKey(ctx context.Context, key int64) (bpmnruntime.FlowElementInstance, error)
}

type FlowElementInstanceWriter interface {
	SaveFlowElementInstance(ctx context.Context, flowElementInstance bpmnruntime.FlowElementInstance) error
	UpdateOutputFlowElementInstance(ctx context.Context, flowElementInstance bpmnruntime.FlowElementInstance) error
	CompleteFlowElementInstance(ctx context.Context, key int64, completedAt time.Time) error
}

// FlowNodeCounterReader reads the runtime execution-control counter used by the engine
// to prevent infinite sequence-flow loops within a single process instance.
type FlowNodeCounterReader interface {
	// GetFlowNodeCount returns the total number of flow node executions performed within the
	// process instance. Returns 0 (and no error) when the process instance does not exist yet.
	GetFlowNodeCount(ctx context.Context, processInstanceKey int64) (int64, error)
}

// FlowNodeCounterWriter mutates the runtime execution-control counter used by the engine
// to prevent infinite sequence-flow loops within a single process instance.
type FlowNodeCounterWriter interface {
	// IncrementFlowNodeCount increments the total flow node execution counter of the process instance.
	IncrementFlowNodeCount(ctx context.Context, processInstanceKey int64) error
	// ResetProcessInstanceFlowNodeCount resets the total flow node execution counter of the process
	// instance to zero, granting a fresh execution budget after operator intervention.
	ResetProcessInstanceFlowNodeCount(ctx context.Context, processInstanceKey int64) error
}

type IncidentStorageReader interface {
	FindIncidentByKey(ctx context.Context, key int64) (bpmnruntime.Incident, error)
	FindIncidentsByProcessInstanceKey(ctx context.Context, processInstanceKey int64) ([]bpmnruntime.Incident, error)
	FindIncidentsByExecutionTokenKey(ctx context.Context, executionTokenKey int64) ([]bpmnruntime.Incident, error)
}

type IncidentStorageWriter interface {
	SaveIncident(ctx context.Context, incident bpmnruntime.Incident) error
}

// ElementScopeStorageReader reads the scopes of element instances, which the
// engine keeps for elements with execution listeners (see bpmnruntime.ElementScope).
type ElementScopeStorageReader interface {
	// FindElementScope returns the scope of the element instance, and
	// ErrNotFound for an element instance which has none.
	FindElementScope(ctx context.Context, elementInstanceKey int64) (bpmnruntime.ElementScope, error)
}

// ElementScopeStorageWriter writes the scopes of element instances.
type ElementScopeStorageWriter interface {
	// SaveElementScope stores the scope of an element instance, in place of
	// the one stored for it before.
	SaveElementScope(ctx context.Context, scope bpmnruntime.ElementScope) error
	// DeleteElementScope removes the scope of the element instance; it
	// succeeds where there is none.
	DeleteElementScope(ctx context.Context, elementInstanceKey int64) error
}

type ErrorSubscriptionStorageReader interface {
	FindTokenErrorSubscriptions(ctx context.Context, tokenKey int64, state bpmnruntime.ErrorState) ([]bpmnruntime.ErrorSubscription, error)
	FindProcessInstanceErrorSubscriptions(ctx context.Context, processInstanceKey int64, state bpmnruntime.ErrorState) ([]bpmnruntime.ErrorSubscription, error)
}

type ErrorSubscriptionStorageWriter interface {
	SaveErrorSubscription(ctx context.Context, subscription bpmnruntime.ErrorSubscription) error
}
