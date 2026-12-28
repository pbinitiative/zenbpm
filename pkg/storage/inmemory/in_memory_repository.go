package inmemory

import (
	"cmp"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"slices"
	"sort"
	"sync"
	"time"

	bpmnruntime "github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	dmnruntime "github.com/pbinitiative/zenbpm/pkg/dmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/ptr"
	"github.com/pbinitiative/zenbpm/pkg/storage"
)

// Storage keeps process information in memory,
// please use NewStorage to create a new object of this type.
type Storage struct {
	mu                     sync.RWMutex
	DmnResourceDefinitions map[int64]dmnruntime.DmnResourceDefinition
	DecisionDefinitions    map[int64]dmnruntime.DecisionDefinition
	DecisionInstances      map[int64]dmnruntime.DecisionInstance
	ProcessDefinitions     map[int64]bpmnruntime.ProcessDefinition
	ProcessInstances       map[int64]bpmnruntime.ProcessInstance
	MessageSubscriptions   map[int64]bpmnruntime.MessageSubscription
	Timers                 map[int64]bpmnruntime.Timer
	Jobs                   map[int64]bpmnruntime.Job
	ExecutionTokens        map[int64]bpmnruntime.ExecutionToken
	FlowElementInstance    map[int64]bpmnruntime.FlowElementInstance
	// FlowNodeCounts tracks the total number of flow node executions within a process
	// instance, keyed by process instance key. Used by the engine to prevent infinite
	// sequence-flow loops.
	FlowNodeCounts     map[int64]int64
	Incidents          map[int64]bpmnruntime.Incident
	ErrorSubscriptions map[int64]bpmnruntime.ErrorSubscription
	JobFailures        map[int64]bpmnruntime.JobFailure
	// ElementScopes is keyed by element instance key.
	ElementScopes map[int64]bpmnruntime.ElementScope
	// ProcessDefinitionDeletions holds the keys of the deleted process
	// definitions (see storage.ProcessDefinitionDeleter).
	ProcessDefinitionDeletions map[int64]struct{}
}

func (mem *Storage) GenerateId() int64 {
	return rand.Int63()
}

// ProcessInstancesSnapshot returns a copy of all stored process instances taken under a read lock.
// Callers (notably tests) must use this instead of ranging over the ProcessInstances map directly,
// since the engine writes to that map from its worker goroutines and a concurrent map
// iteration/write triggers a fatal runtime error.
func (mem *Storage) ProcessInstancesSnapshot() []bpmnruntime.ProcessInstance {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	out := make([]bpmnruntime.ProcessInstance, 0, len(mem.ProcessInstances))
	for _, pi := range mem.ProcessInstances {
		out = append(out, pi)
	}
	return out
}

func NewStorage() *Storage {
	return &Storage{
		DmnResourceDefinitions: make(map[int64]dmnruntime.DmnResourceDefinition),
		DecisionDefinitions:    make(map[int64]dmnruntime.DecisionDefinition),
		DecisionInstances:      make(map[int64]dmnruntime.DecisionInstance),
		ProcessDefinitions:     make(map[int64]bpmnruntime.ProcessDefinition),
		ProcessInstances:       make(map[int64]bpmnruntime.ProcessInstance),
		MessageSubscriptions:   make(map[int64]bpmnruntime.MessageSubscription),
		Timers:                 make(map[int64]bpmnruntime.Timer),
		Jobs:                   make(map[int64]bpmnruntime.Job),
		ExecutionTokens:        make(map[int64]bpmnruntime.ExecutionToken),
		FlowElementInstance:    make(map[int64]bpmnruntime.FlowElementInstance),
		FlowNodeCounts:         make(map[int64]int64),
		Incidents:              make(map[int64]bpmnruntime.Incident),
		ErrorSubscriptions:     make(map[int64]bpmnruntime.ErrorSubscription),
		JobFailures:            make(map[int64]bpmnruntime.JobFailure),
		ElementScopes:          make(map[int64]bpmnruntime.ElementScope),

		ProcessDefinitionDeletions: make(map[int64]struct{}),
	}
}

func (mem *Storage) Copy() *Storage {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	c := NewStorage()
	maps.Copy(c.DmnResourceDefinitions, mem.DmnResourceDefinitions)
	maps.Copy(c.DecisionDefinitions, mem.DecisionDefinitions)
	maps.Copy(c.DecisionInstances, mem.DecisionInstances)
	maps.Copy(c.ProcessInstances, mem.ProcessInstances)
	maps.Copy(c.ProcessDefinitions, mem.ProcessDefinitions)
	maps.Copy(c.MessageSubscriptions, mem.MessageSubscriptions)
	maps.Copy(c.Timers, mem.Timers)
	maps.Copy(c.Jobs, mem.Jobs)
	maps.Copy(c.ExecutionTokens, mem.ExecutionTokens)
	maps.Copy(c.FlowElementInstance, mem.FlowElementInstance)
	maps.Copy(c.FlowNodeCounts, mem.FlowNodeCounts)
	maps.Copy(c.Incidents, mem.Incidents)
	maps.Copy(c.JobFailures, mem.JobFailures)
	maps.Copy(c.ElementScopes, mem.ElementScopes)
	maps.Copy(c.ErrorSubscriptions, mem.ErrorSubscriptions)
	maps.Copy(c.ProcessDefinitionDeletions, mem.ProcessDefinitionDeletions)
	return c
}

var _ storage.Storage = &Storage{}

func (mem *Storage) NewBatch() storage.Batch {
	return &StorageBatch{
		db:                      mem,
		stmtToRun:               make([]func() error, 0, 10),
		postFlushActions:        make([]func(), 0, 5),
		flowNodeCountOperations: make([]func() error, 0, 5),
	}
}

var _ storage.DecisionDefinitionStorageReader = &Storage{}

func (mem *Storage) GetLatestDecisionDefinitionById(_ context.Context, decisionId string) (dmnruntime.DecisionDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]dmnruntime.DecisionDefinition, 0)
	for _, dec := range mem.DecisionDefinitions {
		if dec.Id == decisionId {
			res = append(res, dec)
		}
	}
	// newest version first, like the SQL "ORDER BY version DESC" lookups
	slices.SortFunc(res, func(a, b dmnruntime.DecisionDefinition) int {
		return int(b.Version - a.Version)
	})

	if len(res) > 0 {
		return res[0], nil
	}
	return dmnruntime.DecisionDefinition{}, storage.ErrNotFound
}

func (mem *Storage) GetDecisionDefinitionsById(_ context.Context, decisionId string) ([]dmnruntime.DecisionDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]dmnruntime.DecisionDefinition, 0)
	for _, dec := range mem.DecisionDefinitions {
		if dec.Id == decisionId {
			res = append(res, dec)
		}
	}
	return res, nil
}

func (mem *Storage) GetLatestDecisionDefinitionByIdAndVersionTag(_ context.Context, decisionId string, versionTag string) (dmnruntime.DecisionDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]dmnruntime.DecisionDefinition, 0)
	for _, dec := range mem.DecisionDefinitions {
		if dec.Id == decisionId && dec.VersionTag == versionTag {
			res = append(res, dec)
		}
	}
	// newest version first, like the SQL "ORDER BY version DESC" lookups
	slices.SortFunc(res, func(a, b dmnruntime.DecisionDefinition) int {
		return int(b.Version - a.Version)
	})

	if len(res) > 0 {
		return res[0], nil
	}
	return dmnruntime.DecisionDefinition{}, storage.ErrNotFound
}

func (mem *Storage) GetLatestDecisionDefinitionByIdAndDmnResourceDefinitionId(_ context.Context, decisionId string, dmnResourceDefinitionId string) (dmnruntime.DecisionDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]dmnruntime.DecisionDefinition, 0)
	for _, dec := range mem.DecisionDefinitions {
		if dec.Id == decisionId && dec.DmnResourceDefinitionId == dmnResourceDefinitionId {
			res = append(res, dec)
		}
	}
	// newest version first, like the SQL "ORDER BY version DESC" lookups
	slices.SortFunc(res, func(a, b dmnruntime.DecisionDefinition) int {
		return int(b.Version - a.Version)
	})

	if len(res) > 0 {
		return res[0], nil
	}
	return dmnruntime.DecisionDefinition{}, storage.ErrNotFound
}

func (mem *Storage) GetDecisionDefinitionByIdAndDmnResourceDefinitionKey(_ context.Context, decisionId string, decisionDefinitionKey int64) (dmnruntime.DecisionDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	for _, dd := range mem.DecisionDefinitions {
		if dd.Id == decisionId && dd.DmnResourceDefinitionKey == decisionDefinitionKey {
			return dd, nil
		}
	}
	return dmnruntime.DecisionDefinition{}, storage.ErrNotFound
}

var _ storage.DecisionDefinitionStorageWriter = &Storage{}

func (mem *Storage) SaveDecisionDefinition(_ context.Context, decision dmnruntime.DecisionDefinition) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	mem.DecisionDefinitions[decision.Key] = decision
	return nil
}

var _ storage.DmnResourceDefinitionStorageWriter = &Storage{}

func (mem *Storage) SaveDmnResourceDefinition(_ context.Context, definition dmnruntime.DmnResourceDefinition) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	mem.DmnResourceDefinitions[definition.Key] = definition
	return nil
}

var _ storage.DecisionInstanceStorageWriter = &Storage{}

func (mem *Storage) SaveDecisionInstance(_ context.Context, result dmnruntime.DecisionInstance) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	mem.DecisionInstances[result.Key] = result
	return nil
}

var _ storage.DecisionInstanceStorageReader = &Storage{}

func (mem *Storage) FindDecisionInstanceByKey(_ context.Context, key int64) (dmnruntime.DecisionInstance, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	for _, result := range mem.DecisionInstances {
		if key == result.Key {
			return result, nil
		}
	}
	return dmnruntime.DecisionInstance{}, storage.ErrNotFound
}

var _ storage.DecisionDefinitionStorageWriter = &Storage{}

var _ storage.DmnResourceDefinitionStorageReader = &Storage{}

func (mem *Storage) FindLatestDmnResourceDefinitionById(_ context.Context, dmnResourceDefinitionId string) (dmnruntime.DmnResourceDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]dmnruntime.DmnResourceDefinition, 0)
	for _, def := range mem.DmnResourceDefinitions {
		if def.Id != dmnResourceDefinitionId {
			continue
		}
		res = append(res, def)
	}
	// newest version first, like the SQL "ORDER BY version DESC" lookup
	slices.SortFunc(res, func(a, b dmnruntime.DmnResourceDefinition) int {
		return int(b.Version - a.Version)
	})

	if len(res) > 0 {
		return res[0], nil
	}
	return dmnruntime.DmnResourceDefinition{}, storage.ErrNotFound
}

func (mem *Storage) FindDmnResourceDefinitionByKey(_ context.Context, dmnResourceDefinitionKey int64) (dmnruntime.DmnResourceDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res, ok := mem.DmnResourceDefinitions[dmnResourceDefinitionKey]
	if !ok {
		return res, storage.ErrNotFound
	}
	return res, nil
}

func (mem *Storage) FindDmnResourceDefinitionsById(_ context.Context, dmnResourceDefinitionId string) ([]dmnruntime.DmnResourceDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]dmnruntime.DmnResourceDefinition, 0)
	for _, def := range mem.DmnResourceDefinitions {
		if def.Id != dmnResourceDefinitionId {
			continue
		}
		res = append(res, def)
	}
	slices.SortFunc(res, func(a, b dmnruntime.DmnResourceDefinition) int {
		return int(a.Version - b.Version)
	})

	return res, nil
}

var _ storage.ProcessDefinitionStorageReader = &Storage{}

func (mem *Storage) FindLatestProcessDefinitionById(_ context.Context, processDefinitionId string) (bpmnruntime.ProcessDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	var res bpmnruntime.ProcessDefinition
	found := false
	for _, def := range mem.ProcessDefinitions {
		if def.BpmnProcessId != processDefinitionId || def.ArchivedAt != nil {
			continue
		}
		if res.Version != 0 && def.Version < res.Version {
			continue
		}
		found = true
		res = def
	}
	if !found {
		return res, storage.ErrNotFound
	}
	return res, nil
}

func (mem *Storage) FindProcessDefinitionByKey(_ context.Context, processDefinitionKey int64) (bpmnruntime.ProcessDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res, ok := mem.ProcessDefinitions[processDefinitionKey]
	if !ok {
		return res, storage.ErrNotFound
	}
	return res, nil
}

func (mem *Storage) FindAllProcessDefinitions(_ context.Context) ([]bpmnruntime.ProcessDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.ProcessDefinition, 0, len(mem.ProcessDefinitions))
	for _, def := range mem.ProcessDefinitions {
		res = append(res, def)
	}
	return res, nil
}

func (mem *Storage) FindProcessDefinitionsById(_ context.Context, processId string) ([]bpmnruntime.ProcessDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.ProcessDefinition, 0)
	for _, def := range mem.ProcessDefinitions {
		if def.BpmnProcessId != processId {
			continue
		}
		res = append(res, def)
	}
	slices.SortFunc(res, func(a, b bpmnruntime.ProcessDefinition) int {
		return int(a.Version - b.Version)
	})

	return res, nil
}

var _ storage.ProcessDefinitionStorageWriter = &Storage{}

func (mem *Storage) SaveProcessDefinition(_ context.Context, definition bpmnruntime.ProcessDefinition) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	if _, deleted := mem.ProcessDefinitionDeletions[definition.Key]; deleted {
		return fmt.Errorf("process definition %d is not stored: %w", definition.Key, storage.ErrProcessDefinitionDeleted)
	}
	for key, existing := range mem.ProcessDefinitions {
		if key == definition.Key {
			continue
		}
		if existing.BpmnProcessId == definition.BpmnProcessId && existing.Version == definition.Version {
			return fmt.Errorf("process definition with id %q and version %d already exists: %w", definition.BpmnProcessId, definition.Version, storage.ErrUniqueConstraint)
		}
		if definition.VersionTag != "" && existing.BpmnProcessId == definition.BpmnProcessId && existing.VersionTag == definition.VersionTag {
			return fmt.Errorf("process definition with id %q and version tag %q already exists: %w", definition.BpmnProcessId, definition.VersionTag, storage.ErrUniqueConstraint)
		}
	}
	mem.ProcessDefinitions[definition.Key] = definition
	return nil
}

func (mem *Storage) ForgetProcessDefinitionDeletion(_ context.Context, processDefinitionKey int64) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	delete(mem.ProcessDefinitionDeletions, processDefinitionKey)
	return nil
}

func (mem *Storage) UpdateProcessDefinitionArchivedAt(_ context.Context, processDefinitionKey int64, archivedAt *time.Time) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	definition, ok := mem.ProcessDefinitions[processDefinitionKey]
	if !ok {
		return storage.ErrNotFound
	}
	definition.ArchivedAt = archivedAt
	mem.ProcessDefinitions[processDefinitionKey] = definition
	return nil
}

func (mem *Storage) FindLatestProcessDefinitionByIDAndVersionTag(_ context.Context, processDefinitionID string, versionTag string) (bpmnruntime.ProcessDefinition, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	var res bpmnruntime.ProcessDefinition
	found := false
	for _, def := range mem.ProcessDefinitions {
		if def.BpmnProcessId != processDefinitionID || def.VersionTag != versionTag {
			continue
		}
		if !found || def.Version > res.Version || (def.Version == res.Version && def.Key > res.Key) {
			res = def
			found = true
		}
	}
	if !found {
		return bpmnruntime.ProcessDefinition{}, storage.ErrNotFound
	}
	return res, nil
}

var _ storage.ProcessInstanceStorageReader = &Storage{}

func (mem *Storage) RefreshProcessInstance(_ context.Context, processInstance bpmnruntime.ProcessInstance) (err error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	dbInstance, ok := mem.ProcessInstances[processInstance.ProcessInstance().Key]
	if !ok {
		return storage.ErrNotFound
	}

	switch dbInstance.Type() {
	case bpmnruntime.ProcessTypeDefault:
		processInstance.ProcessInstance().State = dbInstance.ProcessInstance().State
		processInstance.ProcessInstance().VariableHolder = dbInstance.ProcessInstance().VariableHolder
	case bpmnruntime.ProcessTypeMultiInstance:
		multiInstanceInstance, ok := processInstance.(*bpmnruntime.MultiInstanceInstance)
		if !ok {
			return fmt.Errorf("processInstance is not a MultiInstanceInstance")
		}
		parentToken := mem.ExecutionTokens[multiInstanceInstance.ParentProcessExecutionToken.Key]

		multiInstanceInstance.ProcessInstance().State = dbInstance.ProcessInstance().State
		multiInstanceInstance.ProcessInstance().VariableHolder = dbInstance.ProcessInstance().VariableHolder
		multiInstanceInstance.ParentProcessExecutionToken = parentToken
	case bpmnruntime.ProcessTypeSubProcess:
		multiInstanceInstance, ok := processInstance.(*bpmnruntime.SubProcessInstance)
		if !ok {
			return fmt.Errorf("processInstance is not a SubProcessInstance")
		}
		parentToken := mem.ExecutionTokens[multiInstanceInstance.ParentProcessExecutionToken.Key]

		multiInstanceInstance.ProcessInstance().State = dbInstance.ProcessInstance().State
		multiInstanceInstance.ProcessInstance().VariableHolder = dbInstance.ProcessInstance().VariableHolder
		multiInstanceInstance.ParentProcessExecutionToken = parentToken
	case bpmnruntime.ProcessTypeCallActivity:
		multiInstanceInstance, ok := processInstance.(*bpmnruntime.CallActivityInstance)
		if !ok {
			return fmt.Errorf("processInstance is not a CallActivityInstance")
		}
		parentToken := mem.ExecutionTokens[multiInstanceInstance.ParentProcessExecutionToken.Key]

		multiInstanceInstance.ProcessInstance().State = dbInstance.ProcessInstance().State
		multiInstanceInstance.ProcessInstance().VariableHolder = dbInstance.ProcessInstance().VariableHolder
		multiInstanceInstance.ParentProcessExecutionToken = parentToken
	}
	processInstance.ProcessInstance().FlowNodeCount = mem.FlowNodeCounts[processInstance.ProcessInstance().Key]
	return nil
}

func (mem *Storage) FindProcessInstanceByKey(_ context.Context, processInstanceKey int64) (bpmnruntime.ProcessInstance, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res, ok := mem.ProcessInstances[processInstanceKey]
	if !ok {
		return res, storage.ErrNotFound
	}
	return res, nil
}

func (mem *Storage) FindProcessInstancesByParentExecutionTokenKey(_ context.Context, parentExecutionTokenKey int64) ([]bpmnruntime.ProcessInstance, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.ProcessInstance, 0)
	for _, processInstance := range mem.ProcessInstances {
		switch instance := processInstance.(type) {
		case *bpmnruntime.MultiInstanceInstance:
			if instance.ParentProcessExecutionToken.Key == parentExecutionTokenKey {
				res = append(res, processInstance)
			}
		case *bpmnruntime.SubProcessInstance:
			if instance.ParentProcessExecutionToken.Key == parentExecutionTokenKey {
				res = append(res, processInstance)
			}
		case *bpmnruntime.CallActivityInstance:
			if instance.ParentProcessExecutionToken.Key == parentExecutionTokenKey {
				res = append(res, processInstance)
			}
		default:
			continue
		}
	}
	return res, nil
}

// HasActiveSubProcessInstance reports whether a ready or active subprocess instance exists.
func (mem *Storage) HasActiveSubProcessInstance(_ context.Context, processInstanceKey int64) (bool, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	for _, processInstance := range mem.ProcessInstances {
		instance, ok := processInstance.(*bpmnruntime.SubProcessInstance)
		if !ok {
			continue
		}
		if instance.ParentProcessExecutionToken.ProcessInstanceKey == processInstanceKey &&
			(instance.ProcessInstance().State == bpmnruntime.ActivityStateReady ||
				instance.ProcessInstance().State == bpmnruntime.ActivityStateActive) {
			return true, nil
		}
	}
	return false, nil
}

func (mem *Storage) FindActiveProcessInstancesByDefinitionKeyAndStartElementId(_ context.Context, processDefinitionKey int64, startElementId string) ([]bpmnruntime.ProcessInstance, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.ProcessInstance, 0)
	for _, processInstance := range mem.ProcessInstances {
		piData := processInstance.ProcessInstance()
		if piData.Definition == nil || piData.Definition.Key != processDefinitionKey {
			continue
		}
		if piData.StartElementId == nil || *piData.StartElementId != startElementId {
			continue
		}
		switch piData.GetState() {
		case bpmnruntime.ActivityStateActive, bpmnruntime.ActivityStateReady:
			res = append(res, processInstance)
		}
	}
	return res, nil
}

func (mem *Storage) FindCancellableRootProcessInstanceKeys(_ context.Context, processDefinitionKey int64, afterKey int64, limit int) ([]int64, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	keys := make([]int64, 0)
	for key, processInstance := range mem.ProcessInstances {
		piData := processInstance.ProcessInstance()
		if key <= afterKey || piData.Definition == nil || piData.Definition.Key != processDefinitionKey {
			continue
		}
		if processInstance.Type() != bpmnruntime.ProcessTypeDefault {
			continue
		}
		switch piData.GetState() {
		case bpmnruntime.ActivityStateActive, bpmnruntime.ActivityStateFailed, bpmnruntime.ActivityStateReady:
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	if len(keys) > limit {
		keys = keys[:limit]
	}
	return keys, nil
}

var _ storage.ProcessDefinitionDeleter = &Storage{}

func (mem *Storage) DeleteProcessDefinition(_ context.Context, processDefinitionKey int64) (bool, error) {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	for _, processInstance := range mem.ProcessInstances {
		if definition := processInstance.ProcessInstance().Definition; definition != nil && definition.Key == processDefinitionKey {
			return false, nil
		}
	}
	delete(mem.ProcessDefinitions, processDefinitionKey)
	maps.DeleteFunc(mem.Timers, func(_ int64, v bpmnruntime.Timer) bool { return v.ProcessDefinitionKey == processDefinitionKey })
	maps.DeleteFunc(mem.MessageSubscriptions, func(_ int64, v bpmnruntime.MessageSubscription) bool {
		return v.MessageSubscription().ProcessDefinitionKey == processDefinitionKey
	})
	maps.DeleteFunc(mem.ErrorSubscriptions, func(_ int64, v bpmnruntime.ErrorSubscription) bool {
		return v.ProcessDefinitionKey == processDefinitionKey
	})
	mem.ProcessDefinitionDeletions[processDefinitionKey] = struct{}{}
	return true, nil
}

func (mem *Storage) IsProcessDefinitionDeleted(_ context.Context, processDefinitionKey int64) (bool, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	_, deleted := mem.ProcessDefinitionDeletions[processDefinitionKey]
	return deleted, nil
}

var _ storage.ProcessInstanceStorageWriter = &Storage{}

func (mem *Storage) SaveProcessInstance(_ context.Context, processInstance bpmnruntime.ProcessInstance) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	mem.ProcessInstances[processInstance.ProcessInstance().Key] = processInstance
	return nil
}

var _ storage.TimerStorageReader = &Storage{}

func (mem *Storage) GetTimer(_ context.Context, timerKey int64) (bpmnruntime.Timer, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	if timer, ok := mem.Timers[timerKey]; ok {
		return timer, nil
	}
	return bpmnruntime.Timer{}, storage.ErrNotFound
}

func (mem *Storage) FindTokenActiveTimerSubscriptions(_ context.Context, tokenKey int64) ([]bpmnruntime.Timer, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.Timer, 0)
	for _, timer := range mem.Timers {
		if timer.TimerState != bpmnruntime.TimerStateCreated {
			continue
		}
		if timer.Token == nil || timer.Token.Key != tokenKey {
			continue
		}
		res = append(res, timer)
	}
	return res, nil
}

func (mem *Storage) FindProcessInstanceTimers(_ context.Context, processInstanceKey int64, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.Timer, 0)
	for _, timer := range mem.Timers {
		if timer.ProcessInstanceKey == nil || *timer.ProcessInstanceKey != processInstanceKey {
			continue
		}
		if timer.TimerState != state {
			continue
		}
		res = append(res, timer)
	}
	return res, nil
}

func (mem *Storage) FindProcessDefinitionTimers(_ context.Context, processDefinitionKey int64, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.Timer, 0)
	for _, timer := range mem.Timers {
		if timer.ProcessDefinitionKey != processDefinitionKey {
			continue
		}
		if timer.TimerState != state {
			continue
		}
		res = append(res, timer)
	}
	return res, nil
}

func (mem *Storage) FindProcessInstanceTimersByElement(_ context.Context, processInstanceKey int64, elementId string, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.Timer, 0)
	for _, timer := range mem.Timers {
		if timer.ProcessInstanceKey == nil || *timer.ProcessInstanceKey != processInstanceKey {
			continue
		}
		if timer.ElementId != elementId || timer.TimerState != state {
			continue
		}
		res = append(res, timer)
	}
	return res, nil
}

func (mem *Storage) FindProcessDefinitionTimersByElement(_ context.Context, processDefinitionKey int64, elementId string, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.Timer, 0)
	for _, timer := range mem.Timers {
		if timer.ProcessDefinitionKey != processDefinitionKey {
			continue
		}
		// definition-level timers only (process_instance_key IS NULL)
		if timer.ProcessInstanceKey != nil {
			continue
		}
		if timer.ElementId != elementId || timer.TimerState != state {
			continue
		}
		res = append(res, timer)
	}
	return res, nil
}

func (mem *Storage) FindTimersTo(_ context.Context, end time.Time) ([]bpmnruntime.Timer, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.Timer, 0)
	for _, timer := range mem.Timers {
		if timer.DueAt.After(end) {
			continue
		}
		if timer.TimerState != bpmnruntime.TimerStateCreated {
			continue
		}
		res = append(res, timer)
	}
	return res, nil
}

var _ storage.TimerStorageWriter = &Storage{}

func (mem *Storage) SaveTimer(_ context.Context, timer bpmnruntime.Timer) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	if stored, ok := mem.Timers[timer.GetKey()]; ok {
		stored.TimerState = timer.TimerState
		timer = stored
	}
	mem.Timers[timer.GetKey()] = timer
	return nil
}

func (mem *Storage) DeleteProcessDefinitionsTimers(_ context.Context, processDefinitionKeys []int64) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	keySet := make(map[int64]struct{}, len(processDefinitionKeys))
	for _, k := range processDefinitionKeys {
		keySet[k] = struct{}{}
	}
	for key, timer := range mem.Timers {
		if _, ok := keySet[timer.ProcessDefinitionKey]; !ok {
			continue
		}
		if timer.ProcessInstanceKey != nil || timer.Token != nil {
			continue
		}
		delete(mem.Timers, key)
	}
	return nil
}

var _ storage.TimerAdvancer = &Storage{}

func (mem *Storage) AdvanceTimers(_ context.Context, by time.Duration, processInstanceKey *int64) (int64, error) {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	type timerElement struct {
		processDefinitionKey, processInstanceKey int64
		elementID                                string
	}
	elementOf := func(timer bpmnruntime.Timer) timerElement {
		return timerElement{timer.ProcessDefinitionKey, ptr.Deref(timer.ProcessInstanceKey, 0), timer.ElementId}
	}
	advanced := int64(0)
	waiting := map[timerElement]bool{}
	for _, timer := range mem.Timers {
		if timer.TimerState != bpmnruntime.TimerStateCreated {
			continue
		}
		if processInstanceKey != nil && (timer.ProcessInstanceKey == nil || !mem.isInstanceOrBelow(*timer.ProcessInstanceKey, *processInstanceKey)) {
			continue
		}
		waiting[elementOf(timer)] = true
		advanced++
	}
	for key, timer := range mem.Timers {
		if timer.TimerState != bpmnruntime.TimerStateCancelled && waiting[elementOf(timer)] {
			timer.DueAt = timer.DueAt.Add(-by)
			timer.Duration = timer.DueAt.Sub(timer.CreatedAt)
			mem.Timers[key] = timer
		}
	}
	return advanced, nil
}

// isInstanceOrBelow reports whether the process instance is the ancestor or
// one of the instances below it. Callers must hold mem.mu.
func (mem *Storage) isInstanceOrBelow(processInstanceKey int64, ancestorKey int64) bool {
	for processInstanceKey != ancestorKey {
		instance, ok := mem.ProcessInstances[processInstanceKey]
		if !ok {
			return false
		}
		parentKey := instance.GetParentProcessInstanceKey()
		if parentKey == nil {
			return false
		}
		processInstanceKey = *parentKey
	}
	return true
}

var _ storage.JobStorageReader = &Storage{}

func (mem *Storage) FindActiveJobsByType(_ context.Context, jobType string) ([]bpmnruntime.Job, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	now := time.Now()
	res := make([]bpmnruntime.Job, 0)
	for _, job := range mem.Jobs {
		if job.Type != jobType || job.State != bpmnruntime.ActivityStateActive || job.IsWaitingOutBackoff(now) {
			continue
		}
		res = append(res, job)
	}
	return res, nil
}

func (mem *Storage) FindJobFailures(_ context.Context, jobKey int64) ([]bpmnruntime.JobFailure, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.JobFailure, 0)
	for _, failure := range mem.JobFailures {
		if failure.JobKey == jobKey {
			res = append(res, failure)
		}
	}
	sort.Slice(res, func(i, j int) bool {
		if res[i].FailedAt.Equal(res[j].FailedAt) {
			// like the SQL storage: by key, the order the failures were recorded in
			return res[i].Key > res[j].Key
		}
		return res[i].FailedAt.After(res[j].FailedAt)
	})
	return res, nil
}

func (mem *Storage) HasJobFailureOfDelivery(_ context.Context, jobKey int64, deliveryToken int64) (bool, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	for _, failure := range mem.JobFailures {
		if failure.JobKey == jobKey && failure.DeliveryToken != nil && *failure.DeliveryToken == deliveryToken {
			return true, nil
		}
	}
	return false, nil
}

func (mem *Storage) FindJobByJobKey(_ context.Context, jobKey int64) (bpmnruntime.Job, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	var res bpmnruntime.Job
	res, ok := mem.Jobs[jobKey]
	if !ok {
		return res, storage.ErrNotFound
	}
	return res, nil
}

func (mem *Storage) GetJobsInStateByTokenKey(_ context.Context, tokenKey int64, states []bpmnruntime.ActivityState) ([]bpmnruntime.Job, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.Job, 0)
	for _, job := range mem.Jobs {
		if job.Token.Key != tokenKey {
			continue
		}
		for _, s := range states {
			if job.State != s {
				continue
			} else {
				res = append(res, job)
			}
		}
	}
	return res, nil
}

func (mem *Storage) FindPendingProcessInstanceJobs(_ context.Context, processInstanceKey int64) ([]bpmnruntime.Job, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.Job, 0)
	for _, job := range mem.Jobs {
		if job.ProcessInstanceKey != processInstanceKey {
			continue
		}
		if job.GetState() != bpmnruntime.ActivityStateActive && job.GetState() != bpmnruntime.ActivityStateCompleting && job.GetState() != bpmnruntime.ActivityStateFailed {
			continue
		}
		res = append(res, job)
	}
	return res, nil
}

var _ storage.JobStorageWriter = &Storage{}

// SaveJob stores the job. The delivery token of a job stored before stays: only
// a delivery raises it, see RecordJobDelivery. What the job belongs to stays
// as well: it is written when the job is created, and never changed.
func (mem *Storage) SaveJob(_ context.Context, job bpmnruntime.Job) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	if stored, ok := mem.Jobs[job.GetKey()]; ok {
		job.DeliveryToken = stored.DeliveryToken
		job.Kind = stored.Kind
		job.ListenerEventType = stored.ListenerEventType
	}
	mem.Jobs[job.GetKey()] = job
	return nil
}

// RecordJobDelivery hands the job out as the job manager of a cluster does: it
// raises the job's delivery token and returns the token of this delivery. A
// job which no longer waits for a worker is not handed out.
func (mem *Storage) RecordJobDelivery(jobKey int64) (int64, error) {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	job, ok := mem.Jobs[jobKey]
	if !ok {
		return 0, fmt.Errorf("job %d: %w", jobKey, storage.ErrNotFound)
	}
	if job.State != bpmnruntime.ActivityStateActive {
		return 0, fmt.Errorf("job %d in state %s is not handed out", jobKey, job.State)
	}
	job.DeliveryToken++
	mem.Jobs[jobKey] = job
	return job.DeliveryToken, nil
}

func (mem *Storage) SaveJobFailure(_ context.Context, failure bpmnruntime.JobFailure) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	mem.JobFailures[failure.Key] = failure
	return nil
}

var _ storage.MessageStorageReader = &Storage{}

func (mem *Storage) FindMessageSubscriptionByKey(_ context.Context, key int64, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	var res bpmnruntime.MessageSubscription
	res, ok := mem.MessageSubscriptions[key]
	if !ok {
		return res, storage.ErrNotFound
	}
	if res.MessageSubscription().State == state {
		return res, nil
	}
	return res, storage.ErrNotFound
}

// getMessageSubscriptionProcessInstanceKey returns ProcessInstanceKey and true for subscription types that have one.
func getMessageSubscriptionProcessInstanceKey(sub bpmnruntime.MessageSubscription) (int64, bool) {
	switch s := sub.(type) {
	case *bpmnruntime.TokenMessageSubscription:
		return s.ProcessInstanceKey, true
	case *bpmnruntime.InstanceMessageSubscription:
		return s.ProcessInstanceKey, true
	default:
		return 0, false
	}
}

// getMessageSubscriptionCorrelationKey returns CorrelationKey for subscription types that have one.
func getMessageSubscriptionCorrelationKey(sub bpmnruntime.MessageSubscription) (string, bool) {
	switch s := sub.(type) {
	case *bpmnruntime.TokenMessageSubscription:
		return s.CorrelationKey, true
	case *bpmnruntime.InstanceMessageSubscription:
		return s.CorrelationKey, true
	default:
		return "", false
	}
}

// FindTokenMessageSubscriptions implements storage.Storage.
func (mem *Storage) FindTokenMessageSubscriptions(_ context.Context, tokenKey int64, state bpmnruntime.ActivityState) ([]bpmnruntime.MessageSubscription, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.MessageSubscription, 0)
	for _, sub := range mem.MessageSubscriptions {
		tokenSub, ok := sub.(*bpmnruntime.TokenMessageSubscription)
		if !ok {
			continue
		}
		if tokenSub.Token.Key == tokenKey && tokenSub.MessageSubscription().State == state {
			res = append(res, sub)
		}
	}
	return res, nil
}

func (mem *Storage) FindProcessInstanceMessageSubscriptions(_ context.Context, processInstanceKey int64, state bpmnruntime.ActivityState) ([]bpmnruntime.MessageSubscription, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.MessageSubscription, 0)
	for _, sub := range mem.MessageSubscriptions {
		subProcessInstanceKey, ok := getMessageSubscriptionProcessInstanceKey(sub)
		if !ok || subProcessInstanceKey != processInstanceKey {
			continue
		}
		if sub.MessageSubscription().State != state {
			continue
		}
		res = append(res, sub)
	}
	return res, nil
}

func (mem *Storage) FindMessageSubscriptionByName(_ context.Context, name string, correlationKey *string, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	var match bpmnruntime.MessageSubscription
	for _, sub := range mem.MessageSubscriptions {
		if sub.MessageSubscription().State != state {
			continue
		}
		if sub.MessageSubscription().Name != name {
			continue
		}
		subCorrelationKey, _ := getMessageSubscriptionCorrelationKey(sub)
		if correlationKey == nil && subCorrelationKey != "" {
			continue
		}
		if correlationKey != nil && subCorrelationKey != *correlationKey {
			continue
		}
		if match == nil || sub.MessageSubscription().Key < match.MessageSubscription().Key {
			match = sub
		}
	}
	if match == nil {
		return nil, storage.ErrNotFound
	}
	return match, nil
}

func (mem *Storage) FindDefinitionMessageSubscription(_ context.Context, processDefinitionKey int64, elementId string, name string, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	for _, sub := range mem.MessageSubscriptions {
		defSub, ok := sub.(*bpmnruntime.DefinitionMessageSubscription)
		if !ok {
			continue
		}
		data := defSub.MessageSubscription()
		if data.ProcessDefinitionKey == processDefinitionKey &&
			data.ElementId == elementId &&
			data.Name == name &&
			data.State == state {
			return defSub, nil
		}
	}
	return nil, storage.ErrNotFound
}

func (mem *Storage) FindIncidentsByExecutionTokenKey(_ context.Context, executionTokenKey int64) ([]bpmnruntime.Incident, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.Incident, 0)
	for _, inc := range mem.Incidents {
		if inc.Token.Key != executionTokenKey {
			continue
		}
		res = append(res, mem.hydrateIncidentToken(inc))
	}
	return res, nil
}

func (mem *Storage) FindIncidentByKey(_ context.Context, key int64) (bpmnruntime.Incident, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	incident, ok := mem.Incidents[key]
	if !ok {
		return bpmnruntime.Incident{}, storage.ErrNotFound
	}
	return mem.hydrateIncidentToken(incident), nil
}

func (mem *Storage) FindIncidentsByProcessInstanceKey(_ context.Context, processInstanceKey int64) ([]bpmnruntime.Incident, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.Incident, 0)
	for _, inc := range mem.Incidents {
		if inc.ProcessInstanceKey != processInstanceKey {
			continue
		}
		res = append(res, mem.hydrateIncidentToken(inc))
	}
	return res, nil
}

// hydrateIncidentToken refreshes the incident's execution token with the current persisted token state.
// Tokenless incidents (zero token key) are returned as-is, and a token that can no longer be found
// falls back to the snapshot stored on the incident. Callers must hold mem.mu.
func (mem *Storage) hydrateIncidentToken(incident bpmnruntime.Incident) bpmnruntime.Incident {
	if incident.Token.Key == 0 {
		return incident
	}
	if token, ok := mem.ExecutionTokens[incident.Token.Key]; ok {
		incident.Token = token
	}
	return incident
}

var _ storage.MessageStorageWriter = &Storage{}

func (mem *Storage) SaveMessageSubscription(_ context.Context, subscription bpmnruntime.MessageSubscription) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	// Match the SQL backend's semantics:
	//   INSERT ... ON CONFLICT DO UPDATE SET state = excluded.state
	if existing, ok := mem.MessageSubscriptions[subscription.MessageSubscription().Key]; ok {
		existing.MessageSubscription().State = subscription.MessageSubscription().State
		return nil
	}
	// New insert: reject if it would collide on (state=Active, name, correlationKey) with another already-active subscription.
	for _, message := range mem.MessageSubscriptions {
		if subscription.Type() == bpmnruntime.MessageSubscriptionTypeDefinition || message.Type() == bpmnruntime.MessageSubscriptionTypeDefinition {
			if subscription.Type() == bpmnruntime.MessageSubscriptionTypeDefinition &&
				message.Type() == bpmnruntime.MessageSubscriptionTypeDefinition &&
				subscription.MessageSubscription().State == bpmnruntime.ActivityStateActive &&
				message.MessageSubscription().State == bpmnruntime.ActivityStateActive &&
				message.MessageSubscription().ProcessDefinitionKey == subscription.MessageSubscription().ProcessDefinitionKey &&
				message.MessageSubscription().ElementId == subscription.MessageSubscription().ElementId &&
				message.MessageSubscription().Name == subscription.MessageSubscription().Name {
				return fmt.Errorf("active definition message subscription for definition %d element %q name %q already exists",
					subscription.MessageSubscription().ProcessDefinitionKey, subscription.MessageSubscription().ElementId, subscription.MessageSubscription().Name)
			}
			continue
		}
		subCorrelationKey, _ := getMessageSubscriptionCorrelationKey(subscription)
		messageCorrelationKey, _ := getMessageSubscriptionCorrelationKey(message)
		if message.MessageSubscription().State == bpmnruntime.ActivityStateActive &&
			message.MessageSubscription().Name == subscription.MessageSubscription().Name &&
			messageCorrelationKey == subCorrelationKey {
			return fmt.Errorf("active message with the same correlationKey and name already exists")
		}
	}
	mem.MessageSubscriptions[subscription.MessageSubscription().Key] = subscription
	return nil
}

func (mem *Storage) DeleteProcessDefinitionsMessageSubscriptions(_ context.Context, processDefinitionKeys []int64) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	keySet := make(map[int64]struct{}, len(processDefinitionKeys))
	for _, k := range processDefinitionKeys {
		keySet[k] = struct{}{}
	}
	for key, subscription := range mem.MessageSubscriptions {
		if _, ok := keySet[subscription.MessageSubscription().ProcessDefinitionKey]; !ok {
			continue
		}
		if subscription.Type() != bpmnruntime.MessageSubscriptionTypeDefinition {
			continue
		}
		delete(mem.MessageSubscriptions, key)
	}
	return nil
}

var _ storage.TokenStorageReader = &Storage{}

func (mem *Storage) GetCompletedTokensForProcessInstance(_ context.Context, processInstanceKey int64) ([]bpmnruntime.ExecutionToken, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.ExecutionToken, 0)
	for _, tok := range mem.ExecutionTokens {
		if tok.ProcessInstanceKey == processInstanceKey && (tok.State == bpmnruntime.TokenStateCompleted) {
			res = append(res, tok)
		}
	}
	return res, nil
}

func (mem *Storage) GetTokenByKey(_ context.Context, key int64) (bpmnruntime.ExecutionToken, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	if result, ok := mem.ExecutionTokens[key]; ok {
		return result, nil
	}
	return bpmnruntime.ExecutionToken{}, storage.ErrNotFound
}

// GetTokensForProcessInstance implements storage.TokenStorageReader.
func (mem *Storage) GetActiveTokensForProcessInstance(_ context.Context, processInstanceKey int64) ([]bpmnruntime.ExecutionToken, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.ExecutionToken, 0)
	for _, tok := range mem.ExecutionTokens {
		if tok.ProcessInstanceKey == processInstanceKey && (tok.State == bpmnruntime.TokenStateWaiting || tok.State == bpmnruntime.TokenStateFailed || tok.State == bpmnruntime.TokenStateRunning) {
			res = append(res, tok)
		}
	}
	return res, nil
}

func (mem *Storage) GetAllTokensForProcessInstance(_ context.Context, processInstanceKey int64) ([]bpmnruntime.ExecutionToken, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.ExecutionToken, 0)
	for _, tok := range mem.ExecutionTokens {
		if tok.ProcessInstanceKey == processInstanceKey {
			res = append(res, tok)
		}
	}
	return res, nil
}

// GetActiveTokensForPartition implements storage.Storage.
func (mem *Storage) GetRunningTokens(_ context.Context) ([]bpmnruntime.ExecutionToken, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	activeTokens := make([]bpmnruntime.ExecutionToken, 0)
	for _, token := range mem.ExecutionTokens {
		if token.State == bpmnruntime.TokenStateRunning {
			activeTokens = append(activeTokens, token)
		}
	}
	return activeTokens, nil
}

func (mem *Storage) FindRunningTokensAfter(ctx context.Context, afterTokenKey int64, limit int64) ([]bpmnruntime.ExecutionToken, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	activeTokens := make(tokenMaxHeap, 0)
	for _, token := range mem.ExecutionTokens {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if token.State == bpmnruntime.TokenStateRunning && token.Key > afterTokenKey && mem.hasRecoverableInstance(token.ProcessInstanceKey) {
			activeTokens.add(token, limit)
		}
	}
	slices.SortFunc(activeTokens, func(a, b bpmnruntime.ExecutionToken) int {
		return cmp.Compare(a.Key, b.Key)
	})
	return activeTokens, nil
}

func (mem *Storage) FindRecoverableRunningTokens(
	ctx context.Context,
	afterTokenKey int64,
	runningBefore time.Time,
	limit int64,
) ([]bpmnruntime.ExecutionToken, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	mem.mu.RLock()
	defer mem.mu.RUnlock()

	cutoffMillis := runningBefore.UnixMilli()
	candidates := make(map[int64]bpmnruntime.ExecutionToken)
	for _, token := range mem.ExecutionTokens {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if token.State == bpmnruntime.TokenStateRunning && token.Key > afterTokenKey && mem.hasRecoverableInstance(token.ProcessInstanceKey) {
			candidates[token.Key] = token
		}
	}
	if len(candidates) == 0 {
		return []bpmnruntime.ExecutionToken{}, nil
	}
	latestActivity := make(map[int64]int64, len(candidates))
	for _, history := range mem.FlowElementInstance {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, wanted := candidates[history.ExecutionTokenKey]; !wanted {
			continue
		}
		historyMillis := history.CreatedAt.UnixMilli()
		if history.CompletedAt != nil {
			historyMillis = history.CompletedAt.UnixMilli()
		}
		if previous, exists := latestActivity[history.ExecutionTokenKey]; !exists || historyMillis > previous {
			latestActivity[history.ExecutionTokenKey] = historyMillis
		}
	}
	tokens := make(tokenMaxHeap, 0)
	for _, token := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		runningSinceMillis := token.CreatedAt.UnixMilli()
		if historyMillis, exists := latestActivity[token.Key]; exists && historyMillis > runningSinceMillis {
			runningSinceMillis = historyMillis
		}
		if runningSinceMillis < cutoffMillis {
			tokens.add(token, limit)
		}
	}
	slices.SortFunc(tokens, func(a, b bpmnruntime.ExecutionToken) int {
		return cmp.Compare(a.Key, b.Key)
	})
	return tokens, nil
}

// The SQL scans only tokens belonging to Active or Ready instances. Keep the
// in-memory implementation's page contents consistent with that filter.
func (mem *Storage) hasRecoverableInstance(processInstanceKey int64) bool {
	instance, exists := mem.ProcessInstances[processInstanceKey]
	if !exists {
		return false
	}
	state := instance.ProcessInstance().State
	return state == bpmnruntime.ActivityStateActive || state == bpmnruntime.ActivityStateReady
}

// tokenMaxHeap keeps only the lowest keys needed for a page while scanning maps.
type tokenMaxHeap []bpmnruntime.ExecutionToken

func (tokens tokenMaxHeap) Len() int           { return len(tokens) }
func (tokens tokenMaxHeap) Less(i, j int) bool { return tokens[i].Key > tokens[j].Key }
func (tokens tokenMaxHeap) Swap(i, j int)      { tokens[i], tokens[j] = tokens[j], tokens[i] }
func (tokens *tokenMaxHeap) Push(value any) {
	*tokens = append(*tokens, value.(bpmnruntime.ExecutionToken))
}
func (tokens *tokenMaxHeap) Pop() any {
	last := len(*tokens) - 1
	value := (*tokens)[last]
	*tokens = (*tokens)[:last]
	return value
}

func (tokens *tokenMaxHeap) add(token bpmnruntime.ExecutionToken, limit int64) {
	if limit == 0 {
		return
	}
	if limit > 0 && int64(len(*tokens)) >= limit {
		if token.Key >= (*tokens)[0].Key {
			return
		}
		(*tokens)[0] = token
		heap.Fix(tokens, 0)
		return
	}
	heap.Push(tokens, token)
}

var _ storage.TokenStorageWriter = &Storage{}

// SaveToken implements storage.Storage.
func (mem *Storage) SaveToken(_ context.Context, token bpmnruntime.ExecutionToken) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	mem.ExecutionTokens[token.Key] = token
	return nil
}

var _ storage.FlowElementInstanceReader = &Storage{}

func (mem *Storage) GetFlowElementInstancesByTokenKey(_ context.Context, token bpmnruntime.ExecutionToken) ([]bpmnruntime.FlowElementInstance, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	flowElementInstances := make([]bpmnruntime.FlowElementInstance, 0)
	for _, flowElementInstance := range mem.FlowElementInstance {
		if flowElementInstance.ExecutionTokenKey == token.Key {
			flowElementInstances = append(flowElementInstances, flowElementInstance)
		}
	}
	return flowElementInstances, nil
}

func (mem *Storage) GetFlowElementInstanceCountByProcessInstanceKey(_ context.Context, processInstanceKey int64) (int64, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	flowElementInstances := make([]bpmnruntime.FlowElementInstance, 0)
	for _, flowElementInstance := range mem.FlowElementInstance {
		if flowElementInstance.ProcessInstanceKey == processInstanceKey {
			flowElementInstances = append(flowElementInstances, flowElementInstance)
		}
	}
	return int64(len(flowElementInstances)), nil
}

func (mem *Storage) GetFlowElementInstancesByProcessInstanceKey(_ context.Context, processInstanceKey int64, orderByTimeCreated bool) ([]bpmnruntime.FlowElementInstance, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	flowElementInstances := make([]bpmnruntime.FlowElementInstance, 0)
	for _, flowElementInstance := range mem.FlowElementInstance {
		if flowElementInstance.ProcessInstanceKey == processInstanceKey {
			flowElementInstances = append(flowElementInstances, flowElementInstance)
		}
	}
	if orderByTimeCreated {
		sort.Slice(flowElementInstances, func(i, j int) bool {
			if flowElementInstances[i].CreatedAt.Compare(flowElementInstances[j].CreatedAt) > 0 {
				return true
			}
			return false
		})
	}
	return flowElementInstances, nil
}

func (mem *Storage) GetFlowElementInstanceByKey(_ context.Context, key int64) (bpmnruntime.FlowElementInstance, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	if result, ok := mem.FlowElementInstance[key]; ok {
		return result, nil
	}
	return bpmnruntime.FlowElementInstance{}, storage.ErrNotFound
}

var _ storage.FlowElementInstanceWriter = &Storage{}

func (mem *Storage) SaveFlowElementInstance(_ context.Context, flowElementInstance bpmnruntime.FlowElementInstance) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	if existing, exists := mem.FlowElementInstance[flowElementInstance.Key]; exists {
		// Mirror SQL: INSERT ... ON CONFLICT DO UPDATE SET input_variables.
		existing.InputVariables = flowElementInstance.InputVariables
		flowElementInstance = existing
	}
	mem.FlowElementInstance[flowElementInstance.Key] = flowElementInstance
	return nil
}

func (mem *Storage) UpdateOutputFlowElementInstance(_ context.Context, flowElementInstance bpmnruntime.FlowElementInstance) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	elementInstance, exists := mem.FlowElementInstance[flowElementInstance.Key]
	// Mirror SQL: INSERT ... ON CONFLICT DO UPDATE
	if !exists {
		elementInstance = flowElementInstance
	} else {
		elementInstance.OutputVariables = flowElementInstance.OutputVariables
		// Mirror SQL COALESCE on completed_at.
		if elementInstance.CompletedAt == nil {
			elementInstance.CompletedAt = flowElementInstance.CompletedAt
		}
	}
	mem.FlowElementInstance[flowElementInstance.Key] = elementInstance
	return nil
}

func (mem *Storage) CompleteFlowElementInstance(_ context.Context, key int64, completedAt time.Time) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()

	elementInstance, exists := mem.FlowElementInstance[key]
	if !exists || elementInstance.CompletedAt != nil {
		return nil
	}

	elementInstance.CompletedAt = &completedAt
	mem.FlowElementInstance[key] = elementInstance
	return nil
}

var _ storage.FlowNodeCounterReader = &Storage{}

func (mem *Storage) GetFlowNodeCount(_ context.Context, processInstanceKey int64) (int64, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	return mem.FlowNodeCounts[processInstanceKey], nil
}

var _ storage.FlowNodeCounterWriter = &Storage{}

func (mem *Storage) IncrementFlowNodeCount(_ context.Context, processInstanceKey int64) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	if _, exists := mem.ProcessInstances[processInstanceKey]; !exists {
		return nil
	}
	mem.FlowNodeCounts[processInstanceKey]++
	return nil
}

func (mem *Storage) ResetProcessInstanceFlowNodeCount(_ context.Context, processInstanceKey int64) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	// Mirror the SQL backend: UPDATE is a no-op when the process-instance row is absent.
	if _, exists := mem.ProcessInstances[processInstanceKey]; exists {
		mem.FlowNodeCounts[processInstanceKey] = 0
	}
	return nil
}

func (mem *Storage) SaveIncident(_ context.Context, incident bpmnruntime.Incident) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	mem.Incidents[incident.Key] = incident
	return nil
}

var _ storage.ErrorSubscriptionStorageWriter = &Storage{}

func (mem *Storage) SaveErrorSubscription(_ context.Context, subscription bpmnruntime.ErrorSubscription) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	mem.ErrorSubscriptions[subscription.GetKey()] = subscription
	return nil
}

var _ storage.ErrorSubscriptionStorageReader = &Storage{}

func (mem *Storage) FindTokenErrorSubscriptions(_ context.Context, tokenKey int64, _ bpmnruntime.ErrorState) ([]bpmnruntime.ErrorSubscription, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.ErrorSubscription, 0)
	for _, errorSubscription := range mem.ErrorSubscriptions {
		if errorSubscription.State != bpmnruntime.ErrorStateCreated {
			continue
		}
		if errorSubscription.Token.Key != tokenKey {
			continue
		}
		res = append(res, errorSubscription)
	}
	return res, nil
}

func (mem *Storage) FindProcessInstanceErrorSubscriptions(_ context.Context, processInstanceKey int64, state bpmnruntime.ErrorState) ([]bpmnruntime.ErrorSubscription, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	res := make([]bpmnruntime.ErrorSubscription, 0)
	for _, errorSubscription := range mem.ErrorSubscriptions {
		if errorSubscription.ProcessInstanceKey != processInstanceKey {
			continue
		}
		if errorSubscription.State != state {
			continue
		}
		res = append(res, errorSubscription)
	}
	return res, nil
}

type StorageBatch struct {
	db                      *Storage
	stmtToRun               []func() error
	postFlushActions        []func()
	preFlushActions         []func() error
	flowNodeCountOperations []func() error
}

var _ storage.Batch = &StorageBatch{}

func (b *StorageBatch) AddPostFlushAction(_ context.Context, f func()) {
	b.postFlushActions = append(b.postFlushActions, f)
}

func (b *StorageBatch) AddPreFlushAction(_ context.Context, f func() error) {
	b.preFlushActions = append(b.preFlushActions, f)
}

func (b *StorageBatch) Flush(_ context.Context) error {
	dbCopy := b.db.Copy()
	var joinErr error
	for _, stmt := range b.stmtToRun {
		err := stmt()
		if err != nil {
			joinErr = errors.Join(joinErr, err)
		}
	}
	for _, operation := range b.flowNodeCountOperations {
		if err := operation(); err != nil {
			joinErr = errors.Join(joinErr, err)
		}
	}
	if joinErr != nil {
		b.db = dbCopy
		return joinErr
	}
	for _, action := range b.postFlushActions {
		action()
	}
	b.stmtToRun = make([]func() error, 0)
	b.flowNodeCountOperations = make([]func() error, 0)
	return nil
}

var _ storage.ProcessDefinitionStorageWriter = &StorageBatch{}

func (b *StorageBatch) SaveProcessDefinition(ctx context.Context, definition bpmnruntime.ProcessDefinition) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveProcessDefinition(ctx, definition)
	})
	return nil
}

func (b *StorageBatch) ForgetProcessDefinitionDeletion(ctx context.Context, processDefinitionKey int64) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.ForgetProcessDefinitionDeletion(ctx, processDefinitionKey)
	})
	return nil
}

func (b *StorageBatch) UpdateProcessDefinitionArchivedAt(ctx context.Context, processDefinitionKey int64, archivedAt *time.Time) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.UpdateProcessDefinitionArchivedAt(ctx, processDefinitionKey, archivedAt)
	})
	return nil
}

var _ storage.DmnResourceDefinitionStorageWriter = &StorageBatch{}

func (b *StorageBatch) SaveDmnResourceDefinition(ctx context.Context, definition dmnruntime.DmnResourceDefinition) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveDmnResourceDefinition(ctx, definition)
	})
	return nil
}

var _ storage.DecisionDefinitionStorageWriter = &StorageBatch{}

func (b *StorageBatch) SaveDecisionDefinition(ctx context.Context, decision dmnruntime.DecisionDefinition) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveDecisionDefinition(ctx, decision)
	})
	return nil
}

var _ storage.ProcessInstanceStorageWriter = &StorageBatch{}

func (b *StorageBatch) SaveProcessInstance(ctx context.Context, processInstance bpmnruntime.ProcessInstance) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveProcessInstance(ctx, processInstance)
	})
	return nil
}

var _ storage.TimerStorageWriter = &StorageBatch{}

func (b *StorageBatch) SaveTimer(ctx context.Context, timer bpmnruntime.Timer) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveTimer(ctx, timer)
	})
	return nil
}

func (b *StorageBatch) DeleteProcessDefinitionsTimers(ctx context.Context, processDefinitionKeys []int64) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.DeleteProcessDefinitionsTimers(ctx, processDefinitionKeys)
	})
	return nil
}

var _ storage.JobStorageWriter = &StorageBatch{}

func (b *StorageBatch) SaveJob(ctx context.Context, job bpmnruntime.Job) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveJob(ctx, job)
	})
	return nil
}

func (b *StorageBatch) SaveJobFailure(ctx context.Context, failure bpmnruntime.JobFailure) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveJobFailure(ctx, failure)
	})
	return nil
}

var _ storage.MessageStorageWriter = &StorageBatch{}

func (b *StorageBatch) SaveMessageSubscription(ctx context.Context, subscription bpmnruntime.MessageSubscription) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveMessageSubscription(ctx, subscription)
	})
	return nil
}

func (b *StorageBatch) DeleteProcessDefinitionsMessageSubscriptions(ctx context.Context, processDefinitionKeys []int64) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.DeleteProcessDefinitionsMessageSubscriptions(ctx, processDefinitionKeys)
	})
	return nil
}

var _ storage.TokenStorageWriter = &StorageBatch{}

func (b *StorageBatch) SaveToken(ctx context.Context, token bpmnruntime.ExecutionToken) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveToken(ctx, token)
	})
	return nil
}

func (b *StorageBatch) SaveFlowElementInstance(ctx context.Context, historyItem bpmnruntime.FlowElementInstance) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveFlowElementInstance(ctx, historyItem)
	})
	return nil
}

func (b *StorageBatch) UpdateOutputFlowElementInstance(ctx context.Context, flowElementInstance bpmnruntime.FlowElementInstance) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.UpdateOutputFlowElementInstance(ctx, flowElementInstance)
	})
	return nil
}

func (b *StorageBatch) CompleteFlowElementInstance(ctx context.Context, key int64, completedAt time.Time) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.CompleteFlowElementInstance(ctx, key, completedAt)
	})
	return nil
}

func (b *StorageBatch) IncrementFlowNodeCount(ctx context.Context, processInstanceKey int64) error {
	b.flowNodeCountOperations = append(b.flowNodeCountOperations, func() error {
		return b.db.IncrementFlowNodeCount(ctx, processInstanceKey)
	})
	return nil
}

func (b *StorageBatch) ResetProcessInstanceFlowNodeCount(ctx context.Context, processInstanceKey int64) error {
	b.flowNodeCountOperations = append(b.flowNodeCountOperations, func() error {
		return b.db.ResetProcessInstanceFlowNodeCount(ctx, processInstanceKey)
	})
	return nil
}

func (b *StorageBatch) SaveElementScope(ctx context.Context, scope bpmnruntime.ElementScope) error {
	// the batch writes the scope as it is now, whatever its caller does to
	// it before the flush
	scope = copyOfElementScope(scope)
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveElementScope(ctx, scope)
	})
	return nil
}

func (b *StorageBatch) DeleteElementScope(ctx context.Context, elementInstanceKey int64) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.DeleteElementScope(ctx, elementInstanceKey)
	})
	return nil
}

func (b *StorageBatch) SaveIncident(ctx context.Context, incident bpmnruntime.Incident) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveIncident(ctx, incident)
	})
	return nil
}

func (b *StorageBatch) SaveErrorSubscription(ctx context.Context, subscription bpmnruntime.ErrorSubscription) error {
	b.stmtToRun = append(b.stmtToRun, func() error {
		return b.db.SaveErrorSubscription(ctx, subscription)
	})
	return nil
}

var _ storage.ElementScopeStorageReader = &Storage{}

func (mem *Storage) FindElementScope(_ context.Context, elementInstanceKey int64) (bpmnruntime.ElementScope, error) {
	mem.mu.RLock()
	defer mem.mu.RUnlock()
	scope, ok := mem.ElementScopes[elementInstanceKey]
	if !ok {
		return bpmnruntime.ElementScope{}, storage.ErrNotFound
	}
	return copyOfElementScope(scope), nil
}

var _ storage.ElementScopeStorageWriter = &Storage{}

func (mem *Storage) SaveElementScope(_ context.Context, scope bpmnruntime.ElementScope) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	mem.ElementScopes[scope.ElementInstanceKey] = copyOfElementScope(scope)
	return nil
}

func (mem *Storage) DeleteElementScope(_ context.Context, elementInstanceKey int64) error {
	mem.mu.Lock()
	defer mem.mu.Unlock()
	delete(mem.ElementScopes, elementInstanceKey)
	return nil
}

// copyOfElementScope answers the scope with variables of its own, in maps
// which are never nil, as a scope written to and read from a database has
// them: the engine writes into the maps of a scope it read, and what a caller
// does to a variable it saved or read must not change the stored scope.
func copyOfElementScope(scope bpmnruntime.ElementScope) bpmnruntime.ElementScope {
	scope.InputVariables = copyOfVariables(scope.InputVariables)
	scope.LocalVariables = copyOfVariables(scope.LocalVariables)
	return scope
}

// copyOfVariables answers the variables in a map of its own, never nil, with
// a copy of every map and list among their values.
func copyOfVariables(variables map[string]any) map[string]any {
	copied := make(map[string]any, len(variables))
	for name, value := range variables {
		copied[name] = copyOfVariableValue(value)
	}
	return copied
}

// copyOfVariableValue answers a copy of a map or a list in the shape JSON
// gives a variable, with a copy of what it holds, and any other value as it is.
func copyOfVariableValue(value any) any {
	switch value := value.(type) {
	case map[string]any:
		if value == nil {
			return value
		}
		return copyOfVariables(value)
	case []any:
		if value == nil {
			return value
		}
		copied := make([]any, len(value))
		for i, item := range value {
			copied[i] = copyOfVariableValue(item)
		}
		return copied
	default:
		return value
	}
}
