package partition

import (
	"fmt"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A process definition none of whose instances is left is deleted with its
// definition-level timers and message subscriptions, which the foreign keys
// would otherwise refuse. One an instance of which is left, in whatever state,
// is not deleted.
func TestProcessDefinitionIsDeletedOnlyWithoutInstances(t *testing.T) {
	partition, conf, clientMgr, tStore, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()
	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-process-definition-delete")
	ctx := t.Context()

	key := db.GenerateId()
	definition := runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("deleted-definition-%d", key),
		Version:       1,
		Key:           key,
		BpmnData:      fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="deleted-definition-%d" isExecutable="true"></bpmn:process>`, key),
		BpmnChecksum:  [16]byte{1},
	}
	require.NoError(t, db.SaveProcessDefinition(ctx, definition))
	startTimer := runtime.Timer{
		ElementId:            "timer-start",
		Key:                  db.GenerateId(),
		ProcessDefinitionKey: definition.Key,
		TimerState:           runtime.TimerStateCreated,
		CreatedAt:            time.Now(),
		DueAt:                time.Now().Add(time.Hour),
	}
	require.NoError(t, db.SaveTimer(ctx, startTimer))
	startMessage := &runtime.DefinitionMessageSubscription{
		MessageSubscriptionData: runtime.MessageSubscriptionData{
			Key:                  db.GenerateId(),
			ElementId:            "message-start",
			ProcessDefinitionKey: definition.Key,
			Name:                 fmt.Sprintf("message-%d", definition.Key),
			State:                runtime.ActivityStateActive,
			CreatedAt:            time.Now(),
		},
	}
	require.NoError(t, db.SaveMessageSubscription(ctx, startMessage))
	// a copy of the definition the storage caches must not outlive it
	_, err := db.FindProcessDefinitionByKey(ctx, definition.Key)
	require.NoError(t, err)

	definitionDeleted, err := db.DeleteProcessDefinition(ctx, definition.Key)
	require.NoError(t, err)
	assert.True(t, definitionDeleted)
	_, err = db.FindProcessDefinitionByKey(ctx, definition.Key)
	assert.ErrorIs(t, err, storage.ErrNotFound)
	_, err = db.GetTimer(ctx, startTimer.Key)
	assert.ErrorIs(t, err, storage.ErrNotFound, "the start timer of the definition is deleted with it")
	_, err = db.FindMessageSubscriptionByKey(ctx, startMessage.Key, runtime.ActivityStateActive)
	assert.ErrorIs(t, err, storage.ErrNotFound, "the start message subscription of the definition is deleted with it")

	used := definition
	used.Key = db.GenerateId()
	used.Version = 2
	require.NoError(t, db.SaveProcessDefinition(ctx, used))
	require.NoError(t, db.SaveProcessInstance(ctx, &runtime.DefaultProcessInstance{
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &used,
			Key:            db.GenerateId(),
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateTerminated,
		},
	}))
	definitionDeleted, err = db.DeleteProcessDefinition(ctx, used.Key)
	require.NoError(t, err)
	assert.False(t, definitionDeleted, "a definition a terminated instance of which is left is not deleted")
	_, err = db.FindProcessDefinitionByKey(ctx, used.Key)
	assert.NoError(t, err)
}
