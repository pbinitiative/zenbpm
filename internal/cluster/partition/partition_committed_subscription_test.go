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

// FindCommittedMessageSubscriptionByKey answers as FindMessageSubscriptionByKey
// does, from what the partition has committed: the node of this test leads its
// partition, so every write it acknowledged is there.
func TestFindCommittedMessageSubscriptionByKey(t *testing.T) {
	partition, conf, clientMgr, tStore, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()
	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-committed-subscription-db")
	ctx := t.Context()

	definitionKey := db.GenerateId()
	require.NoError(t, db.SaveProcessDefinition(ctx, runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("id-%d", definitionKey),
		Version:       1,
		Key:           definitionKey,
		BpmnData:      `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="committed" isExecutable="true"></bpmn:process>`,
		BpmnChecksum:  [16]byte{1},
	}))
	key := db.GenerateId()
	batch := db.NewBatch()
	require.NoError(t, batch.SaveMessageSubscription(ctx, &runtime.DefinitionMessageSubscription{
		MessageSubscriptionData: runtime.MessageSubscriptionData{
			Key:                  key,
			ElementId:            "start",
			ProcessDefinitionKey: definitionKey,
			Name:                 fmt.Sprintf("committed-%d", key),
			State:                runtime.ActivityStateActive,
			CreatedAt:            time.Now(),
		},
	}))
	require.NoError(t, batch.Flush(ctx))

	var committed storage.CommittedMessageSubscriptionReader = db
	found, err := committed.FindCommittedMessageSubscriptionByKey(ctx, key, runtime.ActivityStateActive)
	require.NoError(t, err)
	require.IsType(t, &runtime.DefinitionMessageSubscription{}, found)
	assert.Equal(t, key, found.MessageSubscription().Key)
	assert.Equal(t, definitionKey, found.MessageSubscription().ProcessDefinitionKey)
	ordinary, err := db.FindMessageSubscriptionByKey(ctx, key, runtime.ActivityStateActive)
	require.NoError(t, err)
	assert.Equal(t, ordinary, found)

	_, err = committed.FindCommittedMessageSubscriptionByKey(ctx, key, runtime.ActivityStateCompleted)
	assert.ErrorIs(t, err, storage.ErrNotFound, "it is in another state")
	_, err = committed.FindCommittedMessageSubscriptionByKey(ctx, db.GenerateId(), runtime.ActivityStateActive)
	assert.ErrorIs(t, err, storage.ErrNotFound, "it was never written")
}
