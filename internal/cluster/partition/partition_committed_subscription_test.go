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
// does on a node which leads its partition, as the one of this test does, and
// it answers through the raft log: the read is an entry of its own, so it comes
// after every write the log holds, also one which is not committed yet.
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
	indexBefore, err := db.Store.CommitIndex()
	require.NoError(t, err)
	found, err := committed.FindCommittedMessageSubscriptionByKey(ctx, key, runtime.ActivityStateActive)
	require.NoError(t, err)
	indexAfter, err := db.Store.CommitIndex()
	require.NoError(t, err)
	assert.Greater(t, indexAfter, indexBefore, "the read went through the raft log")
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

	// A read which is asked while writes are on their way is answered after
	// those the log took before it: once a write has returned, the read which
	// follows finds it, however many others are in flight.
	const writers = 8
	keys := make(chan int64, writers)
	for range writers {
		go func() {
			written := db.GenerateId()
			concurrent := db.NewBatch()
			err := concurrent.SaveMessageSubscription(ctx, &runtime.DefinitionMessageSubscription{
				MessageSubscriptionData: runtime.MessageSubscriptionData{
					Key:                  written,
					ElementId:            "start",
					ProcessDefinitionKey: definitionKey,
					Name:                 fmt.Sprintf("committed-%d", written),
					State:                runtime.ActivityStateActive,
					CreatedAt:            time.Now(),
				},
			})
			if err == nil {
				err = concurrent.Flush(ctx)
			}
			if !assert.NoError(t, err) {
				written = 0
			}
			keys <- written
		}()
	}
	for range writers {
		written := <-keys
		if written == 0 {
			continue
		}
		found, err := committed.FindCommittedMessageSubscriptionByKey(ctx, written, runtime.ActivityStateActive)
		require.NoError(t, err)
		assert.Equal(t, written, found.MessageSubscription().Key)
	}
}
