package partition

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/hashicorp/raft"
	zenproto "github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/pkg/bpmn"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var errNodeDoesNotLead = errors.New("node does not lead")

// removalOnItsWay is the partition store as a node sees it which lost its
// leadership while it removed message subscriptions of process definitions:
// the removal reports an error and is neither made nor lost yet, and the node
// cannot read through the raft log. Everything else is the store itself.
type removalOnItsWay struct {
	*DB
	lostLeadership bool
	// onItsWay is the removal which reported an error, to be made or dropped
	onItsWay storage.Batch
}

func (s *removalOnItsWay) NewBatch() storage.Batch {
	return &heldBackRemoval{Batch: s.DB.NewBatch(), store: s}
}

func (s *removalOnItsWay) FindCommittedMessageSubscriptionByKey(ctx context.Context, key int64, state runtime.ActivityState) (runtime.MessageSubscription, error) {
	if s.lostLeadership {
		return nil, errNodeDoesNotLead
	}
	return s.DB.FindCommittedMessageSubscriptionByKey(ctx, key, state)
}

type heldBackRemoval struct {
	storage.Batch
	store          *removalOnItsWay
	removes, saves bool
}

func (b *heldBackRemoval) DeleteProcessDefinitionsMessageSubscriptions(ctx context.Context, definitionKeys []int64) error {
	b.removes = true
	return b.Batch.DeleteProcessDefinitionsMessageSubscriptions(ctx, definitionKeys)
}

func (b *heldBackRemoval) SaveMessageSubscription(ctx context.Context, subscription runtime.MessageSubscription) error {
	b.saves = true
	return b.Batch.SaveMessageSubscription(ctx, subscription)
}

func (b *heldBackRemoval) Flush(ctx context.Context) error {
	if b.store.lostLeadership && b.removes && !b.saves {
		b.store.onItsWay = b.Batch
		return raft.ErrLeadershipLost
	}
	return b.Batch.Flush(ctx)
}

func messageStartProcessXML(processID string, messageName string) []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="defs-%[1]s">
  <bpmn:message id="msg-%[1]s" name="%[2]s" />
  <bpmn:process id="%[1]s" isExecutable="true">
    <bpmn:startEvent id="start">
      <bpmn:outgoing>to-end</bpmn:outgoing>
      <bpmn:messageEventDefinition messageRef="msg-%[1]s" />
    </bpmn:startEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>to-end</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="to-end" sourceRef="start" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`, processID, messageName))
}

// A new version takes a message name over from the previous one, and the
// removal of the previous subscription reports an error with its outcome
// open: the node lost its leadership. It cannot tell what became of the
// removal, so it tries to put the subscription back, and the store refuses
// that while the subscription is still there, by the pointer of the message
// name. Nothing is changed then. If the removal lands after all, the message
// starts nothing until the deployment is repeated, which registers the new
// version; if it is lost, the previous version goes on being started, and the
// repeated deployment hands over as any other does.
//
// The node of this test leads its partition all along. What a node which lost
// its leadership sees is put on: the removal is held back and the read through
// the raft log fails. The pointer check asks the partition which holds the
// subscription whether it is active, which the test server answers from the
// store.
func TestPutBackOfASubscriptionWhoseRemovalIsOnItsWay(t *testing.T) {
	for name, removalLands := range map[string]bool{
		"the removal lands after all": true,
		"the removal is lost":         false,
	} {
		t.Run(name, func(t *testing.T) {
			partition, conf, clientMgr, tStore, server := prepareTestSetup(t, false)
			defer func() { require.NoError(t, partition.Stop()) }()
			db := newTestDB(t, partition, conf, clientMgr, tStore, "test-put-back-db")
			ctx := t.Context()
			server.FindActiveMessageHandler = func(req *zenproto.FindActiveMessageRequest) (*zenproto.FindActiveMessageResponse, error) {
				subscription, err := db.FindMessageSubscriptionByKey(ctx, req.GetMessageSubscriptionKey(), runtime.ActivityStateActive)
				if errors.Is(err, storage.ErrNotFound) {
					return nil, status.Error(codes.NotFound, err.Error())
				}
				if err != nil {
					return nil, err
				}
				return &zenproto.FindActiveMessageResponse{Key: new(subscription.MessageSubscription().Key)}, nil
			}

			store := &removalOnItsWay{DB: db}
			engine := bpmn.NewEngine(bpmn.EngineWithStorage(store))
			defer engine.Stop()
			processID := fmt.Sprintf("handed-over-%d", db.GenerateId())
			message := "start-" + processID
			xml := messageStartProcessXML(processID, message)
			holderOf := func() (runtime.MessageSubscription, error) {
				return db.FindMessageSubscriptionByName(ctx, message, nil, runtime.ActivityStateActive)
			}

			previousKey, newKey := db.GenerateId(), db.GenerateId()
			_, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, previousKey, 1)
			require.NoError(t, err)
			previous, err := holderOf()
			require.NoError(t, err)
			require.Equal(t, previousKey, previous.MessageSubscription().ProcessDefinitionKey)
			pointer, err := db.FindActiveMessageSubscriptionPointer(ctx, message, "")
			require.NoError(t, err)
			require.Equal(t, previous.MessageSubscription().Key, pointer.MessageSubscriptionKey)

			// the node loses its leadership while it removes the subscription
			store.lostLeadership = true
			_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, newKey, 2)
			require.ErrorIs(t, err, raft.ErrLeadershipLost)
			require.ErrorContains(t, err, "failed to retire the message subscriptions of the older versions of process "+processID)
			require.ErrorContains(t, err, "are not put back")
			require.ErrorIs(t, err, errNodeDoesNotLead, "the error tells that the store did not say what became of the removal")
			require.ErrorContains(t, err, "has already active subscription for this correlationKey", "the pointer of the message name refuses the subscription which is still there")
			require.NotNil(t, store.onItsWay)

			// nothing was changed: the previous version is started still
			held, err := holderOf()
			require.NoError(t, err)
			assert.Equal(t, previous.MessageSubscription().Key, held.MessageSubscription().Key)
			pointer, err = db.FindActiveMessageSubscriptionPointer(ctx, message, "")
			require.NoError(t, err)
			assert.Equal(t, previous.MessageSubscription().Key, pointer.MessageSubscriptionKey)

			if removalLands {
				require.NoError(t, store.onItsWay.Flush(ctx))
				_, err = holderOf()
				require.ErrorIs(t, err, storage.ErrNotFound, "the message starts nothing until the deployment is repeated")
				_, err = db.FindActiveMessageSubscriptionPointer(ctx, message, "")
				require.ErrorIs(t, err, storage.ErrNotFound)
			}
			store.lostLeadership, store.onItsWay = false, nil

			// repeated, the deployment registers the new version
			_, err = engine.DeployProcessDefinitionWithSubscriptions(ctx, xml, newKey, 2)
			require.NoError(t, err)
			registered, err := holderOf()
			require.NoError(t, err)
			assert.Equal(t, newKey, registered.MessageSubscription().ProcessDefinitionKey)
			pointer, err = db.FindActiveMessageSubscriptionPointer(ctx, message, "")
			require.NoError(t, err)
			assert.Equal(t, registered.MessageSubscription().Key, pointer.MessageSubscriptionKey)
			_, err = db.FindMessageSubscriptionByKey(ctx, previous.MessageSubscription().Key, runtime.ActivityStateActive)
			assert.ErrorIs(t, err, storage.ErrNotFound, "the subscription of the previous version is retired")
		})
	}
}
