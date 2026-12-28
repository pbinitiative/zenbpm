package server

import (
	"errors"
	"fmt"
	"testing"

	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/pkg/bpmn"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/stretchr/testify/assert"
)

// TestPublishMessageResponseNamesTheInstance shows the leader tells the node
// which instance the message started or reached, and no key where it did neither.
func TestPublishMessageResponseNamesTheInstance(t *testing.T) {
	for name, tt := range map[string]struct {
		result  bpmn.PublishMessageResult
		key     *int64
		outcome proto.PublishMessageOutcome
	}{
		"started": {
			result:  bpmn.PublishMessageResult{ProcessInstanceKey: 42, Outcome: bpmn.PublishMessageOutcomeStarted},
			key:     new(int64(42)),
			outcome: proto.PublishMessageOutcome_PUBLISH_MESSAGE_OUTCOME_STARTED,
		},
		"correlated": {
			result:  bpmn.PublishMessageResult{ProcessInstanceKey: 42, Outcome: bpmn.PublishMessageOutcomeCorrelated},
			key:     new(int64(42)),
			outcome: proto.PublishMessageOutcome_PUBLISH_MESSAGE_OUTCOME_CORRELATED,
		},
		"neither": {
			outcome: proto.PublishMessageOutcome_PUBLISH_MESSAGE_OUTCOME_UNSPECIFIED,
		},
	} {
		t.Run(name, func(t *testing.T) {
			response := publishMessageResponse(tt.result)

			assert.Nil(t, response.Error)
			assert.Equal(t, tt.key, response.ProcessInstanceKey)
			assert.Equal(t, tt.outcome, response.GetOutcome())
		})
	}
}

// TestAMessageWhoseSubscriptionWasTakenAwayIsNotFound shows a publisher is told
// that nothing waits for its message, whatever took the subscription away.
func TestAMessageWhoseSubscriptionWasTakenAwayIsNotFound(t *testing.T) {
	for _, cause := range []error{storage.ErrNotFound, bpmn.ErrInstanceAlreadyTerminal, bpmn.ErrProcessDefinitionArchived} {
		assert.Equal(t, zenerr.NotFoundCode, publishMessageFailure(42, fmt.Errorf("failed: %w", cause)).Code, cause)
	}
	assert.NotEqual(t, zenerr.NotFoundCode, publishMessageFailure(42, errors.New("disk full")).Code)
}
