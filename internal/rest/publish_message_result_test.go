package rest

import (
	"encoding/json"
	"testing"

	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPublishMessageResultBody pins the body a published message is answered
// with. The empty response is also the one of a leader of an earlier version.
func TestPublishMessageResultBody(t *testing.T) {
	for name, tt := range map[string]struct {
		response *proto.PublishMessageResponse
		expected string
	}{
		"started": {
			response: &proto.PublishMessageResponse{
				ProcessInstanceKey: new(int64(42)),
				Outcome:            proto.PublishMessageOutcome_PUBLISH_MESSAGE_OUTCOME_STARTED.Enum(),
			},
			expected: `{"processInstanceKey":42,"outcome":"started"}`,
		},
		"correlated": {
			response: &proto.PublishMessageResponse{
				ProcessInstanceKey: new(int64(42)),
				Outcome:            proto.PublishMessageOutcome_PUBLISH_MESSAGE_OUTCOME_CORRELATED.Enum(),
			},
			expected: `{"processInstanceKey":42,"outcome":"correlated"}`,
		},
		"neither": {
			response: &proto.PublishMessageResponse{},
			expected: `{}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			body, err := json.Marshal(toPublishMessageResult(tt.response))
			require.NoError(t, err)
			assert.JSONEq(t, tt.expected, string(body))
		})
	}
}
