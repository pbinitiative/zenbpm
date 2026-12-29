package cluster

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCallFailureIsUnavailableOnlyForANodeOutOfReach(t *testing.T) {
	for name, tt := range map[string]struct {
		err      error
		expected zenerr.ZenErrorCode
	}{
		"a node out of reach":                              {status.Error(codes.Unavailable, "connection refused"), zenerr.UnavailableCode},
		"a node too slow to answer":                        {status.Error(codes.DeadlineExceeded, "context deadline exceeded"), zenerr.UnavailableCode},
		"a node which does not know a call":                {status.Error(codes.Unimplemented, "unknown method"), zenerr.TechnicalErrorCode},
		"a node which failed":                              {status.Error(codes.Internal, "panic"), zenerr.TechnicalErrorCode},
		"a failure which only reads like one out of reach": {errors.New("rpc error: code = Unavailable"), zenerr.TechnicalErrorCode},
	} {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tt.expected, callFailure(t.Context(), fmt.Errorf("call failed: %w", tt.err)).Code)
		})
	}

	gone, cancel := context.WithCancel(t.Context())
	cancel()
	assert.Equal(t, zenerr.TechnicalErrorCode, callFailure(gone, status.Error(codes.Unavailable, "connection refused")).Code, "a caller which went away is no cluster failure")
}
