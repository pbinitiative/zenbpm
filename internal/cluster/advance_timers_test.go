package cluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAdvanceTimersChecksEveryPartitionBeforeItMovesATimer(t *testing.T) {
	refused := zenerr.Forbidden(errors.New("not in test mode"))
	var moved []uint32

	_, err := advanceTimersOnPartitions([]uint32{1, 2, 3}, func(partitionID uint32, checkOnly bool) (int64, error) {
		if !checkOnly {
			moved = append(moved, partitionID)
		}
		if partitionID == 3 {
			return 0, refused
		}
		return 1, nil
	})

	require.ErrorIs(t, err, refused)
	require.NotErrorIs(t, err, ErrTimersPartlyAdvanced)
	assert.Empty(t, moved)
}

func TestAdvanceTimersAddsUpThePartitions(t *testing.T) {
	advanced, err := advanceTimersOnPartitions([]uint32{1, 2, 3}, func(partitionID uint32, checkOnly bool) (int64, error) {
		if checkOnly {
			return 100, nil
		}
		return int64(partitionID), nil
	})

	require.NoError(t, err)
	assert.Equal(t, int64(6), advanced)
}

func TestAdvanceTimersStopsAtAPartitionWhichFailsAndSaysWhatWasMoved(t *testing.T) {
	failure := zenerr.Unavailable(errors.New("the leader is gone"))
	var moved []uint32

	_, err := advanceTimersOnPartitions([]uint32{1, 2, 3, 4}, func(partitionID uint32, checkOnly bool) (int64, error) {
		if checkOnly {
			return 0, nil
		}
		if partitionID == 3 {
			return 0, failure
		}
		moved = append(moved, partitionID)
		return 1, nil
	})

	require.ErrorIs(t, err, ErrTimersPartlyAdvanced)
	require.ErrorIs(t, err, failure)
	assert.ErrorContains(t, err, "advanced: partitions [1 2], failed: partition 3, not asked: partitions [4]")
	assert.Equal(t, []uint32{1, 2}, moved)
}

func TestAdvancePartitionTimersTellsWhyALeaderDoesNot(t *testing.T) {
	for name, tt := range map[string]struct {
		client   advanceTimersClient
		expected zenerr.ZenErrorCode
		message  string
	}{
		"it is too old to know the call": {
			client:   advanceTimersClient{err: status.Error(codes.Unimplemented, "unknown method AdvanceTimers")},
			expected: zenerr.ClusterErrorCode, message: "runs a version which cannot advance timers",
		},
		"it is out of reach": {
			client:   advanceTimersClient{err: status.Error(codes.Unavailable, "connection refused")},
			expected: zenerr.UnavailableCode, message: "connection refused",
		},
		"it does not run in test mode": {
			client:   advanceTimersClient{response: &proto.AdvanceTimersResponse{Error: zenerr.Forbidden(errors.New("no test mode")).ToProtoError()}},
			expected: zenerr.ForbiddenCode, message: "no test mode",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := advancePartitionTimers(t.Context(), tt.client, &proto.AdvanceTimersRequest{PartitionId: new(uint32(1))})

			var zerr *zenerr.ZenError
			require.ErrorAs(t, err, &zerr)
			assert.Equal(t, tt.expected, zerr.Code)
			assert.ErrorContains(t, err, tt.message)
		})
	}
}

func TestAdvanceTimersIsRefusedByANodeWhichIsNotInTestMode(t *testing.T) {
	_, err := (&ZenNode{}).AdvanceTimers(t.Context(), time.Minute, nil)

	var zerr *zenerr.ZenError
	require.ErrorAs(t, err, &zerr)
	assert.Equal(t, zenerr.ForbiddenCode, zerr.Code)
}

type advanceTimersClient struct {
	proto.ZenServiceClient
	response *proto.AdvanceTimersResponse
	err      error
}

func (c advanceTimersClient) AdvanceTimers(context.Context, *proto.AdvanceTimersRequest, ...grpc.CallOption) (*proto.AdvanceTimersResponse, error) {
	return c.response, c.err
}
