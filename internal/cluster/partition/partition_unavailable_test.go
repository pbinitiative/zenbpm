package partition

import (
	"errors"
	"fmt"
	"testing"

	"github.com/hashicorp/raft"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/rqlite/rqlite/v10/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestFailureTellsAnUnavailablePartitionFromAnUnexpectedFailure(t *testing.T) {
	for name, tt := range map[string]struct {
		err      error
		expected zenerr.ZenErrorCode
	}{
		"a store which is not open":                        {store.ErrNotOpen, zenerr.UnavailableCode},
		"a store which is not ready":                       {store.ErrNotReady, zenerr.UnavailableCode},
		"a write on a follower":                            {store.ErrNotLeader, zenerr.UnavailableCode},
		"a read behind the leader":                         {store.ErrStaleRead, zenerr.UnavailableCode},
		"a leader which lost its lead during a write":      {raft.ErrLeadershipLost, zenerr.UnavailableCode},
		"a leader handing over its lead":                   {raft.ErrLeadershipTransferInProgress, zenerr.UnavailableCode},
		"a partition which is stopping":                    {raft.ErrRaftShutdown, zenerr.UnavailableCode},
		"another partition without a leader":               {zenerr.Unavailable(errors.New("no leader available")), zenerr.UnavailableCode},
		"another partition whose leader cannot be reached": {status.Error(codes.Unavailable, "connection refused"), zenerr.UnavailableCode},
		"another partition which failed":                   {status.Error(codes.Internal, "panic"), zenerr.TechnicalErrorCode},
		"a statement which failed":                         {errors.New("UNIQUE constraint failed"), zenerr.TechnicalErrorCode},
		"a failure which only reads like one":              {errors.New("not leader"), zenerr.TechnicalErrorCode},
	} {
		t.Run(name, func(t *testing.T) {
			wrapped := fmt.Errorf("failed to complete job 42: %w", errors.Join(errors.New("flush"), tt.err))

			assert.Equal(t, tt.expected, Failure(wrapped).Code)
			assert.Equal(t, tt.expected, FailureOf(wrapped, errors.New("failed to find jobs")).Code)
			assert.Equal(t, "failed to find jobs", FailureOf(wrapped, errors.New("failed to find jobs")).Error())
		})
	}
}

// TestFailureOfAStoppedPartition shows the errors a partition which stopped
// really answers with are recognised.
func TestFailureOfAStoppedPartition(t *testing.T) {
	partition, _, _, _, _ := prepareTestSetup(t, false)
	_, err := partition.DB.ExecContext(t.Context(), "INSERT INTO missing_table(id) VALUES(1)")
	require.Error(t, err)
	assert.Equal(t, zenerr.TechnicalErrorCode, Failure(err).Code)

	require.NoError(t, partition.Stop())

	_, err = partition.DB.ExecContext(t.Context(), "INSERT INTO missing_table(id) VALUES(1)")
	require.Error(t, err)
	assert.Equal(t, zenerr.UnavailableCode, Failure(err).Code)
	_, err = partition.DB.Queries.FindJobByJobKey(t.Context(), 42)
	require.Error(t, err)
	assert.Equal(t, zenerr.UnavailableCode, Failure(err).Code)
}
