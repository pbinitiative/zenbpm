package cluster

import (
	"errors"
	"fmt"
	"testing"

	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/stretchr/testify/assert"
)

// TestKeyRoutingFailureIsNotFoundOnlyForAnAbsentPartition shows a key whose
// partition the cluster does not have is not found, with the partition it
// names, while a partition no node serves at the moment is unavailable, and a
// failure which is neither stays a cluster error.
func TestKeyRoutingFailureIsNotFoundOnlyForAnAbsentPartition(t *testing.T) {
	absent := fmt.Errorf("failed to get client: %w", fmt.Errorf("failed to get leader address for cluster client: %w: partition 0", zenerr.ErrPartitionAbsent))
	failure := keyRoutingFailure("job", 1, absent)
	assert.Equal(t, zenerr.NotFoundCode, failure.Code, "a key of an absent partition can never name a job")
	assert.Equal(t, "job 1 not found: its key names partition 0, which the cluster does not have", failure.Error())

	leaderless := fmt.Errorf("failed to get client: %w", zenerr.Unavailable(errors.New("no leader available")))
	assert.Equal(t, zenerr.UnavailableCode, keyRoutingFailure("job", 4096, leaderless).Code, "a partition without a leader at the moment is unavailable")
	assert.Equal(t, "failed to get client: no leader available", keyRoutingFailure("job", 4096, leaderless).Error())

	unexpected := errors.New("failed to get client: malformed address")
	assert.Equal(t, zenerr.ClusterErrorCode, keyRoutingFailure("job", 4096, unexpected).Code, "a failure which does not pass by itself is not unavailability")
}
