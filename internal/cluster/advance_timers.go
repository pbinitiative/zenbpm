package cluster

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/pkg/zenflake"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrTimersPartlyAdvanced marks a failure after which the timers of some
// partitions may have been moved. Every other failure of AdvanceTimers moved
// none.
var ErrTimersPartlyAdvanced = errors.New("the timers of some partitions may have been advanced: a repeated call advances those again")

// AdvanceTimers moves the due date of every waiting timer of the cluster
// earlier by the given duration, on the leader of every partition, and returns
// how many it moved. With a process instance key it moves only the timers of
// that instance and of the instances below it, which are all on the partition
// of the key; a key naming a partition the cluster does not have is not found
// (see keyRoutingFailure). It is for tests: this node and the leaders refuse
// it unless they run in test mode (see bpmn.Engine.AdvanceTimers).
//
// The call is not idempotent, so it is not sent again after a failure, unlike
// a deployment: see advanceTimersOnPartitions.
func (node *ZenNode) AdvanceTimers(ctx context.Context, by time.Duration, processInstanceKey *int64) (int64, error) {
	if !node.testMode {
		return 0, zenerr.Forbidden(errors.New("advancing timers is for tests only and this node does not run in test mode (cluster.engine.testMode, CLUSTER_ENGINE_TEST_MODE)"))
	}
	if err := node.rejectIfRestoring(); err != nil {
		return 0, err
	}
	var partitionIDs []uint32
	if processInstanceKey != nil {
		partitionIDs = []uint32{zenflake.GetPartitionId(*processInstanceKey)}
	} else {
		var err error
		if partitionIDs, err = formedPartitionIds(node.store.ClusterState()); err != nil {
			return 0, err
		}
	}
	return advanceTimersOnPartitions(partitionIDs, func(partitionID uint32, checkOnly bool) (int64, error) {
		client, err := node.client.PartitionLeader(partitionID)
		if err != nil {
			err = fmt.Errorf("failed to get client to advance timers: %w", err)
			if processInstanceKey != nil {
				return 0, keyRoutingFailure("process instance", *processInstanceKey, err)
			}
			return 0, routingFailure(err)
		}
		return advancePartitionTimers(ctx, client, &proto.AdvanceTimersRequest{
			PartitionId:        &partitionID,
			DurationMs:         new(by.Milliseconds()),
			ProcessInstanceKey: processInstanceKey,
			CheckOnly:          &checkOnly,
		})
	})
}

// advanceTimersOnPartitions asks every partition whether it would advance its
// timers before the first one does, so that what can be known beforehand, as a
// leader which is missing or does not run in test mode, fails the call while
// nothing is moved. Then the partitions follow one by one. A failure among
// those stops there and is ErrTimersPartlyAdvanced: the partitions before it
// have moved their timers, and the one which failed may have.
func advanceTimersOnPartitions(partitionIDs []uint32, advance func(partitionID uint32, checkOnly bool) (int64, error)) (int64, error) {
	for _, partitionID := range partitionIDs {
		if _, err := advance(partitionID, true); err != nil {
			return 0, err
		}
	}
	total := int64(0)
	for i, partitionID := range partitionIDs {
		advanced, err := advance(partitionID, false)
		if err != nil {
			return 0, fmt.Errorf("%w (advanced: partitions %v, failed: partition %d, not asked: partitions %v): %w",
				ErrTimersPartlyAdvanced, partitionIDs[:i], partitionID, partitionIDs[i+1:], err)
		}
		total += advanced
	}
	return total, nil
}

func advancePartitionTimers(ctx context.Context, client proto.ZenServiceClient, request *proto.AdvanceTimersRequest) (int64, error) {
	response, err := client.AdvanceTimers(ctx, request)
	if status.Code(err) == codes.Unimplemented {
		return 0, zenerr.ClusterError(fmt.Errorf("the leader of partition %d runs a version which cannot advance timers, upgrade it first: %w", request.GetPartitionId(), err))
	}
	if err != nil {
		return 0, callFailure(ctx, fmt.Errorf("client call to advance timers of partition %d failed: %w", request.GetPartitionId(), err))
	}
	if response.Error != nil {
		return 0, zenerr.ToZenError(response.Error, fmt.Errorf("failed to advance timers of partition %d", request.GetPartitionId()))
	}
	return response.GetAdvancedTimers(), nil
}
