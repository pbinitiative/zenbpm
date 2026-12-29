package partition

import (
	"errors"

	"github.com/hashicorp/raft"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/rqlite/rqlite/v10/store"
)

// unavailableCauses are the errors of the partition store which say this node
// cannot serve the partition at the moment: its store is not open or not ready,
// or it does not lead the partition (any more). After raft.ErrLeadershipLost
// and raft.ErrRaftShutdown a write may have been committed all the same.
var unavailableCauses = []error{
	store.ErrNotOpen,
	store.ErrNotReady,
	store.ErrNotLeader,
	store.ErrStaleRead,
	raft.ErrNotLeader,
	raft.ErrLeadershipLost,
	raft.ErrLeadershipTransferInProgress,
	raft.ErrRaftShutdown,
}

// IsUnavailable reports whether an operation on a partition failed because a
// partition it needs, its own or another one whose leader it called, cannot
// serve at the moment. The condition passes; a write which failed with it may
// have been applied.
func IsUnavailable(err error) bool {
	for _, cause := range unavailableCauses {
		if errors.Is(err, cause) {
			return true
		}
	}
	return zenerr.IsUnavailable(err) || zenerr.IsOutOfReach(err)
}

// Failure classifies a failure of the engine or the database of a partition
// nobody expected: unavailable when a partition it needs cannot serve at the
// moment, as while it changes its leader, a technical error otherwise.
func Failure(err error) *zenerr.ZenError {
	return FailureOf(err, err)
}

// FailureOf is Failure for an err which does not carry its cause, as one kept
// from the requester.
func FailureOf(cause error, err error) *zenerr.ZenError {
	if IsUnavailable(cause) {
		return zenerr.Unavailable(err)
	}
	return zenerr.TechnicalError(err)
}
