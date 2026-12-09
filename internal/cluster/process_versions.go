package cluster

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	protoc "github.com/pbinitiative/zenbpm/internal/cluster/command/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/state"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"golang.org/x/sync/errgroup"
)

// DeleteProcessDefinition deletes the BPMN process the definition with the key
// belongs to: every version of it a partition holds, on every partition (see
// bpmn.Engine.DeleteProcessDefinition). Only a process none of whose versions
// has a process instance left, in whatever state, is deleted (see
// deleteProcessVersions for the steps).
//
// The versions are read from the partitions first (processVersions); a version
// deployed after that read is not deleted, and a partition which a cluster
// restore replaced after it refuses the deletion as unavailable. A deletion
// whose outcome is unknown can be sent again; a partition which does not hold a version any more has
// nothing to delete, and a key no partition holds is not found.
func (node *ZenNode) DeleteProcessDefinition(ctx context.Context, key int64) error {
	process, err := node.processVersions(ctx, key)
	if err != nil {
		return err
	}
	return deleteProcessVersions(ctx, process, node.deleteProcessVersionOnPartitions(process), node.forgetProcessVersions)
}

// ArchiveProcessDefinition archives the BPMN process the definition with the
// key belongs to: every version of it a partition holds, on every partition
// (see bpmn.Engine.ArchiveProcessDefinition). No new instance starts from the
// process any more, and the instances of its versions are cancelled (see
// archiveProcessVersions for the steps).
//
// The versions are read from the partitions first (processVersions); a version
// deployed after that read is not archived, and a partition which a cluster
// restore replaced after it refuses the archival as unavailable. A key no
// partition holds is not found.
func (node *ZenNode) ArchiveProcessDefinition(ctx context.Context, key int64) error {
	process, err := node.processVersions(ctx, key)
	if err != nil {
		return err
	}
	return archiveProcessVersions(ctx, process.versions, time.Now().UnixMilli(), node.archiveProcessVersionOnPartitions(process))
}

// processVersionsRead is what processVersions read of a process.
type processVersionsRead struct {
	processID string
	// versions are the versions of the process, oldest first
	versions []observedProcessDefinition
	// restoreID and restoreEpoch identify the restore operation the cluster
	// state recorded before the partitions were read; empty and zero for a
	// cluster that was never restored.
	restoreID    string
	restoreEpoch uint64
}

// observeVersions reads the query on the leader of every partition and merges
// what they answer.
type observeVersions func(ctx context.Context, query processVersionsQuery) ([]observedProcessDefinition, error)

// processVersions reads the versions of the process the definition with the
// key belongs to which a partition holds, from the leader of every partition,
// like a deployment observes a process (readProcessVersions).
func (node *ZenNode) processVersions(ctx context.Context, key int64) (processVersionsRead, error) {
	if err := node.rejectIfRestoring(); err != nil {
		return processVersionsRead{}, err
	}
	// the restore generation is read before the partitions, like a deployment does
	clusterState := node.store.ClusterState()
	process, err := readProcessVersions(ctx, key, node.observeProcessDefinitionOnPartitions)
	if err != nil {
		return processVersionsRead{}, err
	}
	process.restoreID, process.restoreEpoch = clusterState.Restore.ID, clusterState.Restore.Epoch
	return process, nil
}

// readProcessVersions reads the versions of the process the definition with
// the key belongs to, oldest first. A key no partition holds is not found.
//
// It resolves the process id of the key first, and then reads the versions by
// the process id: a partition which does not hold the key may still hold other
// versions of the process. A leader of an earlier binary does not know the key
// in the request, and lists the versions of every process instead: the
// versions of another process are dropped.
func readProcessVersions(ctx context.Context, key int64, observe observeVersions) (processVersionsRead, error) {
	byKey, err := observe(ctx, processVersionsQuery{definitionKey: key, allVersions: true})
	if err != nil {
		return processVersionsRead{}, err
	}
	var process processVersionsRead
	for _, version := range byKey {
		if version.key == key {
			process.processID = version.processID
		}
	}
	if process.processID == "" {
		return processVersionsRead{}, processDefinitionNotFound(key)
	}
	versions, err := observe(ctx, processVersionsQuery{processID: process.processID, allVersions: true})
	if err != nil {
		return processVersionsRead{}, err
	}
	versions = slices.DeleteFunc(versions, func(version observedProcessDefinition) bool {
		return version.processID != process.processID
	})
	if !slices.ContainsFunc(versions, func(version observedProcessDefinition) bool { return version.key == key }) {
		// deleted since the key was resolved
		return processVersionsRead{}, processDefinitionNotFound(key)
	}
	process.versions = versionsOldestFirst(versions)
	return process, nil
}

func processDefinitionNotFound(key int64) error {
	return zenerr.NotFound(fmt.Errorf("process definition with key %d not found", key))
}

// versionsOldestFirst orders the versions by version, and two partitions
// holding different definitions at the same version by key, like
// latestObservedProcessDefinition tells them apart.
func versionsOldestFirst(versions []observedProcessDefinition) []observedProcessDefinition {
	return slices.SortedFunc(slices.Values(versions), func(a, b observedProcessDefinition) int {
		return cmp.Or(cmp.Compare(a.version, b.version), cmp.Compare(a.key, b.key))
	})
}

// observeProcessDefinitionOnPartitions reads the query on the leader of every
// partition and merges what they answer (mergeObservedProcessDefinitions).
func (node *ZenNode) observeProcessDefinitionOnPartitions(ctx context.Context, query processVersionsQuery) ([]observedProcessDefinition, error) {
	partitionIDs, err := formedPartitionIds(node.store.ClusterState())
	if err != nil {
		return nil, err
	}
	perPartition := make([][]observedProcessDefinition, len(partitionIDs))
	group, groupCtx := errgroup.WithContext(ctx)
	for i, partitionID := range partitionIDs {
		group.Go(func() error {
			observed, err := node.observeProcessDefinitionOnPartition(groupCtx, partitionID, query)
			perPartition[i] = observed
			return err
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	return mergeObservedProcessDefinitions(perPartition), nil
}

// deleteVersion deletes one version on every partition; with checkOnly it
// only checks that it could be deleted.
type deleteVersion func(ctx context.Context, key int64, checkOnly bool) error

// forgetVersions has the cluster drop the versions of the process from its
// allocation registry.
type forgetVersions func(ctx context.Context, process processVersionsRead) error

// deleteProcessVersions deletes the versions of the process in three steps.
//
//  1. Every partition is asked whether it has an instance of a version, and
//     the deletion is refused with a conflict if one has, so that the process
//     is not deleted on some partitions only.
//  2. The cluster forgets the versions in its allocation registry, so that a
//     later deployment of their content is a new version, and their version
//     tags are free again. The registry keeps their keys, so that no
//     deployment brings them back, also one which read a partition still
//     holding them; a version a deletion cut short leaves on a partition stays
//     there until the deletion is sent again, and where it is the archived
//     latest version, its content is still refused as that of an archived
//     version (processDefinitionDeployer.deployOnce).
//  3. The versions are deleted one after another, oldest first, so that none
//     of them takes over the start events of a newer version deleted before
//     it.
//
// A deployment of the process which runs during the deletion, and was
// allocated a version before step 2, does not deploy it again after step 3: a
// partition refuses the key of a definition it deleted, in the write itself
// (bpmn.ErrProcessDefinitionDeleted), and the deployment is allocated again,
// as a new version of the process.
func deleteProcessVersions(ctx context.Context, process processVersionsRead, deleteVersion deleteVersion, forget forgetVersions) error {
	for _, checkOnly := range []bool{true, false} {
		if !checkOnly {
			if err := forget(ctx, process); err != nil {
				return err
			}
		}
		for _, version := range process.versions {
			if err := deleteVersion(ctx, version.key, checkOnly); err != nil {
				return err
			}
		}
	}
	return nil
}

// deleteProcessVersionOnPartitions deletes a version of the process on every
// partition; with checkOnly it only checks that it could be deleted. A
// partition which a restore replaced since the versions were read refuses it
// (deleteVersionRequest).
func (node *ZenNode) deleteProcessVersionOnPartitions(process processVersionsRead) deleteVersion {
	return func(ctx context.Context, key int64, checkOnly bool) error {
		return node.changeProcessDefinitionOnPartitions(ctx, key, func(ctx context.Context, client proto.ZenServiceClient, partitionID uint32) (*proto.ErrorResult, error) {
			resp, err := client.DeleteProcessDefinition(ctx, deleteVersionRequest(process, partitionID, key, checkOnly))
			return resp.GetError(), err
		})
	}
}

// deleteVersionRequest is the deletion of the version with the key on the
// partition, fenced by the restore generation the versions of the process
// were read in.
func deleteVersionRequest(process processVersionsRead, partitionID uint32, key int64, checkOnly bool) *proto.DeleteProcessDefinitionRequest {
	return &proto.DeleteProcessDefinitionRequest{
		PartitionId:        new(partitionID),
		Key:                new(key),
		CheckOnly:          new(checkOnly),
		RestoreOperationId: new(process.restoreID),
		RestoreEpoch:       new(process.restoreEpoch),
	}
}

// forgetProcessVersions has the cluster drop the versions of the process from
// its allocation registry (state.Cluster.ForgetProcessDefinitionVersions). It
// is sent only once every node of the cluster runs a binary which knows the
// command (state.ProtocolVersionProcessDefinitionDeletion): a cluster leader
// of an earlier binary would commit it, and its replicas would refuse what
// the others apply.
func (node *ZenNode) forgetProcessVersions(ctx context.Context, process processVersionsRead) error {
	clusterState := node.store.ClusterState()
	members := slices.Sorted(maps.Keys(clusterState.Nodes))
	if err := clusterState.RequireProtocolVersion(members, state.ProtocolVersionProcessDefinitionDeletion); err != nil {
		var member *state.MemberProtocolVersionError
		if errors.As(err, &member) && member.Unannounced() {
			return zenerr.Unavailable(fmt.Errorf("process %s is not deleted: %w", process.processID, err))
		}
		return zenerr.ClusterError(fmt.Errorf("process %s is not deleted: %w", process.processID, err))
	}
	_, err := node.applyProcessDefinitionAllocation(ctx, forgetCommand(process))
	return err
}

// forgetCommand is the command which has the cluster forget the versions of
// the process, fenced by the restore generation they were read in.
func forgetCommand(process processVersionsRead) *protoc.ProcessDefinitionAllocation {
	deletedKeys := make([]int64, 0, len(process.versions))
	var latestDeletedVersion int32
	for _, version := range process.versions {
		deletedKeys = append(deletedKeys, version.key)
		latestDeletedVersion = max(latestDeletedVersion, version.version)
	}
	return &protoc.ProcessDefinitionAllocation{
		Action:               protoc.ProcessDefinitionAllocation_ACTION_FORGET.Enum(),
		ProcessId:            new(process.processID),
		DeletedKeys:          deletedKeys,
		LatestDeletedVersion: new(latestDeletedVersion),
		RestoreOperationId:   new(process.restoreID),
		RestoreEpoch:         new(process.restoreEpoch),
	}
}

// archiveVersion archives one version on every partition at archivedAt; with
// markOnly it only marks it archived. It returns the earliest moment of
// archival a partition keeps.
type archiveVersion func(ctx context.Context, key int64, archivedAt int64, markOnly bool) (int64, error)

// archiveProcessVersions archives the versions of the process in two passes,
// oldest first.
//
//  1. Every version is marked archived on every partition, which retires its
//     start events (bpmn.Engine.MarkProcessDefinitionArchived). Once the pass
//     is done, no version of the process starts an instance.
//  2. Every version is archived fully: the start events are handed over where
//     a version which is not archived is left, and the instances are
//     cancelled. A version which fails, as one with an instance which cannot
//     be cancelled, does not stop the versions after it: their failures are
//     returned together once every version was tried, or once the request
//     ended.
//
// An archival cut short, by the request or a failure, leaves no marked version
// starting instances; sending it again cancels the instances it did not.
// Oldest first, no version takes over the start events of a newer one.
//
// A version is archived at the moment a partition holds it archived at, or at
// now where none does, so that an archival sent again keeps the moments of the
// first one. Every partition keeps the earliest moment it is sent, and where
// one keeps an earlier moment than it is sent, the earlier one is sent to
// every partition (archiveVersionAtAgreedMoment).
func archiveProcessVersions(ctx context.Context, versions []observedProcessDefinition, now int64, archive archiveVersion) error {
	archivedAt := make([]int64, len(versions))
	for i, version := range versions {
		archivedAt[i] = now
		if version.archivedAt != 0 {
			archivedAt[i] = min(version.archivedAt, now)
		}
		var err error
		archivedAt[i], err = archiveVersionAtAgreedMoment(ctx, version.key, archivedAt[i], true, archive)
		if err != nil {
			return err
		}
	}
	var failures []error
	for i, version := range versions {
		if _, err := archiveVersionAtAgreedMoment(ctx, version.key, archivedAt[i], false, archive); err != nil {
			failures = append(failures, err)
			if ctx.Err() != nil {
				break
			}
		}
	}
	return errors.Join(failures...)
}

// archiveVersionAtAgreedMoment archives the version at archivedAt, and again at
// an earlier moment a partition answers it keeps, until every partition keeps
// the same one, which it returns.
func archiveVersionAtAgreedMoment(ctx context.Context, key int64, archivedAt int64, markOnly bool, archive archiveVersion) (int64, error) {
	for {
		earliest, err := archive(ctx, key, archivedAt, markOnly)
		if err != nil {
			return 0, err
		}
		if earliest >= archivedAt {
			return archivedAt, nil
		}
		archivedAt = earliest
	}
}

// archiveProcessVersionOnPartitions archives a version of the process on
// every partition at archivedAt, or only marks it archived with markOnly, and
// returns the earliest moment a partition keeps. A partition which a restore
// replaced since the versions were read refuses it (archiveVersionRequest).
func (node *ZenNode) archiveProcessVersionOnPartitions(process processVersionsRead) archiveVersion {
	return func(ctx context.Context, key int64, archivedAt int64, markOnly bool) (int64, error) {
		archival := versionArchival{key: key, archivedAt: archivedAt, markOnly: markOnly}
		var mu sync.Mutex
		earliest := archivedAt
		err := node.changeProcessDefinitionOnPartitions(ctx, key, func(ctx context.Context, client proto.ZenServiceClient, partitionID uint32) (*proto.ErrorResult, error) {
			resp, err := client.ArchiveProcessDefinition(ctx, archiveVersionRequest(process, partitionID, archival))
			if err == nil && resp.GetError() == nil && resp.ArchivedAt != nil {
				mu.Lock()
				earliest = min(earliest, resp.GetArchivedAt())
				mu.Unlock()
			}
			return resp.GetError(), err
		})
		return earliest, err
	}
}

// versionArchival is the archival of the version with the key at archivedAt;
// with markOnly it only marks the version archived.
type versionArchival struct {
	key        int64
	archivedAt int64
	markOnly   bool
}

// archiveVersionRequest is the archival on the partition, fenced by the
// restore generation the versions of the process were read in.
func archiveVersionRequest(process processVersionsRead, partitionID uint32, archival versionArchival) *proto.ArchiveProcessDefinitionRequest {
	return &proto.ArchiveProcessDefinitionRequest{
		PartitionId:        new(partitionID),
		Key:                new(archival.key),
		ArchivedAt:         new(archival.archivedAt),
		MarkOnly:           new(archival.markOnly),
		RestoreOperationId: new(process.restoreID),
		RestoreEpoch:       new(process.restoreEpoch),
	}
}
