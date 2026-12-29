package cluster

import (
	"context"
	"errors"
	"fmt"
	"testing"

	protoc "github.com/pbinitiative/zenbpm/internal/cluster/command/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The versions of a process are archived and deleted oldest first, so that
// none takes over the start events of a newer one handled before it.
func TestVersionsOldestFirst(t *testing.T) {
	sorted := versionsOldestFirst([]observedProcessDefinition{
		{key: 30, version: 3},
		{key: 12, version: 1},
		{key: 25, version: 2},
		{key: 11, version: 1},
	})
	assert.Equal(t, []int64{11, 12, 25, 30}, versionKeys(sorted))
	assert.Empty(t, versionsOldestFirst(nil))
}

func TestMergeObservedProcessDefinitionsKeepsTheEarliestArchival(t *testing.T) {
	merged := mergeObservedProcessDefinitions([][]observedProcessDefinition{
		{{key: 1, version: 1}},
		{{key: 1, version: 1, archived: true, archivedAt: 300}},
		{{key: 1, version: 1, archived: true, archivedAt: 200}},
	})
	require.Len(t, merged, 1)
	assert.True(t, merged[0].archived)
	assert.Equal(t, int64(200), merged[0].archivedAt)
}

// A partition which does not hold the key still holds other versions of the
// process: they are read by the process id the key resolves to.
func TestProcessVersionsAreReadByTheProcessOfTheKey(t *testing.T) {
	observe := fakeObservation{
		byKey:     []observedProcessDefinition{{processID: "order", key: 20, version: 2}},
		byProcess: []observedProcessDefinition{{processID: "order", key: 20, version: 2}, {processID: "order", key: 10, version: 1}},
	}
	process, err := readProcessVersions(context.Background(), 20, observe.versions)
	require.NoError(t, err)
	assert.Equal(t, "order", process.processID)
	assert.Equal(t, []int64{10, 20}, versionKeys(process.versions))
}

// A leader of an earlier binary ignores the key and lists every process: only
// the versions of the process of the key are archived or deleted.
func TestProcessVersionsDropOtherProcesses(t *testing.T) {
	everyProcess := []observedProcessDefinition{
		{processID: "invoice", key: 5, version: 1},
		{processID: "order", key: 10, version: 1},
		{processID: "order", key: 20, version: 2},
	}
	observe := fakeObservation{byKey: everyProcess, byProcess: everyProcess}
	process, err := readProcessVersions(context.Background(), 20, observe.versions)
	require.NoError(t, err)
	assert.Equal(t, []int64{10, 20}, versionKeys(process.versions))
}

func TestProcessVersionsOfAKeyNoPartitionHoldsAreNotFound(t *testing.T) {
	observe := fakeObservation{byKey: []observedProcessDefinition{{processID: "invoice", key: 5, version: 1}}}
	_, err := readProcessVersions(context.Background(), 20, observe.versions)
	assertNotFound(t, err)

	// deleted between the two reads
	observe = fakeObservation{
		byKey:     []observedProcessDefinition{{processID: "order", key: 20, version: 2}},
		byProcess: []observedProcessDefinition{{processID: "order", key: 10, version: 1}},
	}
	_, err = readProcessVersions(context.Background(), 20, observe.versions)
	assertNotFound(t, err)
}

// Every version is marked archived before the instances of any is cancelled,
// so that an archival cut short leaves no version starting instances.
func TestArchiveMarksEveryVersionBeforeItCancelsInstances(t *testing.T) {
	partitions := &fakeArchivingPartitions{}
	versions := []observedProcessDefinition{{key: 10, version: 1}, {key: 20, version: 2}, {key: 30, version: 3}}
	require.NoError(t, archiveProcessVersions(context.Background(), versions, 500, partitions.archive))
	assert.Equal(t, []string{"mark 10", "mark 20", "mark 30", "archive 10", "archive 20", "archive 30"}, partitions.calls)
}

func TestAnArchivalCutShortLeavesEveryVersionMarked(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	partitions := &fakeArchivingPartitions{cutShortAt: 10, cancel: cancel}
	versions := []observedProcessDefinition{{key: 10, version: 1}, {key: 20, version: 2}}
	err := archiveProcessVersions(ctx, versions, 500, partitions.archive)
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, []string{"mark 10", "mark 20", "archive 10"}, partitions.calls, "the newest version is marked before the request ends")
}

// A version whose instances are not all cancelled does not stop the
// cancellation of the instances of the versions after it.
func TestAVersionWhoseInstancesAreNotCancelledDoesNotStopTheOthers(t *testing.T) {
	partitions := &fakeArchivingPartitions{failFullArchiveOf: 10}
	versions := []observedProcessDefinition{{key: 10, version: 1}, {key: 20, version: 2}}
	err := archiveProcessVersions(context.Background(), versions, 500, partitions.archive)
	require.ErrorIs(t, err, errInstancesNotCancelled)
	assert.Equal(t, []string{"mark 10", "mark 20", "archive 10", "archive 20"}, partitions.calls)
}

// An archival sent again keeps the moment each version was archived at; a
// version no partition holds archived takes now.
func TestAnArchivalSentAgainKeepsTheMomentsOfTheFirst(t *testing.T) {
	partitions := &fakeArchivingPartitions{}
	versions := []observedProcessDefinition{{key: 10, version: 1, archived: true, archivedAt: 100}, {key: 20, version: 2}}
	require.NoError(t, archiveProcessVersions(context.Background(), versions, 500, partitions.archive))
	assert.Equal(t, map[int64][]int64{10: {100, 100}, 20: {500, 500}}, partitions.sentAt)
}

// A partition which keeps an earlier moment than it is sent, as one an
// archival before reached, has the earlier moment sent to every partition.
func TestAPartitionKeepingAnEarlierMomentHasItSentToEveryPartition(t *testing.T) {
	partitions := &fakeArchivingPartitions{keptAt: map[int64]int64{10: 300}}
	versions := []observedProcessDefinition{{key: 10, version: 1}}
	require.NoError(t, archiveProcessVersions(context.Background(), versions, 500, partitions.archive))
	assert.Equal(t, map[int64][]int64{10: {500, 300, 300}}, partitions.sentAt, "the mark is sent again at 300, and the full archival at it")
}

// A deletion checks every version first, then has the registry forget them,
// and only then deletes them, oldest first.
func TestDeleteChecksEveryVersionThenForgetsThemThenDeletes(t *testing.T) {
	partitions := &fakeDeletingPartitions{}
	process := processVersionsRead{processID: "order", versions: []observedProcessDefinition{{key: 10, version: 1}, {key: 20, version: 2}}}
	require.NoError(t, deleteProcessVersions(context.Background(), process, partitions.delete, partitions.forget))
	assert.Equal(t, []string{"check 10", "check 20", "forget order", "delete 10", "delete 20"}, partitions.calls)
}

func TestADeletionRefusedByItsCheckForgetsAndDeletesNothing(t *testing.T) {
	partitions := &fakeDeletingPartitions{inUse: 20}
	process := processVersionsRead{processID: "order", versions: []observedProcessDefinition{{key: 10, version: 1}, {key: 20, version: 2}}}
	err := deleteProcessVersions(context.Background(), process, partitions.delete, partitions.forget)
	assert.True(t, zenerr.IsConflict(err), "%v", err)
	assert.Equal(t, []string{"check 10", "check 20"}, partitions.calls)
}

func TestADeletionTheRegistryDoesNotForgetDeletesNothing(t *testing.T) {
	partitions := &fakeDeletingPartitions{forgetErr: zenerr.ClusterError(errors.New("cluster member n2 runs protocol version 1, 2 is required"))}
	process := processVersionsRead{processID: "order", versions: []observedProcessDefinition{{key: 10, version: 1}}}
	err := deleteProcessVersions(context.Background(), process, partitions.delete, partitions.forget)
	require.Error(t, err)
	assert.Equal(t, []string{"check 10", "forget order"}, partitions.calls)
}

// The registry forgets the keys of every version and keeps the version of the
// latest one, fenced by the restore generation the versions were read in.
func TestTheForgetCommandCarriesTheDeletedKeysAndTheLatestVersion(t *testing.T) {
	process := processVersionsRead{
		processID:    "order",
		versions:     []observedProcessDefinition{{key: 10, version: 1}, {key: 30, version: 3}},
		restoreID:    "restore-1",
		restoreEpoch: 2,
	}
	command := forgetCommand(process)
	assert.Equal(t, protoc.ProcessDefinitionAllocation_ACTION_FORGET, command.GetAction())
	assert.Equal(t, "order", command.GetProcessId())
	assert.Equal(t, []int64{10, 30}, command.GetDeletedKeys())
	assert.Equal(t, int32(3), command.GetLatestDeletedVersion())
	assert.Equal(t, "restore-1", command.GetRestoreOperationId())
	assert.Equal(t, uint64(2), command.GetRestoreEpoch())
}

// Every request to a partition carries the restore generation the versions
// of the process were read in, which a partition replaced by a restore since
// refuses.
func TestPartitionRequestsCarryTheRestoreGenerationOfTheRead(t *testing.T) {
	process := processVersionsRead{processID: "order", restoreID: "restore-1", restoreEpoch: 2}

	deletion := deleteVersionRequest(process, 3, 10, true)
	assert.Equal(t, []any{uint32(3), int64(10), true, "restore-1", uint64(2)},
		[]any{deletion.GetPartitionId(), deletion.GetKey(), deletion.GetCheckOnly(), deletion.GetRestoreOperationId(), deletion.GetRestoreEpoch()})

	archival := archiveVersionRequest(process, 3, versionArchival{key: 10, archivedAt: 500, markOnly: true})
	assert.Equal(t, []any{uint32(3), int64(10), int64(500), true, "restore-1", uint64(2)},
		[]any{archival.GetPartitionId(), archival.GetKey(), archival.GetArchivedAt(), archival.GetMarkOnly(), archival.GetRestoreOperationId(), archival.GetRestoreEpoch()})
}

func assertNotFound(t *testing.T, err error) {
	t.Helper()
	var zerr *zenerr.ZenError
	require.ErrorAs(t, err, &zerr)
	assert.Equal(t, zenerr.NotFoundCode, zerr.Code)
}

func versionKeys(versions []observedProcessDefinition) []int64 {
	keys := make([]int64, 0, len(versions))
	for _, version := range versions {
		keys = append(keys, version.key)
	}
	return keys
}

// fakeObservation answers the read by key with byKey and the read by process
// id with byProcess, as the partitions merged answer them.
type fakeObservation struct {
	byKey     []observedProcessDefinition
	byProcess []observedProcessDefinition
}

func (o fakeObservation) versions(_ context.Context, query processVersionsQuery) ([]observedProcessDefinition, error) {
	if query.definitionKey != 0 {
		return o.byKey, nil
	}
	return o.byProcess, nil
}

var errInstancesNotCancelled = errors.New("1 instances of archived process definition 10 are not cancelled")

// fakeArchivingPartitions records the archivals the cluster sends. keptAt is
// the moment the partitions keep a version archived at before. The full
// archival of failFullArchiveOf leaves an instance which is not cancelled, and
// the request ends with cancel during the full archival of cutShortAt.
type fakeArchivingPartitions struct {
	calls             []string
	sentAt            map[int64][]int64
	keptAt            map[int64]int64
	failFullArchiveOf int64
	cutShortAt        int64
	cancel            context.CancelFunc
}

func (p *fakeArchivingPartitions) archive(ctx context.Context, key int64, archivedAt int64, markOnly bool) (int64, error) {
	if p.sentAt == nil {
		p.sentAt = map[int64][]int64{}
	}
	p.sentAt[key] = append(p.sentAt[key], archivedAt)
	if markOnly {
		p.calls = append(p.calls, fmt.Sprintf("mark %d", key))
	} else {
		p.calls = append(p.calls, fmt.Sprintf("archive %d", key))
		switch key {
		case p.failFullArchiveOf:
			return 0, errInstancesNotCancelled
		case p.cutShortAt:
			p.cancel()
			return 0, ctx.Err()
		}
	}
	if kept, ok := p.keptAt[key]; ok && kept < archivedAt {
		return kept, nil
	}
	return archivedAt, nil
}

// fakeDeletingPartitions records the deletions the cluster sends; inUse is a
// version with instances.
type fakeDeletingPartitions struct {
	calls     []string
	inUse     int64
	forgetErr error
}

func (p *fakeDeletingPartitions) delete(_ context.Context, key int64, checkOnly bool) error {
	if checkOnly {
		p.calls = append(p.calls, fmt.Sprintf("check %d", key))
		if key == p.inUse {
			return zenerr.Conflict(fmt.Errorf("process definition %d has process instances", key))
		}
		return nil
	}
	p.calls = append(p.calls, fmt.Sprintf("delete %d", key))
	return nil
}

func (p *fakeDeletingPartitions) forget(_ context.Context, process processVersionsRead) error {
	p.calls = append(p.calls, "forget "+process.processID)
	return p.forgetErr
}
