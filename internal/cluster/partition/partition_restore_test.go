package partition

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/internal/cluster/state"
	"github.com/pbinitiative/zenbpm/internal/config"
	"github.com/pbinitiative/zenbpm/pkg/bpmn"
	bpmnruntime "github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	rqproto "github.com/rqlite/rqlite/v10/command/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRestoreFenceRejectsWritesWithoutTheOwnerToken(t *testing.T) {
	partition, _, _, _, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()
	ctx := t.Context()
	db := partition.DB

	insert := func(ctx context.Context, key int64) error {
		processID := fmt.Sprintf("fenced-%d", key)
		_, err := db.ExecContext(ctx,
			"INSERT INTO process_definition(key, version, bpmn_process_id, bpmn_data, bpmn_checksum, bpmn_process_name) VALUES (?, ?, ?, ?, ?, ?)",
			key, int64(1), processID, "<x/>", []byte{1}, processID)
		return err
	}

	// no fence: writes flow
	require.NoError(t, insert(ctx, 1))
	_, fenced := db.RestoreFence()
	assert.False(t, fenced)

	token := RestoreToken{OperationID: "op-1", Epoch: 2}
	db.EnterRestoreFence(token)
	fence, fenced := db.RestoreFence()
	assert.True(t, fenced)
	assert.Equal(t, token, fence)

	// application writes (no token) and writes of a superseded owner are refused
	err := insert(ctx, 2)
	require.ErrorIs(t, err, ErrPartitionFenced)
	err = insert(WithRestoreToken(ctx, RestoreToken{OperationID: "op-1", Epoch: 1}), 3)
	require.ErrorIs(t, err, ErrPartitionFenced)
	err = insert(WithRestoreToken(ctx, RestoreToken{OperationID: "op-0", Epoch: 2}), 4)
	require.ErrorIs(t, err, ErrPartitionFenced)
	assert.Equal(t, int64(1), queryCount(t, db, "SELECT COUNT(*) FROM process_definition"))

	// the owner's writes flow; reads are never fenced
	require.NoError(t, insert(WithRestoreToken(ctx, token), 5))
	assert.Equal(t, int64(2), queryCount(t, db, "SELECT COUNT(*) FROM process_definition"))

	// a newer owner replaces the fence
	newer := RestoreToken{OperationID: "op-2", Epoch: 3}
	db.EnterRestoreFence(newer)
	require.ErrorIs(t, insert(WithRestoreToken(ctx, token), 6), ErrPartitionFenced)
	require.NoError(t, insert(WithRestoreToken(ctx, newer), 7))

	db.LeaveRestoreFence(newer)
	require.NoError(t, insert(ctx, 8))
}

// TestDefinitionImporterImportsWithoutStartingExecution covers the restore
// reconciliation path: definitions land in a fenced partition through an
// engine that is never started, definition-level subscriptions are created
// only when asked, and the imported process runs once the partition is
// un-gated.
func TestDefinitionImporterImportsWithoutStartingExecution(t *testing.T) {
	partition, _, _, _, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()
	ctx := t.Context()
	db := partition.DB

	startEnd := readFixture(t, "..", "..", "..", "pkg", "bpmn", "test-cases", "start-end.bpmn")
	timerStart := readFixture(t, "..", "..", "..", "test", "e2e", "testdata", "timer_start_event", "timer_start_event.bpmn")
	dmn := readFixture(t, "..", "..", "..", "pkg", "dmn", "test-data", "bulk-evaluation-test", "can-autoliquidate-rule.dmn")

	token := RestoreToken{OperationID: "op-1", Epoch: 1}
	db.EnterRestoreFence(token)
	fencedCtx := WithRestoreToken(ctx, token)

	importer := partition.NewDefinitionImporter()
	require.NoError(t, importer.ImportProcessDefinition(fencedCtx, 4711, 1, startEnd, false, nil))
	require.NoError(t, importer.ImportProcessDefinition(fencedCtx, 4712, 1, timerStart, true, nil))
	require.NoError(t, importer.ImportDmnResourceDefinition(fencedCtx, 4713, 1, dmn, map[string]int32{"example_canAutoLiquidateRule": 1}))
	// importing is idempotent: the same key is a no-op
	require.NoError(t, importer.ImportProcessDefinition(fencedCtx, 4711, 1, startEnd, false, nil))
	importer.Close()

	// the fence held: an import without the owner's token is refused
	simpleTask := readFixture(t, "..", "..", "..", "pkg", "bpmn", "test-cases", "simple_task.bpmn")
	unfenced := partition.NewDefinitionImporter()
	err := unfenced.ImportProcessDefinition(ctx, 4714, 1, simpleTask, false, nil)
	unfenced.Close()
	require.ErrorIs(t, err, ErrPartitionFenced)

	def, err := db.FindProcessDefinitionByKey(ctx, 4711)
	require.NoError(t, err)
	assert.Equal(t, int64(4711), def.Key)
	assert.Equal(t, int32(1), def.Version)
	assert.Equal(t, int64(2), queryCount(t, db, "SELECT COUNT(*) FROM process_definition"))
	assert.Equal(t, int64(0), queryCount(t, db, "SELECT COUNT(*) FROM process_instance"), "importing never starts execution")

	// subscriptions were registered only for the definition that owns them
	timers, err := db.FindProcessDefinitionTimers(ctx, 4712, bpmnruntime.TimerStateCreated)
	require.NoError(t, err)
	assert.Len(t, timers, 1, "the timer start event of the imported definition is armed")
	timers, err = db.FindProcessDefinitionTimers(ctx, 4711, bpmnruntime.TimerStateCreated)
	require.NoError(t, err)
	assert.Empty(t, timers)

	dmnDef, err := db.FindDmnResourceDefinitionByKey(ctx, 4713)
	require.NoError(t, err)
	assert.Equal(t, int64(4713), dmnDef.Key)
	assert.Equal(t, int64(1), dmnDef.Version)

	// once the partition is un-gated a regular engine executes the imported process
	db.LeaveRestoreFence(token)
	engine := bpmn.NewEngine(bpmn.EngineWithStorage(db))
	defer engine.Stop()
	instance, err := engine.CreateInstanceByKey(ctx, 4711, nil)
	require.NoError(t, err)
	assert.Equal(t, bpmnruntime.ActivityStateCompleted, instance.ProcessInstance().State)
}

func TestLoadUnderFenceIsOrderedAgainstFenceChanges(t *testing.T) {
	partition, _, _, _, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()
	db := partition.DB
	token := RestoreToken{OperationID: "op-1", Epoch: 1}

	// no fence: the load is refused
	err := db.LoadUnderFence(token, func() error { t.Fatal("load must not run"); return nil })
	require.ErrorIs(t, err, ErrPartitionFenced)

	db.EnterRestoreFence(RestoreToken{OperationID: "op-2", Epoch: 2})
	err = db.LoadUnderFence(token, func() error { t.Fatal("load must not run"); return nil })
	require.ErrorIs(t, err, ErrPartitionFenced, "a superseded owner cannot load")

	db.EnterRestoreFence(token)
	loadStarted := make(chan struct{})
	release := make(chan struct{})
	loadDone := make(chan error, 1)
	go func() {
		loadDone <- db.LoadUnderFence(token, func() error {
			close(loadStarted)
			<-release
			return nil
		})
	}()
	<-loadStarted

	// a takeover arriving mid-load waits for the load to finish
	fenceChanged := make(chan struct{})
	go func() {
		db.EnterRestoreFence(RestoreToken{OperationID: "op-3", Epoch: 3})
		close(fenceChanged)
	}()
	select {
	case <-fenceChanged:
		t.Fatal("fence change must wait for the in-flight load")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	require.NoError(t, <-loadDone)
	select {
	case <-fenceChanged:
	case <-time.After(2 * time.Second):
		t.Fatal("fence change did not proceed after the load finished")
	}
	// and the old owner is refused from now on
	err = db.LoadUnderFence(token, func() error { t.Fatal("load must not run"); return nil })
	require.ErrorIs(t, err, ErrPartitionFenced)
}

func TestRestoreFenceRefusesTaggedWritesWhenUnfenced(t *testing.T) {
	partition, _, _, _, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()
	db := partition.DB
	ctx := WithRestoreToken(t.Context(), RestoreToken{OperationID: "retired", Epoch: 1})
	_, err := db.ExecContext(ctx,
		"INSERT INTO process_definition(key, version, bpmn_process_id, bpmn_data, bpmn_checksum, bpmn_process_name) VALUES (?, ?, ?, ?, ?, ?)",
		int64(1), int64(1), "retired", "<x/>", []byte{1}, "retired")
	require.ErrorIs(t, err, ErrPartitionFenced, "a retired restore must not write as an ordinary client")
}

// TestDefinitionImporterRegistersMessageStartWithoutPointerRPC covers a
// message start event whose routing pointer would normally be written through
// the ordinary cross-partition RPC. Under a restore token the subscription is
// stored locally and no pointer is written: the coordinator rebuilds every
// pointer table after definition sync.
func TestDefinitionImporterRegistersMessageStartWithoutPointerRPC(t *testing.T) {
	partition, _, _, _, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()
	ctx := t.Context()
	db := partition.DB

	messageStart := readFixture(t, "..", "..", "..", "test", "e2e", "testdata", "message_event", "message-start-event-process.bpmn")
	token := RestoreToken{OperationID: "op-1", Epoch: 1}
	db.EnterRestoreFence(token)
	importer := partition.NewDefinitionImporter()
	defer importer.Close()
	require.NoError(t, importer.ImportProcessDefinition(WithRestoreToken(ctx, token), 4721, 1, messageStart, true, nil))

	assert.Equal(t, int64(1), queryCount(t, db, "SELECT COUNT(*) FROM message_subscription WHERE process_definition_key = 4721"),
		"the definition-level message subscription is stored on the owning partition")
	assert.Equal(t, int64(0), queryCount(t, db, "SELECT COUNT(*) FROM message_subscription_pointer"),
		"no routing pointer is written while fenced; the restore coordinator rebuilds them")
}

// TestDefinitionImporterKeepsHistoricalVersionsHistorical covers the
// reconciliation of a partition whose version history has a hole: version 2
// of a process is present, version 1 is imported afterwards. The import must
// store it as version 1, leave version 2 the latest one with its
// subscriptions intact, and refuse a copy that would collide with a version
// the partition already holds under another key.
func TestDefinitionImporterKeepsHistoricalVersionsHistorical(t *testing.T) {
	partition, _, _, _, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()
	ctx := t.Context()
	db := partition.DB

	timerStart := readFixture(t, "..", "..", "..", "test", "e2e", "testdata", "timer_start_event", "timer_start_event.bpmn")
	token := RestoreToken{OperationID: "op-1", Epoch: 1}
	db.EnterRestoreFence(token)
	fencedCtx := WithRestoreToken(ctx, token)
	importer := partition.NewDefinitionImporter()
	defer importer.Close()

	require.NoError(t, importer.ImportProcessDefinition(fencedCtx, 4802, 2, timerStart, true, nil))
	require.NoError(t, importer.ImportProcessDefinition(fencedCtx, 4801, 1, timerStart, true, nil))

	v1, err := db.FindProcessDefinitionByKey(ctx, 4801)
	require.NoError(t, err)
	assert.Equal(t, int32(1), v1.Version, "the version is copied from the source partition")
	latest, err := db.FindLatestProcessDefinitionById(ctx, v1.BpmnProcessId)
	require.NoError(t, err)
	assert.Equal(t, int64(4802), latest.Key, "a historical version never becomes the latest one")

	timers, err := db.FindProcessDefinitionTimers(ctx, 4802, bpmnruntime.TimerStateCreated)
	require.NoError(t, err)
	assert.Len(t, timers, 1, "the subscriptions of the latest version survive the import")
	timers, err = db.FindProcessDefinitionTimers(ctx, 4801, bpmnruntime.TimerStateCreated)
	require.NoError(t, err)
	assert.Empty(t, timers, "a historical version registers no subscriptions")

	err = importer.ImportProcessDefinition(fencedCtx, 4803, 2, timerStart, true, nil)
	require.ErrorIs(t, err, storage.ErrUniqueConstraint, "version 2 is already held by another definition")
	assert.Equal(t, int64(2), queryCount(t, db, "SELECT COUNT(*) FROM process_definition"))
}

func TestExecuteUnderFenceRunsBatchesOnlyForTheOwner(t *testing.T) {
	partition, _, _, _, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()
	ctx := t.Context()
	db := partition.DB
	token := RestoreToken{OperationID: "op-1", Epoch: 1}
	insert := []*rqproto.Statement{{Sql: "INSERT INTO process_definition(key, version, bpmn_process_id, bpmn_data, bpmn_checksum, bpmn_process_name) VALUES (1, 1, 'fenced', '<x/>', X'01', 'fenced')"}}

	// no fence, then a fence of another owner: the batch is refused
	require.ErrorIs(t, db.ExecuteUnderFence(ctx, token, insert), ErrPartitionFenced)
	db.EnterRestoreFence(RestoreToken{OperationID: "op-2", Epoch: 2})
	require.ErrorIs(t, db.ExecuteUnderFence(ctx, token, insert), ErrPartitionFenced)
	assert.Equal(t, int64(0), queryCount(t, db, "SELECT COUNT(*) FROM process_definition"))

	// the owner's batch runs as one transaction
	db.EnterRestoreFence(token)
	require.NoError(t, db.ExecuteUnderFence(ctx, token, insert))
	assert.Equal(t, int64(1), queryCount(t, db, "SELECT COUNT(*) FROM process_definition"))

	// a failing statement rolls the whole batch back and is reported
	err := db.ExecuteUnderFence(ctx, token, []*rqproto.Statement{
		{Sql: "INSERT INTO process_definition(key, version, bpmn_process_id, bpmn_data, bpmn_checksum, bpmn_process_name) VALUES (2, 1, 'second', '<x/>', X'02', 'second')"},
		{Sql: "INSERT INTO no_such_table(x) VALUES (1)"},
	})
	require.ErrorContains(t, err, "no such table")
	assert.Equal(t, int64(1), queryCount(t, db, "SELECT COUNT(*) FROM process_definition"), "a failed batch leaves nothing behind")
}

func TestSchemaObjectsListsTablesAndViews(t *testing.T) {
	partition, _, _, _, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()
	ctx := t.Context()
	db := partition.DB
	_, err := db.ExecContext(ctx, "CREATE VIEW definition_keys AS SELECT key FROM process_definition")
	require.NoError(t, err)

	tables, views, err := db.SchemaObjects(ctx)
	require.NoError(t, err)
	assert.Contains(t, tables, "migration")
	assert.Contains(t, tables, "process_definition")
	assert.Contains(t, tables, "process_instance")
	for _, name := range tables {
		assert.False(t, strings.HasPrefix(name, "sqlite_") && name != "sqlite_sequence", "internal table %s must not be listed", name)
	}
	assert.Equal(t, []string{"definition_keys"}, views)
}

func TestDeploymentGenerationSurvivesFenceRelease(t *testing.T) {
	pn, _, _, _, _ := prepareTestSetup(t, false)
	t.Cleanup(func() { require.NoError(t, pn.Stop()) })
	db := pn.DB
	ctx := t.Context()
	old := RestoreToken{}
	current := RestoreToken{OperationID: "restore", Epoch: 2}
	data := readFixture(t, "..", "..", "..", "test", "e2e", "testdata", "timer_start_event", "timer_start_event.bpmn")
	engine := bpmn.NewEngine(bpmn.EngineWithStorage(db))
	t.Cleanup(engine.Stop)
	deploy := func() error {
		if _, err := engine.DeployProcessDefinition(ctx, data, 5001, 1); err != nil {
			return fmt.Errorf("deploy fixture: %w", err)
		}
		return engine.RegisterProcessDefinitionSubscriptions(ctx, 5001)
	}
	db.EnterRestoreFence(current)
	require.ErrorIs(t, db.RunDeployment(ctx, current, deploy), ErrPartitionFenced, "generation does not grant owner privileges")
	db.LeaveRestoreFence(current)
	// The test store has no durable restore; model the replicated main state
	// from which a reopened partition also learns its generation.
	db.zenState = func() state.Cluster {
		return state.Cluster{Restore: state.RestoreOperation{ID: current.OperationID, Epoch: current.Epoch, Status: state.RestoreStatusCompleted, Phase: state.RestorePhaseDone}}
	}
	require.ErrorIs(t, db.RunDeployment(ctx, old, deploy), ErrDeploymentGenerationChanged)
	assert.Zero(t, queryCount(t, db, "SELECT COUNT(*) FROM process_definition"))
	assert.Zero(t, queryCount(t, db, "SELECT COUNT(*) FROM timer"))
	require.NoError(t, db.RunDeployment(ctx, current, deploy))
	assert.Equal(t, int64(1), queryCount(t, db, "SELECT COUNT(*) FROM process_definition"))
	timers, err := db.FindProcessDefinitionTimers(ctx, 5001, bpmnruntime.TimerStateCreated)
	require.NoError(t, err)
	assert.Len(t, timers, 1)

	// Even without an in-memory fence history, durable main state rejects old
	// requests. A restarted partition must not treat them as initial writes.
	reopened, err := NewDB(nil, 1, db.logger, config.Persistence{}, nil, db.zenState)
	require.NoError(t, err)
	t.Cleanup(reopened.Close)
	require.ErrorIs(t, reopened.RunDeployment(ctx, old, deploy), ErrDeploymentGenerationChanged)
	called := false
	require.NoError(t, reopened.RunDeployment(ctx, current, func() error {
		called = true
		return nil
	}))
	assert.True(t, called, "a reopened database initializes its generation from durable state")
}

func TestRestoreWaitsForCompleteDeployment(t *testing.T) {
	db := &DB{}
	entered := make(chan struct{})
	release := make(chan struct{})
	deployed := make(chan error, 1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	go func() {
		deployed <- db.RunDeployment(ctx, RestoreToken{}, func() error {
			close(entered)
			select {
			case <-release:
				// Engine writes acquire fenceMu; no recursive read lock is held.
				db.fenceMu.RLock()
				defer db.fenceMu.RUnlock()
				return db.checkWriteAllowedLocked(ctx)
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if db.deploymentMu.TryLock() {
		db.deploymentMu.Unlock()
		t.Fatal("restore must wait for subscription work too")
	}
	close(release)
	require.NoError(t, <-deployed)
	db.EnterRestoreFence(RestoreToken{OperationID: "next", Epoch: 1})
	require.ErrorIs(t, db.RunDeployment(ctx, RestoreToken{}, func() error { t.Fatal("obsolete deployment ran"); return nil }), ErrDeploymentGenerationChanged)
}

func TestDefinitionVersionsQueryFiltersOneProcess(t *testing.T) {
	pn, _, _, _, _ := prepareTestSetup(t, false)
	t.Cleanup(func() { require.NoError(t, pn.Stop()) })
	ctx := t.Context()
	_, err := pn.DB.ExecContext(ctx, `INSERT INTO process_definition(key, version, bpmn_process_id, bpmn_data, bpmn_checksum, bpmn_process_name, version_tag) VALUES
		(1, 1, 'target', 'A', X'01', 'target', 'stable'),
		(2, 2, 'target', 'B', X'02', 'target', ''),
		(3, 3, 'target', 'C', X'03', 'target', ''),
		(4, 1, 'other', 'D', X'04', 'other', '')`)
	require.NoError(t, err)
	versions, err := pn.DB.ListProcessDefinitionVersions(ctx, ProcessDefinitionVersionsQuery{ProcessID: "target", LatestData: true, LatestAndTaggedOnly: true})
	require.NoError(t, err)
	require.Len(t, versions, 2)
	assert.Equal(t, int32(1), versions[0].Version)
	assert.Empty(t, versions[0].Data)
	assert.Equal(t, int32(3), versions[1].Version)
	assert.Equal(t, []byte("C"), versions[1].Data)
	assert.Nil(t, versions[1].ArchivedAt)
	all, err := pn.DB.ListProcessDefinitionVersions(ctx, ProcessDefinitionVersionsQuery{})
	require.NoError(t, err)
	assert.Len(t, all, 4)

	require.NoError(t, pn.DB.UpdateProcessDefinitionArchivedAt(ctx, 3, new(time.UnixMilli(1234))))
	versions, err = pn.DB.ListProcessDefinitionVersions(ctx, ProcessDefinitionVersionsQuery{ProcessID: "target", LatestAndTaggedOnly: true})
	require.NoError(t, err)
	require.Len(t, versions, 2)
	require.NotNil(t, versions[1].ArchivedAt, "an archived version carries its archival")
	assert.Equal(t, int64(1234), versions[1].ArchivedAt.UnixMilli())

	byDefinition, err := pn.DB.ListProcessDefinitionVersions(ctx, ProcessDefinitionVersionsQuery{DefinitionKey: 2})
	require.NoError(t, err)
	keys := make([]int64, 0, len(byDefinition))
	for _, version := range byDefinition {
		keys = append(keys, version.Key)
	}
	assert.Equal(t, []int64{1, 2, 3}, keys, "every version of the process of the definition")
	unknown, err := pn.DB.ListProcessDefinitionVersions(ctx, ProcessDefinitionVersionsQuery{DefinitionKey: 99})
	require.NoError(t, err)
	assert.Empty(t, unknown, "no process for a definition the partition does not hold")
}

func readFixture(t *testing.T, parts ...string) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(parts...))
	require.NoError(t, err)
	return data
}
