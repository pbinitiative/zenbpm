package partition

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"slices"

	ssql "database/sql"

	"github.com/hashicorp/raft"
	"github.com/pbinitiative/zenbpm/internal/appcontext"
	"github.com/pbinitiative/zenbpm/internal/cluster/client"
	"github.com/pbinitiative/zenbpm/internal/cluster/server/servertest"
	"github.com/pbinitiative/zenbpm/internal/cluster/state"
	"github.com/pbinitiative/zenbpm/internal/cluster/store"
	"github.com/pbinitiative/zenbpm/internal/cluster/types"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/hashicorp/go-hclog"
	comproto "github.com/pbinitiative/zenbpm/internal/cluster/command/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/network"
	zenproto "github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/config"
	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/pbinitiative/zenbpm/internal/sql"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	dmnruntime "github.com/pbinitiative/zenbpm/pkg/dmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/storage/storagetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFlowNodeCounts(t *testing.T) {
	partition, conf, clientMgr, tStore, server := prepareTestSetup(t, false)
	defer func() {
		require.NoError(t, partition.Stop())
		require.NoError(t, server.Close())
	}()
	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-flow-node-count-db")

	const concurrentIncrements = 20
	data := `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="Flow_Node_Count_Process%d" name="aName" isExecutable="true"></bpmn:process></xml>`
	definitionKey := db.GenerateId()
	pd := runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("flow-node-count-%d", definitionKey),
		Version:       1,
		Key:           definitionKey,
		BpmnData:      fmt.Sprintf(data, definitionKey),
		BpmnChecksum:  [16]byte{2},
	}
	require.NoError(t, db.SaveProcessDefinition(t.Context(), pd))
	processInstanceKey := db.GenerateId()
	otherProcessInstanceKey := db.GenerateId()
	for _, key := range []int64{processInstanceKey, otherProcessInstanceKey} {
		instance := runtime.DefaultProcessInstance{
			ProcessInstanceData: runtime.ProcessInstanceData{
				Definition:     &pd,
				Key:            key,
				VariableHolder: runtime.VariableHolder{},
				CreatedAt:      time.Now(),
				State:          runtime.ActivityStateActive,
			},
		}
		require.NoError(t, db.SaveProcessInstance(t.Context(), &instance))
	}

	count, err := db.GetFlowNodeCount(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.Zero(t, count)
	instance, err := db.FindProcessInstanceByKey(t.Context(), processInstanceKey)
	require.NoError(t, err)
	batch := db.NewBatch().(*DBBatch)
	require.NoError(t, batch.IncrementFlowNodeCount(t.Context(), processInstanceKey))
	require.NoError(t, batch.SaveProcessInstance(t.Context(), instance))
	require.Len(t, batch.stmtToRun, 1, "counter increment must share the process-instance update")
	require.NoError(t, batch.Flush(t.Context()))
	count, err = db.GetFlowNodeCount(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.Equal(t, int64(1), count, "flush must not apply the folded counter increment a second time")
	refreshed, err := db.FindProcessInstanceByKey(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.Equal(t, int64(1), refreshed.ProcessInstance().FlowNodeCount)
	require.NoError(t, db.ResetProcessInstanceFlowNodeCount(t.Context(), processInstanceKey))

	batch = db.NewBatch().(*DBBatch)
	require.NoError(t, batch.IncrementFlowNodeCount(t.Context(), processInstanceKey))
	require.NoError(t, batch.ResetProcessInstanceFlowNodeCount(t.Context(), processInstanceKey))
	require.NoError(t, batch.Flush(t.Context()))
	count, err = db.GetFlowNodeCount(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.Zero(t, count, "a reset queued after an increment must run last")

	batch = db.NewBatch().(*DBBatch)
	require.NoError(t, batch.ResetProcessInstanceFlowNodeCount(t.Context(), processInstanceKey))
	require.NoError(t, batch.IncrementFlowNodeCount(t.Context(), processInstanceKey))
	require.NoError(t, batch.Flush(t.Context()))
	count, err = db.GetFlowNodeCount(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.Equal(t, int64(1), count, "an increment queued after a reset must run last")
	require.NoError(t, db.ResetProcessInstanceFlowNodeCount(t.Context(), processInstanceKey))

	newProcessInstanceKey := db.GenerateId()
	newInstance := runtime.DefaultProcessInstance{
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &pd,
			Key:            newProcessInstanceKey,
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateActive,
		},
	}
	batch = db.NewBatch().(*DBBatch)
	require.NoError(t, batch.IncrementFlowNodeCount(t.Context(), newProcessInstanceKey))
	require.NoError(t, batch.SaveProcessInstance(t.Context(), &newInstance))
	require.NoError(t, batch.Flush(t.Context()))
	count, err = db.GetFlowNodeCount(t.Context(), newProcessInstanceKey)
	require.NoError(t, err)
	require.Equal(t, int64(1), count, "an increment queued before process-instance creation must be retained")

	require.NoError(t, db.IncrementFlowNodeCount(t.Context(), otherProcessInstanceKey))
	var wg sync.WaitGroup
	errs := make(chan error, concurrentIncrements)
	for range concurrentIncrements {
		wg.Go(func() {
			errs <- db.IncrementFlowNodeCount(t.Context(), processInstanceKey)
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}

	count, err = db.GetFlowNodeCount(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.Equal(t, int64(concurrentIncrements), count)
	require.NoError(t, db.ResetProcessInstanceFlowNodeCount(t.Context(), processInstanceKey))
	count, err = db.GetFlowNodeCount(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.Zero(t, count)

	otherCount, err := db.GetFlowNodeCount(t.Context(), otherProcessInstanceKey)
	require.NoError(t, err)
	require.Equal(t, int64(1), otherCount)
}

func prepareTestSetupWithTestMigration(t *testing.T) (*ZenPartitionNode, config.Persistence, *client.ClientManager, *testStore, *servertest.TestServer) {
	return prepareTestSetup(t, true)
}

func testDBOptions() dbOptions {
	opts := defaultDBOptions()
	opts.startDataCleanup = false
	return opts
}

func newTestDB(t *testing.T, partition *ZenPartitionNode, conf config.Persistence, clientMgr *client.ClientManager, tStore *testStore, loggerName string) *DB {
	t.Helper()
	db, err := newDB(
		partition.DB.Store,
		partition.PartitionId,
		hclog.Default().Named(loggerName),
		conf,
		clientMgr,
		tStore.ClusterState,
		testDBOptions(),
	)
	require.NoError(t, err)
	return db
}

func prepareTestSetup(t *testing.T, runMigrationWithRollback bool, configureRqLite ...func(*config.RqLite)) (*ZenPartitionNode, config.Persistence, *client.ClientManager, *testStore, *servertest.TestServer) {
	ctx := context.Background()
	mux, muxLn, err := network.NewNodeMux("")
	if err != nil {
		t.Fatalf("failed to create mux: %s", err)
	}
	t.Cleanup(func() {
		require.NoError(t, muxLn.Close())
	})
	c := GetRqLiteDefaultConfig(
		"test-rq-lite",
		muxLn.Addr().String(),
		t.TempDir(),
		[]string{muxLn.Addr().String()},
		1, // single-node test
	)
	for _, configure := range configureRqLite {
		configure(&c)
	}

	migrationDir := ""
	if runMigrationWithRollback {
		migrationDir = "internal/cluster/partition/testdata/migrations_test"
	}

	conf := config.Persistence{
		RqLite:           &c,
		ProcDefCacheTTL:  types.TTL(24 * time.Hour),
		ProcDefCacheSize: 200,
		Migration:        config.Migration{Dir: migrationDir},
	}

	ts := servertest.NewTestServer()
	t.Cleanup(func() {
		require.NoError(t, ts.Close())
	})
	ts.FindActiveMessageHandler = func(famr *zenproto.FindActiveMessageRequest) (*zenproto.FindActiveMessageResponse, error) {
		err = fmt.Errorf("message subscription was not found %d", 1)
		return &zenproto.FindActiveMessageResponse{
			Error: &zenproto.ErrorResult{
				Code:    nil,
				Message: new(err.Error()),
			},
		}, status.Error(codes.NotFound, err.Error())
	}

	partitions := make(map[uint32]state.Partition)
	partitions[1] = state.Partition{
		Id:       1,
		LeaderId: "test-rq-lite",
	}
	tStore := &testStore{
		id:   "test-rq-lite",
		addr: ts.Addr(),
		clusterState: state.Cluster{
			Config: state.ClusterConfig{
				DesiredPartitions: 1,
			},
			Partitions: partitions,
			Nodes:      map[string]state.Node{},
		},
		leader: true,
	}
	clientMgr := client.NewClientManager(tStore)
	t.Cleanup(func() {
		require.NoError(t, clientMgr.Close())
	})

	partition, err := startZenPartitionNode(ctx, mux, conf, clientMgr, 1, PartitionChangesCallbacks{}, func() state.Cluster {
		return state.Cluster{
			Config: state.ClusterConfig{},
			Partitions: map[uint32]state.Partition{
				1: {
					Id:       1,
					LeaderId: "node-1",
				}},
			Nodes: map[string]state.Node{
				"node-1": {
					Id:         "node-1",
					Addr:       "localhost:",
					Suffrage:   0,
					State:      0,
					Role:       0,
					Partitions: map[uint32]state.NodePartition{},
				}},
		}
	}, testDBOptions())
	if err != nil {
		t.Fatalf("failed to create partition node: %s", err)
	}
	_, err = partition.WaitForLeader(5 * time.Second)
	if err != nil {
		t.Fatalf("failed to get leader for partition: %s", err)
	}

	err = partition.DB.RunMigrations(ctx)
	if err != nil {
		if !runMigrationWithRollback {
			t.Fatalf("failed to run migrations: %s", err)
		}
	}
	return partition, conf, clientMgr, tStore, ts
}

func TestPartitionObserverConsumesRegisteredChannel(t *testing.T) {
	partition, _, _, _, server := prepareTestSetup(t, false)
	defer func() {
		assert.NoError(t, partition.Stop())
		assert.NoError(t, server.Close())
	}()

	require.NotNil(t, partition.observer, "raft observer has to stay registered while the node runs")
	require.NotNil(t, partition.observerChan, "observer channel has to be reachable from the node")

	// Data of a type the observer loop does not act on, so this only asserts
	// that the loop drains the channel the raft observer publishes into and
	// triggers no partition state change callback.
	partition.observerChan <- raft.Observation{Data: struct{}{}}

	require.Eventually(t, func() bool {
		return len(partition.observerChan) == 0
	}, 5*time.Second, 10*time.Millisecond, "partition observer did not consume the registered channel")
}

func TestZenPartitionNodeStopHandlesNilAndPartialNode(t *testing.T) {
	var nilPartition *ZenPartitionNode
	require.NoError(t, nilPartition.Stop())

	partialPartition := &ZenPartitionNode{
		config: &config.RqLite{},
		logger: hclog.Default(),
	}
	require.NoError(t, partialPartition.Stop())
}

func TestZenPartitionNodeStopIsSafeToCallConcurrently(t *testing.T) {
	observerClose := make(chan struct{})
	observerDone := make(chan struct{})
	go func() {
		<-observerClose
		close(observerDone)
	}()

	node := &ZenPartitionNode{
		config:        &config.RqLite{},
		logger:        hclog.Default(),
		observerClose: observerClose,
		observerDone:  observerDone,
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.NoError(t, node.Stop())
		}()
	}
	wg.Wait()
}

func TestNewDBRejectsNegativeCacheSizes(t *testing.T) {
	tests := []struct {
		name        string
		procDefSize int
		decDefSize  int
		errContains string
	}{
		{
			name:        "process definition cache",
			procDefSize: -1,
			decDefSize:  1,
			errContains: "failed to create process definition cache",
		},
		{
			name:        "decision definition cache",
			procDefSize: 1,
			decDefSize:  -1,
			errContains: "failed to create decision definition cache",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := newDB(nil, 1, hclog.Default(), config.Persistence{
				ProcDefCacheSize: tt.procDefSize,
				DecDefCacheSize:  tt.decDefSize,
			}, nil, nil, testDBOptions())
			require.ErrorContains(t, err, tt.errContains)
		})
	}
}

func TestRqLiteStorage(t *testing.T) {
	partition, conf, clientMgr, tStore, ts := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()

	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-rq-lite-db")

	tester := storagetest.StorageTester{}
	tester.PrepareTestData(db, t)

	tests := tester.GetTests()
	for name, testFunc := range tests {
		t.Run(name, testFunc(db, t))
	}
	testInstanceParent(t, db)
	t.Run("FindProcessInstancesPage filters and sort", func(t *testing.T) {
		testFindProcessInstancesPageFiltersAndSort(t, db)
	})
	testMessageCorrelation(t, db, ts)
	t.Run("TestAdvanceTimers", tester.TestAdvanceTimers(db, t))
	t.Run("TestAnAdvanceTakesTheFiredTimersOfAWaitingCycleAlong", tester.TestAnAdvanceTakesTheFiredTimersOfAWaitingCycleAlong(db, t))
	t.Run("TestHasActiveSubProcessInstance", tester.TestHasActiveSubProcessInstance(db, t))
	t.Run("TestFindCancellableRootProcessInstanceKeys", tester.TestFindCancellableRootProcessInstanceKeys(db, t))
	t.Run("TestProcessDefinitionDeletion", tester.TestProcessDefinitionDeletion(db, t))
	t.Run("TestProcessDefinitionDeletionIsRecorded", tester.TestProcessDefinitionDeletionIsRecorded(db, t))
}

func TestAnElementScopeIsRefusedForAProcessInstanceWhichIsNotStored(t *testing.T) {
	partition, conf, clientMgr, tStore, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()
	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-element-scope-fk-db")
	elementInstanceKey := db.GenerateId()

	err := db.SaveElementScope(t.Context(), runtime.ElementScope{
		ElementInstanceKey: elementInstanceKey,
		ProcessInstanceKey: db.GenerateId(),
		Phase:              runtime.ElementPhaseActivating,
		InputVariables:     map[string]any{},
		LocalVariables:     map[string]any{},
	})

	require.Error(t, err, "a scope belongs to a process instance, as a job and a token do")
	assert.Contains(t, err.Error(), "FOREIGN KEY constraint failed")
	_, err = db.FindElementScope(t.Context(), elementInstanceKey)
	assert.ErrorIs(t, err, storage.ErrNotFound)
}

func TestRunUpMigrations(t *testing.T) {
	partition, conf, clientMgr, tStore, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()

	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-migration-lite-db")

	appliedMigrations, err := db.Queries.GetMigrations(t.Context())
	assert.NoError(t, err)

	migrations, err := sql.GetUpMigrations(db.migrationDir)
	assert.NoError(t, err)

	assert.Equal(t, len(migrations), len(appliedMigrations),
		"Expected number of applied migrations to match number of available migrations")

	appliedMigrationNames := make(map[string]struct{}, len(appliedMigrations))
	for _, appliedMigration := range appliedMigrations {
		appliedMigrationNames[appliedMigration.Name] = struct{}{}
	}

	for _, migration := range migrations {
		_, found := appliedMigrationNames[migration.Filename]
		assert.True(t, found, "migration %s was not applied", migration.Filename)
	}
}

func TestRunRollbackMigration(t *testing.T) {
	partition, conf, clientMgr, tStore, _ := prepareTestSetupWithTestMigration(t)
	defer func() { require.NoError(t, partition.Stop()) }()

	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-migration-lite-db")

	appliedMigrations, err := db.Queries.GetMigrations(t.Context())
	assert.NoError(t, err)

	migrations, err := sql.GetUpMigrations(db.migrationDir)
	assert.NoError(t, err)
	assert.Equal(t, 3, len(migrations), "Expected number of migrations to be 3, but got %d migrations", len(migrations))

	assert.Equal(t, 1, len(appliedMigrations),
		"Expected number of applied migrations to be 1, but got %d migrations", len(appliedMigrations))

	appliedMigrationNames := make(map[string]struct{}, len(appliedMigrations))
	for _, appliedMigration := range appliedMigrations {
		appliedMigrationNames[appliedMigration.Name] = struct{}{}
	}

	assert.Contains(t, appliedMigrationNames, "0000_init.up.sql", "init migration should be applied")

	var tableCount int
	err = db.QueryRowContext(
		t.Context(),
		"SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ? or name = ?",
		"rollback_probe", "should_not_exists",
	).Scan(&tableCount)
	assert.NoError(t, err)
	assert.Zero(t, tableCount, "Only the migration table should exist after a failed migration rollback.")
}

// TestUpgradeBackfillsJobElementType verifies that migration 0013
// (adding job.element_type) correctly backfills the column from
// flow_element_instance.element_type when applied to a database that
// already contains job and flow_element_instance rows.
//
// The engine writes job rows before flow_element_instance rows in the same
// EngineBatch, so at migration time any fully-committed batch contributes
// both a job and a matching flow_element_instance row. This test simulates
// that state by rolling back migration 0013, inserting pre-migration data,
// and re-running the migration. Orphan job rows (no matching
// flow_element_instance) must keep the column default (”).
func TestUpgradeBackfillsJobElementType(t *testing.T) {
	partition, conf, clientMgr, tStore, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()

	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-upgrade-job-element-type")

	migration := findMigration(t, "0013_job_element_type.up.sql")

	// Roll back migration 0013 so the database looks like a pre-0013 install.
	// This drops the job.element_type column.
	require.NoError(t, executeRollbackMigration(t.Context(), db, migration))

	// executeRollbackMigration only reverts the schema. Remove the migration
	// record so RunMigrations treats 0013 as pending again.
	_, err := db.ExecContext(t.Context(),
		"DELETE FROM migration WHERE name = ?", migration.Filename)
	require.NoError(t, err)

	// Insert a process definition and process instance so the FK constraints
	// on job and flow_element_instance are satisfied.
	const (
		processDefinitionKey = int64(9001)
		processInstanceKey   = int64(9002)
	)
	_, err = db.ExecContext(t.Context(),
		`INSERT INTO process_definition(key, version, bpmn_process_id, bpmn_data, bpmn_checksum, bpmn_process_name)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		processDefinitionKey, int64(1), "upgrade-test", "<bpmn/>", []byte{1}, "Upgrade Test",
	)
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(),
		`INSERT INTO process_instance(key, process_definition_key, created_at, state, variables, process_type)
		 VALUES (?, ?, ?, ?, ?, ?)`,
		processInstanceKey, processDefinitionKey, time.Now().UnixMilli(), int64(1), "{}", int64(0),
	)
	require.NoError(t, err)

	// Pre-migration flow_element_instance rows carry the element_type we
	// want the migration to copy onto the corresponding job rows. A job row
	// without a matching flow_element_instance must keep the column default.
	now := time.Now().UnixMilli()
	const (
		feiServiceTaskKey = int64(8001)
		feiUserTaskKey    = int64(8002)
		feiSendTaskKey    = int64(8003)
	)
	for _, fei := range []struct {
		key         int64
		elementID   string
		elementType string
	}{
		{feiServiceTaskKey, "ServiceTask_1", "ServiceTask"},
		{feiUserTaskKey, "UserTask_1", "UserTask"},
		{feiSendTaskKey, "SendTask_1", "SendTask"},
	} {
		_, err = db.ExecContext(t.Context(),
			`INSERT INTO flow_element_instance
			    (key, element_id, element_type, process_instance_key, created_at, execution_token_key, input_variables, output_variables)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			fei.key, fei.elementID, fei.elementType, processInstanceKey, now, fei.key, "{}", "{}",
		)
		require.NoError(t, err)
	}

	// Pre-migration job rows: the element_type column does not exist yet, so
	// inserts only cover the original schema columns.
	const (
		jobServiceTaskKey = int64(7001)
		jobUserTaskKey    = int64(7002)
		jobOrphanKey      = int64(7003)
		jobSendTaskKey    = int64(7004)
	)
	for _, job := range []struct {
		key                int64
		elementID          string
		elementInstanceKey int64
	}{
		{jobServiceTaskKey, "ServiceTask_1", feiServiceTaskKey},
		{jobUserTaskKey, "UserTask_1", feiUserTaskKey},
		{jobOrphanKey, "OrphanTask_1", int64(7777)},
		{jobSendTaskKey, "SendTask_1", feiSendTaskKey},
	} {
		_, err = db.ExecContext(t.Context(),
			`INSERT INTO job
			    (key, element_id, element_instance_key, process_instance_key, type, state, created_at, input_variables, execution_token)
			 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			job.key, job.elementID, job.elementInstanceKey, processInstanceKey,
			"", int64(1), now, "{}", job.elementInstanceKey,
		)
		require.NoError(t, err)
	}

	// Re-run pending migrations through the production migration path. This
	// adds job.element_type and backfills it from matching flow-element rows.
	require.NoError(t, db.RunMigrations(t.Context()))

	// Verify the migration is now recorded.
	appliedMigrations, err := db.Queries.GetMigrations(t.Context())
	require.NoError(t, err)
	require.Contains(t, migrationNames(appliedMigrations), migration.Filename,
		"migration 0013 should be recorded after upgrade")

	// Verify the column exists and was backfilled correctly.
	assertJobElementType := func(t *testing.T, jobKey int64, expected string) {
		t.Helper()
		var elementType string
		err := db.QueryRowContext(t.Context(),
			"SELECT element_type FROM job WHERE key = ?", jobKey,
		).Scan(&elementType)
		require.NoError(t, err)
		require.Equal(t, expected, elementType,
			"job %d should have element_type=%q after upgrade backfill", jobKey, expected)
	}

	assertJobElementType(t, jobServiceTaskKey, "ServiceTask")
	assertJobElementType(t, jobUserTaskKey, "UserTask")
	assertJobElementType(t, jobSendTaskKey, "SendTask")
	// Orphan job (no matching flow_element_instance) must keep DEFAULT ''.
	assertJobElementType(t, jobOrphanKey, "")
}

func migrationNames(migrations []sql.Migration) []string {
	names := make([]string, 0, len(migrations))
	for _, m := range migrations {
		names = append(names, m.Name)
	}
	return names
}

func TestDataCleanup(t *testing.T) {
	partition, conf, clientMgr, tStore, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()

	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-data-cleanup")
	const cleanupBatchSize = 10

	data := `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="Simple_Task_Process%d" name="aName" isExecutable="true"></bpmn:process></xml>`

	r := db.GenerateId()
	pd := runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("id-%d", r),
		Version:       1,
		Key:           r,
		BpmnData:      fmt.Sprintf(data, r),
		BpmnChecksum:  [16]byte{1},
	}
	err := db.SaveProcessDefinition(t.Context(), pd)
	assert.NoError(t, err)

	createTestData := func(ctx context.Context, idArr *[]int64) {
		var historyTTLSec *int64
		if historyTTL, found := appcontext.HistoryTTLFromContext(ctx); found {
			ttl := int64(historyTTL.Seconds())
			historyTTLSec = &ttl
		}

		r := db.GenerateId()
		*idArr = append(*idArr, r)
		inst1 := runtime.DefaultProcessInstance{
			ProcessInstanceData: runtime.ProcessInstanceData{
				Definition:     &pd,
				Key:            r,
				VariableHolder: runtime.VariableHolder{},
				CreatedAt:      time.Now(),
				State:          runtime.ActivityStateReady,
				HistoryTTLSec:  historyTTLSec,
			},
		}
		err = db.SaveProcessInstance(ctx, &inst1)
		assert.NoError(t, err)
		inst1.ProcessInstance().State = runtime.ActivityStateActive
		err = db.SaveProcessInstance(ctx, &inst1)
		assert.NoError(t, err)

		token := runtime.ExecutionToken{
			Key:                r + 50,
			ElementInstanceKey: r + 60,
			ElementId:          "test-64654",
			ProcessInstanceKey: inst1.ProcessInstance().Key,
			State:              runtime.TokenStateRunning,
		}
		err = db.SaveToken(t.Context(), token)
		assert.NoError(t, err)

		messageSub := &runtime.TokenMessageSubscription{
			Token:              token,
			ProcessInstanceKey: inst1.ProcessInstance().Key,
			CorrelationKey:     "cor-1",
			MessageSubscriptionData: runtime.MessageSubscriptionData{
				Key:                  r + 70,
				ElementId:            "message-sub",
				ProcessDefinitionKey: pd.Key,
				Name:                 "name",
				State:                runtime.ActivityStateActive,
				CreatedAt:            time.Now(),
			},
		}
		err = db.SaveMessageSubscription(ctx, messageSub)
		assert.NoError(t, err)

		incident := runtime.Incident{
			Key:                r + 100,
			ElementInstanceKey: r + 101,
			ElementId:          "something-465",
			ProcessInstanceKey: inst1.ProcessInstance().Key,
			Message:            "something went wrong",
			CreatedAt:          time.Now(),
			Token:              token,
		}
		err = db.SaveIncident(ctx, incident)
		assert.NoError(t, err)

		errorSubscription := runtime.ErrorSubscription{
			Key:                  r + 110,
			ElementInstanceKey:   r + 111,
			ElementId:            "error-catch-465",
			ProcessDefinitionKey: pd.Key,
			ProcessInstanceKey:   inst1.ProcessInstance().Key,
			State:                runtime.ErrorStateCreated,
			CreatedAt:            time.Now(),
			Token:                token,
		}
		err = db.SaveErrorSubscription(ctx, errorSubscription)
		assert.NoError(t, err)

		r2 := db.GenerateId()
		*idArr = append(*idArr, r2)
		inst2 := runtime.SubProcessInstance{
			ParentProcessExecutionToken:           token,
			ParentProcessTargetElementInstanceKey: token.ElementInstanceKey,
			ParentProcessTargetElementId:          token.ElementId,
			ProcessInstanceData: runtime.ProcessInstanceData{
				Definition:     &pd,
				Key:            r2,
				VariableHolder: runtime.VariableHolder{},
				CreatedAt:      time.Now(),
				State:          runtime.ActivityStateReady,
				HistoryTTLSec:  historyTTLSec,
			},
		}
		err = db.SaveProcessInstance(ctx, &inst2)
		assert.NoError(t, err)
		inst2.ProcessInstance().State = runtime.ActivityStateActive
		err = db.SaveProcessInstance(ctx, &inst2)
		assert.NoError(t, err)
		inst2.ProcessInstance().State = runtime.ActivityStateCompleted
		err = db.SaveProcessInstance(ctx, &inst2)
		assert.NoError(t, err)

		timer := runtime.Timer{
			ElementId:            "timer-elem",
			Key:                  r2 + 80,
			ElementInstanceKey:   new(r2 + 81),
			ProcessDefinitionKey: pd.Key,
			ProcessInstanceKey:   new(inst2.ProcessInstance().Key),
			TimerState:           runtime.TimerStateCreated,
			CreatedAt:            time.Now(),
			DueAt:                time.Now().Add(1 * time.Hour),
			Duration:             1 * time.Hour,
			Token:                &token,
		}
		err = db.SaveTimer(ctx, timer)
		assert.NoError(t, err)

		job := runtime.Job{
			ElementId:          "job-123",
			ElementInstanceKey: r2 + 91,
			ProcessInstanceKey: inst2.ProcessInstance().Key,
			Key:                r2 + 90,
			State:              runtime.ActivityStateActive,
			Type:               "test-job",
			InputVariables:     map[string]any{"foo": "bar"},
			CreatedAt:          time.Now(),
			Token:              token,
		}
		err = db.SaveJob(ctx, job)
		assert.NoError(t, err)
		err = db.SaveJobFailure(ctx, runtime.JobFailure{
			Key:                r2 + 95,
			JobKey:             job.Key,
			ProcessInstanceKey: inst2.ProcessInstance().Key,
			Attempt:            1,
			FailedAt:           time.Now(),
			Message:            "payment service unavailable",
		})
		assert.NoError(t, err)

		err = db.SaveElementScope(ctx, runtime.ElementScope{
			ElementInstanceKey: job.ElementInstanceKey,
			ProcessInstanceKey: inst2.ProcessInstance().Key,
			Phase:              runtime.ElementPhaseActive,
		})
		assert.NoError(t, err)

		flowHist := runtime.FlowElementInstance{
			Key:                job.Key,
			ProcessInstanceKey: inst2.ProcessInstance().Key,
			ElementId:          "job-123",
			CreatedAt:          job.CreatedAt,
		}
		err = db.SaveFlowElementInstance(ctx, flowHist)
		assert.NoError(t, err)

		err = db.IncrementFlowNodeCount(ctx, inst1.ProcessInstance().Key)
		assert.NoError(t, err)
		err = db.IncrementFlowNodeCount(ctx, inst2.ProcessInstance().Key)
		assert.NoError(t, err)
	}

	idsToBeDeleted := []int64{}
	idsToKeep := []int64{}
	idsWithoutTTL := []int64{}
	for i := range cleanupBatchSize {
		ctx := t.Context()
		if i < cleanupBatchSize/2 {
			ctx = appcontext.WithHistoryTTL(ctx, types.TTL(time.Hour))
			createTestData(ctx, &idsToKeep)
		} else {
			ctx = appcontext.WithHistoryTTL(ctx, types.TTL(time.Second))
			createTestData(ctx, &idsToBeDeleted)
		}
	}
	// Instances created without a history TTL must be retained forever.
	createTestData(t.Context(), &idsWithoutTTL)

	findInactiveIDs := func(at time.Time) ([]int64, error) {
		return db.Queries.FindInactiveInstancesToDelete(t.Context(), sql.FindInactiveInstancesToDeleteParams{
			CurrUnix: ssql.NullInt64{
				Int64: at.Unix(),
				Valid: true,
			},
			Limit: 100000,
		})
	}

	inactiveIDs, err := findInactiveIDs(time.Now())
	assert.NoError(t, err)
	assert.Equal(t, 0, len(inactiveIDs))
	activeBeforeCleanup, err := db.Queries.FindActiveInstances(t.Context())
	assert.NoError(t, err)

	cleanupTriggered, err := db.dataCleanupWithLimit(t.Context(), time.Now(), cleanupBatchSize)
	assert.NoError(t, err)
	assert.False(t, cleanupTriggered)

	activeAfterCleanup, err := db.Queries.FindActiveInstances(t.Context())
	assert.NoError(t, err)
	assert.Equal(t, activeBeforeCleanup, activeAfterCleanup)

	idsToComplete := slices.Concat(idsToBeDeleted, idsToKeep, idsWithoutTTL)
	for _, id := range idsToComplete {
		pi, err := db.FindProcessInstanceByKey(t.Context(), id)
		assert.NoError(t, err)
		pi.ProcessInstance().State = runtime.ActivityStateCompleted
		err = db.SaveProcessInstance(t.Context(), pi)
		assert.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		inactiveIDs, err = findInactiveIDs(time.Now())
		return err == nil && int64SlicesMatch(inactiveIDs, idsToBeDeleted)
	}, 10*time.Second, 100*time.Millisecond)
	assert.ElementsMatch(t, idsToBeDeleted, inactiveIDs)

	// Verify that cleanup also processes a partially filled batch.
	require.Eventually(t, func() bool {
		cleanupTriggered, err = db.dataCleanupWithLimit(t.Context(), time.Now(), len(idsToBeDeleted)+1)
		return err == nil && cleanupTriggered
	}, 10*time.Second, 100*time.Millisecond)

	inactiveIDs, err = findInactiveIDs(time.Now())
	require.NoError(t, err)
	require.Empty(t, inactiveIDs)
	// Each createTestData call creates two instances and one row per history table.
	remainingCalls := int64((len(idsToKeep) + len(idsWithoutTTL)) / 2)
	count := queryCount(t, db, "select count(*) from process_instance")
	require.Equal(t, int64(len(idsToKeep)+len(idsWithoutTTL)), count)
	count = queryCount(t, db, "select count(*) from message_subscription")
	require.Equal(t, remainingCalls, count)
	count = queryCount(t, db, "select count(*) from timer")
	require.Equal(t, remainingCalls, count)
	count = queryCount(t, db, "select count(*) from job")
	require.Equal(t, remainingCalls, count)
	count = queryCount(t, db, "select count(*) from job_failure")
	require.Equal(t, remainingCalls, count, "the failures of a job are deleted with the job")
	count = queryCount(t, db, "select count(*) from element_scope")
	require.Equal(t, remainingCalls, count, "the scope of an element instance its token never left is deleted with the instance")
	count = queryCount(t, db, "select count(*) from execution_token")
	require.Equal(t, remainingCalls, count)
	count = queryCount(t, db, "select count(*) from flow_element_instance")
	require.Equal(t, remainingCalls, count)
	count = queryCount(t, db, "select count(*) from incident")
	require.Equal(t, remainingCalls, count)
	count = queryCount(t, db, "select count(*) from error_subscription")
	require.Equal(t, remainingCalls, count)
	// The flow node counter lives on process_instance; counters of deleted instances must be gone
	// together with their instance rows.
	count = queryCount(t, db, "select count(*) from process_instance where flow_node_count >= 0")
	require.Equal(t, int64(len(idsToKeep)+len(idsWithoutTTL)), count)
	rows, err := db.QueryContext(t.Context(), "select key from process_instance")
	require.NoError(t, err)
	var counterProcessInstanceKeys []int64
	for rows.Next() {
		var processInstanceKey int64
		require.NoError(t, rows.Scan(&processInstanceKey))
		counterProcessInstanceKeys = append(counterProcessInstanceKeys, processInstanceKey)
	}
	require.NoError(t, rows.Close())
	require.ElementsMatch(t, slices.Concat(idsToKeep, idsWithoutTTL), counterProcessInstanceKeys)

	// Should delete only one instance.
	cleanupTriggered, err = db.dataCleanupWithLimit(t.Context(), time.Now().Add(2*time.Hour), 1)
	assert.NoError(t, err)
	assert.True(t, cleanupTriggered)

	inactiveIDs, err = findInactiveIDs(time.Now())
	require.NoError(t, err)
	require.Empty(t, inactiveIDs)
	count = queryCount(t, db, "select count(*) from process_instance")
	require.Equal(t, int64(len(idsToKeep)+len(idsWithoutTTL)-1), count)

	sumHistoryRows := func() int64 {
		return queryCount(t, db, "select count(*) from message_subscription") +
			queryCount(t, db, "select count(*) from timer") +
			queryCount(t, db, "select count(*) from job") +
			queryCount(t, db, "select count(*) from job_failure") +
			queryCount(t, db, "select count(*) from execution_token") +
			queryCount(t, db, "select count(*) from flow_element_instance") +
			queryCount(t, db, "select count(*) from incident") +
			queryCount(t, db, "select count(*) from error_subscription")
	}
	// The deleted instance is the newest deletable one: the child of the last
	// idsToKeep call, which owns 4 history rows (timer, job, job failure, flow element).
	require.Equal(t, remainingCalls*8-4, sumHistoryRows())

	// Instances without a TTL must never be cleaned up, no matter how far in
	// the future the cleanup runs.
	cleanupTriggered, err = db.dataCleanupWithLimit(t.Context(), time.Now().Add(2*time.Hour), defaultHistoryDeleteBatchSize)
	require.NoError(t, err)
	require.True(t, cleanupTriggered)

	inactiveIDs, err = findInactiveIDs(time.Now().Add(1000 * time.Hour))
	require.NoError(t, err)
	require.Empty(t, inactiveIDs)
	count = queryCount(t, db, "select count(*) from process_instance")
	require.Equal(t, int64(len(idsWithoutTTL)), count)
	require.Equal(t, int64(len(idsWithoutTTL)/2*8), sumHistoryRows())
}

// TestWaitingJobsLeaveOutJobsWaitingOutABackoff shows the query a partition
// leader distributes jobs from hands out a job waiting out a retry backoff only
// once its deadline passed on the clock the leader passes in.
func TestThePagesOfAnInstancesJobsComeInTheOrderOfTheirKeysWithTheTotalOfTheInstance(t *testing.T) {
	partition, conf, clientMgr, tStore, server := prepareTestSetup(t, false)
	defer func() {
		require.NoError(t, partition.Stop())
		require.NoError(t, server.Close())
	}()
	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-instance-job-pages-db")

	definitionKey := db.GenerateId()
	pd := runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("instance-job-pages-%d", definitionKey),
		Version:       1,
		Key:           definitionKey,
		BpmnData:      fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="Instance_Job_Pages_Process%d" name="aName" isExecutable="true"></bpmn:process></xml>`, definitionKey),
		BpmnChecksum:  [16]byte{4},
	}
	require.NoError(t, db.SaveProcessDefinition(t.Context(), pd))
	saveInstance := func() int64 {
		instance := runtime.DefaultProcessInstance{
			ProcessInstanceData: runtime.ProcessInstanceData{
				Definition:     &pd,
				Key:            db.GenerateId(),
				VariableHolder: runtime.VariableHolder{},
				CreatedAt:      time.Now(),
				State:          runtime.ActivityStateActive,
			},
		}
		require.NoError(t, db.SaveProcessInstance(t.Context(), &instance))
		return instance.Key
	}
	saveJob := func(key int64, instanceKey int64) {
		token := runtime.ExecutionToken{Key: key, ElementInstanceKey: key, ProcessInstanceKey: instanceKey, State: runtime.TokenStateWaiting}
		require.NoError(t, db.SaveToken(t.Context(), token))
		require.NoError(t, db.SaveJob(t.Context(), runtime.Job{
			ElementId:          "task",
			ElementInstanceKey: key,
			ProcessInstanceKey: instanceKey,
			Key:                key,
			Type:               "paged",
			State:              runtime.ActivityStateActive,
			CreatedAt:          time.Now(),
			Token:              token,
		}))
	}
	paged, other := saveInstance(), saveInstance()
	keys := []int64{db.GenerateId(), db.GenerateId(), db.GenerateId(), db.GenerateId(), db.GenerateId()}
	// stored in another order than that of their keys, and among the jobs of another instance
	for _, i := range []int{3, 0, 4} {
		saveJob(keys[i], paged)
	}
	saveJob(db.GenerateId(), other)
	for _, i := range []int{2, 1} {
		saveJob(keys[i], paged)
	}

	page := func(number int64) (jobKeys []int64, totals []int64) {
		rows, err := db.Queries.FindProcessInstanceJobs(t.Context(), sql.FindProcessInstanceJobsParams{
			ProcessInstanceKey: paged,
			Size:               2,
			Offset:             2 * (number - 1),
		})
		require.NoError(t, err)
		for _, row := range rows {
			jobKeys = append(jobKeys, row.Job.Key)
			totals = append(totals, row.TotalCount)
		}
		return jobKeys, totals
	}
	first, totalsOfFirst := page(1)
	second, _ := page(2)
	third, totalsOfThird := page(3)
	beyond, _ := page(4)

	assert.Equal(t, keys[0:2], first)
	assert.Equal(t, keys[2:4], second)
	assert.Equal(t, keys[4:5], third)
	assert.Empty(t, beyond)
	assert.Equal(t, []int64{5, 5}, totalsOfFirst, "every row carries the number of jobs of the instance, not of the page or the table")
	assert.Equal(t, []int64{5}, totalsOfThird)
}

func TestWaitingJobsLeaveOutJobsWaitingOutABackoff(t *testing.T) {
	partition, conf, clientMgr, tStore, server := prepareTestSetup(t, false)
	defer func() {
		require.NoError(t, partition.Stop())
		require.NoError(t, server.Close())
	}()
	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-waiting-jobs-backoff-db")

	data := `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="Waiting_Jobs_Backoff_Process%d" name="aName" isExecutable="true"></bpmn:process></xml>`
	definitionKey := db.GenerateId()
	pd := runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("waiting-jobs-backoff-%d", definitionKey),
		Version:       1,
		Key:           definitionKey,
		BpmnData:      fmt.Sprintf(data, definitionKey),
		BpmnChecksum:  [16]byte{3},
	}
	require.NoError(t, db.SaveProcessDefinition(t.Context(), pd))
	instance := runtime.DefaultProcessInstance{
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &pd,
			Key:            db.GenerateId(),
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateActive,
		},
	}
	require.NoError(t, db.SaveProcessInstance(t.Context(), &instance))

	now := time.Now()
	jobType := fmt.Sprintf("backoff-%d", definitionKey)
	saveJob := func(retryAt *time.Time) int64 {
		key := db.GenerateId()
		token := runtime.ExecutionToken{Key: key, ElementInstanceKey: key, ProcessInstanceKey: instance.Key, State: runtime.TokenStateWaiting}
		require.NoError(t, db.SaveToken(t.Context(), token))
		require.NoError(t, db.SaveJob(t.Context(), runtime.Job{
			ElementId:          "task",
			ElementInstanceKey: key,
			ProcessInstanceKey: instance.Key,
			Key:                key,
			Type:               jobType,
			State:              runtime.ActivityStateActive,
			CreatedAt:          now,
			Token:              token,
			Retries:            2,
			RetryAt:            retryAt,
		}))
		return key
	}
	inBackoff := saveJob(new(now.Add(time.Hour)))
	backoffPassed := saveJob(new(now.Add(-time.Second)))
	neverFailed := saveJob(nil)

	waitingKeys := func(at time.Time) []int64 {
		jobs, err := db.Queries.GetWaitingJobs(t.Context(), sql.GetWaitingJobsParams{
			Type:    []string{jobType},
			KeySkip: []int64{0},
			Now:     at.UnixMilli(),
			Limit:   10,
		})
		require.NoError(t, err)
		keys := make([]int64, len(jobs))
		for i, job := range jobs {
			keys[i] = job.Key
		}
		return keys
	}
	assert.ElementsMatch(t, []int64{backoffPassed, neverFailed}, waitingKeys(now))
	assert.ElementsMatch(t, []int64{inBackoff, backoffPassed, neverFailed}, waitingKeys(now.Add(2*time.Hour)),
		"once the deadline passed the job is deliverable again")
}

// TestAStoredDefinitionWithARetriesValueTheEngineNeverReadIsStillRead shows
// the reads of a stored definition do not apply the deployment checks: an
// engine which did not read zenbpm:taskDefinition retries yet stored any value,
// and the instances of such a definition must keep running after the upgrade.
func TestAStoredDefinitionWithARetriesValueTheEngineNeverReadIsStillRead(t *testing.T) {
	partition, conf, clientMgr, tStore, server := prepareTestSetup(t, false)
	defer func() {
		require.NoError(t, partition.Stop())
		require.NoError(t, server.Close())
	}()
	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-stored-definition-unread-retries-db")

	definitionKey := db.GenerateId()
	processID := fmt.Sprintf("unread-retries-%d", definitionKey)
	data := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zenbpm="http://zenbpm.pbinitiative.org/1.0" id="Definitions_%s">
  <bpmn:process id="%s" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>to-task</bpmn:outgoing></bpmn:startEvent>
    <bpmn:serviceTask id="task">
      <bpmn:extensionElements><zenbpm:taskDefinition type="charge-card" retries="${retries}" /></bpmn:extensionElements>
      <bpmn:incoming>to-task</bpmn:incoming>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow id="to-task" sourceRef="start" targetRef="task" />
  </bpmn:process>
</bpmn:definitions>`, processID, processID)
	require.NoError(t, db.SaveProcessDefinition(t.Context(), runtime.ProcessDefinition{
		BpmnProcessId: processID,
		Version:       1,
		Key:           definitionKey,
		BpmnData:      data,
		BpmnChecksum:  [16]byte{7},
	}))

	byKey, err := db.FindProcessDefinitionByKey(t.Context(), definitionKey)
	require.NoError(t, err, "the definition an older engine stored must load")
	assert.Equal(t, "${retries}", byKey.Definitions.Process.GetInternalTaskById("task").GetTaskDefinition().Retries)
	byID, err := db.FindProcessDefinitionsById(t.Context(), processID)
	require.NoError(t, err, "every version of the process must load, or a corrected one cannot be deployed")
	require.Len(t, byID, 1)
	assert.Equal(t, definitionKey, byID[0].Key)
}

// TestAJobWhoseStoredBackoffCannotBeReadIsStillRead shows a retry backoff
// column the engine no longer understands, as after a change of its format,
// does not keep the job from being read: the policy reads as none and the
// engine default applies.
func TestAJobWhoseStoredBackoffCannotBeReadIsStillRead(t *testing.T) {
	partition, conf, clientMgr, tStore, server := prepareTestSetup(t, false)
	defer func() {
		require.NoError(t, partition.Stop())
		require.NoError(t, server.Close())
	}()
	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-unreadable-backoff-db")

	definitionKey := db.GenerateId()
	pd := runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("unreadable-backoff-%d", definitionKey),
		Version:       1,
		Key:           definitionKey,
		BpmnData:      `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="p" isExecutable="true"></bpmn:process></xml>`,
		BpmnChecksum:  [16]byte{4},
	}
	require.NoError(t, db.SaveProcessDefinition(t.Context(), pd))
	instance := runtime.DefaultProcessInstance{
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &pd,
			Key:            db.GenerateId(),
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateActive,
		},
	}
	require.NoError(t, db.SaveProcessInstance(t.Context(), &instance))
	jobKey := db.GenerateId()
	token := runtime.ExecutionToken{Key: jobKey, ElementInstanceKey: jobKey, ProcessInstanceKey: instance.Key, State: runtime.TokenStateWaiting}
	require.NoError(t, db.SaveToken(t.Context(), token))
	require.NoError(t, db.SaveJob(t.Context(), runtime.Job{
		ElementId:          "task",
		ElementInstanceKey: jobKey,
		ProcessInstanceKey: instance.Key,
		Key:                jobKey,
		Type:               "charge-card",
		State:              runtime.ActivityStateActive,
		CreatedAt:          time.Now(),
		Token:              token,
		Retries:            2,
		RetryBackoff:       []time.Duration{10 * time.Second},
	}))
	_, err := db.ExecContext(t.Context(), "UPDATE job SET retry_backoff = ? WHERE key = ?", "PT10.5S", jobKey)
	require.NoError(t, err)

	byKey, err := db.FindJobByJobKey(t.Context(), jobKey)
	require.NoError(t, err)
	assert.Nil(t, byKey.RetryBackoff, "the unreadable policy reads as none")
	pending, err := db.FindPendingProcessInstanceJobs(t.Context(), instance.Key)
	require.NoError(t, err, "the reads which end an instance must not fail on one row")
	require.Len(t, pending, 1)
	assert.Nil(t, pending[0].RetryBackoff)
}

// TestFindJobsSortsByCreatedAt shows the listing of jobs sorted by createdAt,
// as GET /v1/jobs asks for it, follows the time of creation and not the key:
// the jobs here were created in another order than their keys were drawn.
func TestFindJobsSortsByCreatedAt(t *testing.T) {
	partition, conf, clientMgr, tStore, server := prepareTestSetup(t, false)
	defer func() {
		require.NoError(t, partition.Stop())
		require.NoError(t, server.Close())
	}()
	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-find-jobs-sort-db")

	definitionKey := db.GenerateId()
	pd := runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("find-jobs-sort-%d", definitionKey),
		Version:       1,
		Key:           definitionKey,
		BpmnData:      `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="p" isExecutable="true"></bpmn:process></xml>`,
		BpmnChecksum:  [16]byte{5},
	}
	require.NoError(t, db.SaveProcessDefinition(t.Context(), pd))
	instance := runtime.DefaultProcessInstance{
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &pd,
			Key:            db.GenerateId(),
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateActive,
		},
	}
	require.NoError(t, db.SaveProcessInstance(t.Context(), &instance))

	// keys ascending, created second, third and first
	createdAt := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	offsets := []time.Duration{time.Second, 2 * time.Second, 0}
	jobKeys := make([]int64, len(offsets))
	for i, offset := range offsets {
		jobKey := db.GenerateId()
		jobKeys[i] = jobKey
		token := runtime.ExecutionToken{Key: jobKey, ElementInstanceKey: jobKey, ProcessInstanceKey: instance.Key, State: runtime.TokenStateWaiting}
		require.NoError(t, db.SaveToken(t.Context(), token))
		require.NoError(t, db.SaveJob(t.Context(), runtime.Job{
			ElementId:          "task",
			ElementInstanceKey: jobKey,
			ProcessInstanceKey: instance.Key,
			Key:                jobKey,
			Type:               "sorted-job",
			State:              runtime.ActivityStateActive,
			CreatedAt:          createdAt.Add(offset),
			Token:              token,
			Retries:            1,
		}))
	}
	// the premise: sorted by key the jobs come in another order than by creation,
	// and the fallback of an unknown sort, the key descending, matches neither
	require.True(t, slices.IsSorted(jobKeys), "keys are drawn ascending")

	findSorted := func(order public.GetJobsParamsSortOrder) []int64 {
		t.Helper()
		sort := sql.SortString(&order, new(public.GetJobsParamsSortByCreatedAt))
		rows, err := db.Queries.FindJobs(t.Context(), sql.FindJobsParams{
			Sort:               ssql.NullString{String: string(*sort), Valid: true},
			ProcessInstanceKey: ssql.NullInt64{Int64: instance.Key, Valid: true},
			Offset:             0,
			Limit:              10,
		})
		require.NoError(t, err)
		keys := make([]int64, len(rows))
		for i, row := range rows {
			keys[i] = row.Job.Key
		}
		return keys
	}

	assert.Equal(t, []int64{jobKeys[2], jobKeys[0], jobKeys[1]}, findSorted(public.GetJobsParamsSortOrderAsc),
		"oldest first")
	assert.Equal(t, []int64{jobKeys[1], jobKeys[0], jobKeys[2]}, findSorted(public.GetJobsParamsSortOrderDesc),
		"newest first")
}

// TestFindProcessDefinitionsSortsByNameAndIncidentCount shows the process
// definitions sorted by name, as GET /v1/process-definitions and its
// statistics ask for it, follow the process name, and their statistics sorted
// by incidentCount follow the instances with an open incident; neither falls
// back to the key. The definitions are named and failed in another order than
// their keys were drawn.
func TestFindProcessDefinitionsSortsByNameAndIncidentCount(t *testing.T) {
	partition, conf, clientMgr, tStore, server := prepareTestSetup(t, false)
	defer func() {
		require.NoError(t, partition.Stop())
		require.NoError(t, server.Close())
	}()
	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-find-definitions-sort-db")

	// keys ascending; named second, third and first; with 2, 0 and 1 instances with an incident
	names := []string{"Billing", "Shipping", "Approval"}
	incidentInstances := []int{2, 0, 1}
	definitionKeys := make([]int64, len(names))
	for i, name := range names {
		definitionKey := db.GenerateId()
		definitionKeys[i] = definitionKey
		definition := runtime.ProcessDefinition{
			BpmnProcessId:   fmt.Sprintf("sorted-definition-%d", definitionKey),
			BpmnProcessName: name,
			Version:         1,
			Key:             definitionKey,
			BpmnData:        `<bpmn:process id="sorted-definition" isExecutable="true"></bpmn:process>`,
			BpmnChecksum:    [16]byte{byte(i + 6)},
		}
		require.NoError(t, db.SaveProcessDefinition(t.Context(), definition))
		for range incidentInstances[i] {
			instance := runtime.DefaultProcessInstance{
				ProcessInstanceData: runtime.ProcessInstanceData{
					Definition:     &definition,
					Key:            db.GenerateId(),
					VariableHolder: runtime.VariableHolder{},
					CreatedAt:      time.Now(),
					State:          runtime.ActivityStateFailed,
				},
			}
			require.NoError(t, db.SaveProcessInstance(t.Context(), &instance))
			token := runtime.ExecutionToken{Key: db.GenerateId(), ElementInstanceKey: db.GenerateId(), ProcessInstanceKey: instance.Key, State: runtime.TokenStateFailed}
			require.NoError(t, db.SaveToken(t.Context(), token))
			require.NoError(t, db.SaveIncident(t.Context(), runtime.Incident{
				Key:                db.GenerateId(),
				ElementInstanceKey: token.ElementInstanceKey,
				ElementId:          "task",
				ProcessInstanceKey: instance.Key,
				Message:            "failed",
				CreatedAt:          time.Now(),
				Token:              token,
			}))
		}
	}
	require.True(t, slices.IsSorted(definitionKeys), "keys are drawn ascending")
	byKeys := func(order ...int) []int64 {
		keys := make([]int64, len(order))
		for i, index := range order {
			keys[i] = definitionKeys[index]
		}
		return keys
	}

	findByName := func(order public.GetProcessDefinitionsParamsSortOrder) []int64 {
		t.Helper()
		sort := sql.SortString(&order, new(public.GetProcessDefinitionsParamsSortByName))
		rows, err := db.Queries.FindProcessDefinitions(t.Context(), sql.FindProcessDefinitionsParams{
			Sort:   ssql.NullString{String: string(*sort), Valid: true},
			Offset: 0,
			Limit:  10,
		})
		require.NoError(t, err)
		keys := make([]int64, len(rows))
		for i, row := range rows {
			keys[i] = row.Key
		}
		return keys
	}
	assert.Equal(t, byKeys(2, 0, 1), findByName(public.GetProcessDefinitionsParamsSortOrderAsc), "names ascending")
	assert.Equal(t, byKeys(1, 0, 2), findByName(public.GetProcessDefinitionsParamsSortOrderDesc), "names descending")

	findStatistics := func(sortBy public.GetProcessDefinitionStatisticsParamsSortBy, order public.GetProcessDefinitionStatisticsParamsSortOrder) []int64 {
		t.Helper()
		sort := sql.SortString(&order, &sortBy)
		rows, err := db.Queries.FindProcessDefinitionStatistics(t.Context(), sql.FindProcessDefinitionStatisticsParams{
			Sort:   ssql.NullString{String: string(*sort), Valid: true},
			Offset: 0,
			Limit:  10,
		})
		require.NoError(t, err)
		keys := make([]int64, len(rows))
		for i, row := range rows {
			keys[i] = row.Key
		}
		return keys
	}
	assert.Equal(t, byKeys(1, 2, 0),
		findStatistics(public.GetProcessDefinitionStatisticsParamsSortByIncidentCount, public.GetProcessDefinitionStatisticsParamsSortOrderAsc),
		"fewest instances with an incident first")
	assert.Equal(t, byKeys(0, 2, 1),
		findStatistics(public.GetProcessDefinitionStatisticsParamsSortByIncidentCount, public.GetProcessDefinitionStatisticsParamsSortOrderDesc),
		"most instances with an incident first")
	assert.Equal(t, byKeys(2, 0, 1),
		findStatistics(public.GetProcessDefinitionStatisticsParamsSortByName, public.GetProcessDefinitionStatisticsParamsSortOrderAsc),
		"the statistics sort by name as well")
}

// TestADeliveryIsRecordedOnlyForAJobWhichStillWaitsAsLoaded shows the write
// which records the deliveries of a round raises the token of a job only while
// the job still waits for a worker and nobody recorded another delivery of it
// since it was loaded; the others are left out, so that they are not handed out.
// Deliveries withdrawn before they were sent give their tokens back, in one
// write, only while each is still the job's latest.
func TestADeliveryIsRecordedOnlyForAJobWhichStillWaitsAsLoaded(t *testing.T) {
	partition, conf, clientMgr, tStore, server := prepareTestSetup(t, false)
	defer func() {
		require.NoError(t, partition.Stop())
		require.NoError(t, server.Close())
	}()
	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-record-job-deliveries-db")

	definitionKey := db.GenerateId()
	pd := runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("record-deliveries-%d", definitionKey),
		Version:       1,
		Key:           definitionKey,
		BpmnData:      `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="p" isExecutable="true"></bpmn:process>`,
		BpmnChecksum:  [16]byte{5},
	}
	require.NoError(t, db.SaveProcessDefinition(t.Context(), pd))
	instance := runtime.DefaultProcessInstance{
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &pd,
			Key:            db.GenerateId(),
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateActive,
		},
	}
	require.NoError(t, db.SaveProcessInstance(t.Context(), &instance))
	saveJob := func(state runtime.ActivityState, deliveryToken int64, retryAt *time.Time) sql.Job {
		key := db.GenerateId()
		token := runtime.ExecutionToken{Key: key, ElementInstanceKey: key, ProcessInstanceKey: instance.Key, State: runtime.TokenStateWaiting}
		require.NoError(t, db.SaveToken(t.Context(), token))
		require.NoError(t, db.SaveJob(t.Context(), runtime.Job{
			ElementId:          "task",
			ElementInstanceKey: key,
			ProcessInstanceKey: instance.Key,
			Key:                key,
			Type:               "charge-card",
			State:              state,
			CreatedAt:          time.Now(),
			Token:              token,
			Retries:            1,
			DeliveryToken:      deliveryToken,
			RetryAt:            retryAt,
		}))
		return sql.Job{Key: key, DeliveryToken: deliveryToken}
	}
	waiting := saveJob(runtime.ActivityStateActive, 4, nil)
	deliveredSinceLoaded := saveJob(runtime.ActivityStateActive, 1, nil)
	deliveredSinceLoaded.DeliveryToken = 0
	completed := saveJob(runtime.ActivityStateCompleted, 0, nil)
	// a backoff set after the load, as by retries given with the resolution of an incident
	inBackoffSinceLoaded := saveJob(runtime.ActivityStateActive, 0, new(time.Now().Add(time.Hour)))
	backoffPassed := saveJob(runtime.ActivityStateActive, 0, new(time.Now().Add(-time.Second)))

	recorded, err := db.RecordJobDeliveries(t.Context(), []sql.Job{waiting, deliveredSinceLoaded, completed, inBackoffSinceLoaded, backoffPassed})
	require.NoError(t, err)

	require.Len(t, recorded, 2)
	assert.Equal(t, waiting.Key, recorded[0].Key)
	assert.Equal(t, int64(5), recorded[0].DeliveryToken)
	assert.Equal(t, backoffPassed.Key, recorded[1].Key)
	storedTokens := map[int64]int64{}
	for _, job := range []sql.Job{waiting, deliveredSinceLoaded, completed, inBackoffSinceLoaded, backoffPassed} {
		stored, err := db.FindJobByJobKey(t.Context(), job.Key)
		require.NoError(t, err)
		storedTokens[job.Key] = stored.DeliveryToken
	}
	assert.Equal(t, map[int64]int64{
		waiting.Key:              5,
		deliveredSinceLoaded.Key: 1,
		completed.Key:            0,
		inBackoffSinceLoaded.Key: 0,
		backoffPassed.Key:        1,
	}, storedTokens)

	recorded, err = db.RecordJobDeliveries(t.Context(), nil)
	require.NoError(t, err)
	assert.Empty(t, recorded, "a round which reserved nothing writes nothing")

	withdrawn, err := db.WithdrawJobDeliveries(t.Context(), []sql.Job{
		{Key: waiting.Key, DeliveryToken: 5},
		{Key: deliveredSinceLoaded.Key, DeliveryToken: 5},
		{Key: backoffPassed.Key, DeliveryToken: 1},
	})
	require.NoError(t, err)
	assert.Equal(t, []sql.Job{{Key: waiting.Key, DeliveryToken: 4}, {Key: backoffPassed.Key, DeliveryToken: 0}}, withdrawn,
		"deliveries never sent give their tokens back in one write; a token which is not the job's latest is left alone")
	for key, token := range map[int64]int64{waiting.Key: 4, deliveredSinceLoaded.Key: 1, backoffPassed.Key: 0} {
		stored, err := db.FindJobByJobKey(t.Context(), key)
		require.NoError(t, err)
		assert.Equal(t, token, stored.DeliveryToken)
	}

	withdrawn, err = db.WithdrawJobDeliveries(t.Context(), nil)
	require.NoError(t, err)
	assert.Empty(t, withdrawn, "nothing to take back writes nothing")
}

func TestChildProcessInstanceInheritsParentHistoryTTL(t *testing.T) {
	partition, conf, clientMgr, tStore, _ := prepareTestSetup(t, false)
	defer func() {
		if err := partition.Stop(); err != nil {
			t.Logf("failed to stop partition: %s", err)
		}
	}()

	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-child-history-ttl")

	definition := runtime.ProcessDefinition{
		BpmnProcessId: "child-history-ttl-process",
		Version:       1,
		Key:           db.GenerateId(),
		BpmnData:      `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="child-history-ttl-process" name="child history ttl" isExecutable="true"></bpmn:process></xml>`,
		BpmnChecksum:  [16]byte{1},
	}
	require.NoError(t, db.SaveProcessDefinition(t.Context(), definition))

	parent := runtime.DefaultProcessInstance{
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &definition,
			Key:            db.GenerateId(),
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateReady,
		},
	}
	parentContext := appcontext.WithHistoryTTL(t.Context(), types.TTL(time.Hour))
	require.NoError(t, db.SaveProcessInstance(parentContext, &parent))

	parentRow, err := db.Queries.GetProcessInstance(t.Context(), parent.ProcessInstance().Key)
	require.NoError(t, err)
	require.True(t, parentRow.HistoryTtlSec.Valid)
	require.Equal(t, int64(time.Hour.Seconds()), parentRow.HistoryTtlSec.Int64)

	parentToken := runtime.ExecutionToken{
		Key:                db.GenerateId(),
		ElementInstanceKey: db.GenerateId(),
		ElementId:          "sub-process",
		ProcessInstanceKey: parent.ProcessInstance().Key,
		State:              runtime.TokenStateWaiting,
	}
	require.NoError(t, db.SaveToken(t.Context(), parentToken))

	child := runtime.SubProcessInstance{
		ParentProcessExecutionToken:           parentToken,
		ParentProcessTargetElementInstanceKey: parentToken.ElementInstanceKey,
		ParentProcessTargetElementId:          parentToken.ElementId,
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &definition,
			Key:            db.GenerateId(),
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateReady,
			HistoryTTLSec:  new(int64(time.Hour.Seconds())),
		},
	}
	childContext := appcontext.WithHistoryTTL(t.Context(), types.TTL(2*time.Hour))
	require.NoError(t, db.SaveProcessInstance(childContext, &child))

	childRow, err := db.Queries.GetProcessInstance(t.Context(), child.ProcessInstance().Key)
	require.NoError(t, err)
	require.True(t, childRow.HistoryTtlSec.Valid)
	require.Equal(t, int64(time.Hour.Seconds()), childRow.HistoryTtlSec.Int64)

	// A child instance whose parent had no TTL carries no TTL on its runtime object
	// either, and must not pick one up from the resuming request's context.
	childWithoutTTL := runtime.SubProcessInstance{
		ParentProcessExecutionToken:           parentToken,
		ParentProcessTargetElementInstanceKey: parentToken.ElementInstanceKey,
		ParentProcessTargetElementId:          parentToken.ElementId,
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &definition,
			Key:            db.GenerateId(),
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateReady,
		},
	}
	require.NoError(t, db.SaveProcessInstance(childContext, &childWithoutTTL))

	childWithoutTTLRow, err := db.Queries.GetProcessInstance(t.Context(), childWithoutTTL.ProcessInstance().Key)
	require.NoError(t, err)
	require.False(t, childWithoutTTLRow.HistoryTtlSec.Valid)
}

func TestSaveProcessInstanceExplicitBusinessKeyOverridesContext(t *testing.T) {
	partition, conf, clientMgr, tStore, _ := prepareTestSetup(t, false)
	defer func() {
		if err := partition.Stop(); err != nil {
			t.Logf("failed to stop partition: %s", err)
		}
	}()

	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-business-key-override")
	definition := runtime.ProcessDefinition{
		BpmnProcessId: "business-key-override-process",
		Version:       1,
		Key:           db.GenerateId(),
		BpmnData:      `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="business-key-override-process" isExecutable="true"></bpmn:process>`,
		BpmnChecksum:  [16]byte{1},
	}
	require.NoError(t, db.SaveProcessDefinition(t.Context(), definition))

	emptyBusinessKey := ""
	instance := runtime.DefaultProcessInstance{
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &definition,
			Key:            db.GenerateId(),
			BusinessKey:    &emptyBusinessKey,
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateReady,
		},
	}
	ctx := appcontext.WithBusinessKey(t.Context(), "context-business-key")
	require.NoError(t, db.SaveProcessInstance(ctx, &instance))

	row, err := db.Queries.GetProcessInstance(t.Context(), instance.ProcessInstance().Key)
	require.NoError(t, err)
	require.True(t, row.BusinessKey.Valid)
	assert.Equal(t, "", row.BusinessKey.String)
}

func TestSaveChildProcessInstanceDoesNotUseContextBusinessKey(t *testing.T) {
	partition, conf, clientMgr, tStore, _ := prepareTestSetup(t, false)
	defer func() {
		if err := partition.Stop(); err != nil {
			t.Logf("failed to stop partition: %s", err)
		}
	}()

	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-child-business-key-context")
	definition := runtime.ProcessDefinition{
		BpmnProcessId: "child-business-key-context-process",
		Version:       1,
		Key:           db.GenerateId(),
		BpmnData:      `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="child-business-key-context-process" isExecutable="true"></bpmn:process>`,
		BpmnChecksum:  [16]byte{1},
	}
	require.NoError(t, db.SaveProcessDefinition(t.Context(), definition))

	parent := runtime.DefaultProcessInstance{
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &definition,
			Key:            db.GenerateId(),
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateReady,
		},
	}
	require.NoError(t, db.SaveProcessInstance(t.Context(), &parent))

	parentToken := runtime.ExecutionToken{
		Key:                db.GenerateId(),
		ElementInstanceKey: db.GenerateId(),
		ElementId:          "sub-process",
		ProcessInstanceKey: parent.ProcessInstance().Key,
		State:              runtime.TokenStateWaiting,
	}
	require.NoError(t, db.SaveToken(t.Context(), parentToken))

	child := runtime.SubProcessInstance{
		ParentProcessExecutionToken:           parentToken,
		ParentProcessTargetElementInstanceKey: parentToken.ElementInstanceKey,
		ParentProcessTargetElementId:          parentToken.ElementId,
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &definition,
			Key:            db.GenerateId(),
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateReady,
		},
	}
	ctx := appcontext.WithBusinessKey(t.Context(), "context-business-key")
	require.NoError(t, db.SaveProcessInstance(ctx, &child))

	row, err := db.Queries.GetProcessInstance(t.Context(), child.ProcessInstance().Key)
	require.NoError(t, err)
	require.False(t, row.BusinessKey.Valid)
}

func queryCount(t *testing.T, db *DB, query string) int64 {
	row := db.QueryRowContext(t.Context(), query)
	var count int64
	err := row.Scan(&count)
	assert.NoError(t, err)
	return count
}

func int64SlicesMatch(left, right []int64) bool {
	if len(left) != len(right) {
		return false
	}
	counts := make(map[int64]int, len(left))
	for _, value := range left {
		counts[value]++
	}
	for _, value := range right {
		counts[value]--
		if counts[value] < 0 {
			return false
		}
	}
	return true
}

func testMessageCorrelation(t *testing.T, db *DB, ts *servertest.TestServer) {
	data := `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="Simple_Task_Process%d" name="aName" isExecutable="true"></bpmn:process></xml>`
	r := db.GenerateId()
	pd := runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("id-%d", r),
		Version:       1,
		Key:           r,
		BpmnData:      fmt.Sprintf(data, r),
		BpmnChecksum:  [16]byte{1},
	}
	err := db.SaveProcessDefinition(t.Context(), pd)
	assert.NoError(t, err)

	inst1 := runtime.DefaultProcessInstance{
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &pd,
			Key:            r,
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateActive,
		},
	}

	err = db.SaveProcessInstance(t.Context(), &inst1)
	assert.NoError(t, err)
	token := runtime.ExecutionToken{
		Key:                r + 50,
		ElementInstanceKey: r + 60,
		ElementId:          "test-64654",
		ProcessInstanceKey: inst1.ProcessInstance().Key,
		State:              runtime.TokenStateRunning,
	}
	err = db.SaveToken(t.Context(), token)
	assert.NoError(t, err)

	t.Run("test message subscription db save", func(t *testing.T) {
		err = db.SaveMessageSubscription(t.Context(), &runtime.TokenMessageSubscription{
			Token:              runtime.ExecutionToken{Key: 46465132},
			ProcessInstanceKey: inst1.ProcessInstance().Key,
			CorrelationKey:     "duplicate_correlation_key",
			MessageSubscriptionData: runtime.MessageSubscriptionData{
				Key:                  db.GenerateId(),
				ElementId:            "123",
				ProcessDefinitionKey: pd.Key,
				Name:                 "test-message",
				State:                runtime.ActivityStateActive,
				CreatedAt:            time.Now(),
			},
		})
		assert.NoError(t, err)

		err = db.SaveMessageSubscription(t.Context(), &runtime.TokenMessageSubscription{
			Token:              runtime.ExecutionToken{Key: 16465133},
			ProcessInstanceKey: 1,
			CorrelationKey:     "duplicate_correlation_key",
			MessageSubscriptionData: runtime.MessageSubscriptionData{
				Key:                  db.GenerateId(),
				ElementId:            "123",
				ProcessDefinitionKey: 1,
				Name:                 "test-message",
				State:                runtime.ActivityStateActive,
				CreatedAt:            time.Now(),
			},
		})
		assert.Error(t, err)
	})
	t.Run("test message subscription batch save", func(t *testing.T) {
		err = db.SaveMessageSubscription(t.Context(), &runtime.TokenMessageSubscription{
			Token:              runtime.ExecutionToken{Key: 46465132},
			ProcessInstanceKey: inst1.ProcessInstance().Key,
			CorrelationKey:     "duplicate_correlation_key_batch",
			MessageSubscriptionData: runtime.MessageSubscriptionData{
				Key:                  db.GenerateId(),
				ElementId:            "124",
				ProcessDefinitionKey: pd.Key,
				Name:                 "test-message",
				State:                runtime.ActivityStateActive,
				CreatedAt:            time.Now(),
			},
		})
		assert.NoError(t, err)

		pointer, err := db.FindActiveMessageSubscriptionPointer(t.Context(), "test-message", "duplicate_correlation_key_batch")
		batch := db.NewBatch()
		err = batch.SaveMessageSubscription(t.Context(), &runtime.TokenMessageSubscription{
			Token:              runtime.ExecutionToken{Key: 16465133},
			ProcessInstanceKey: 3,
			CorrelationKey:     "duplicate_correlation_key_batch",
			MessageSubscriptionData: runtime.MessageSubscriptionData{
				Key:                  db.GenerateId(),
				ElementId:            "124",
				ProcessDefinitionKey: 3,
				Name:                 "test-message",
				State:                runtime.ActivityStateActive,
				CreatedAt:            time.Now(),
			},
		})
		assert.NoError(t, err)
		ts.FindActiveMessageHandler = func(famr *zenproto.FindActiveMessageRequest) (*zenproto.FindActiveMessageResponse, error) {
			return &zenproto.FindActiveMessageResponse{
				Key:                  &pointer.MessageSubscriptionKey,
				ElementId:            nil,
				ProcessDefinitionKey: new(int64(1)),
				ProcessInstanceKey:   new(int64(1)),
				Name:                 &pointer.Name,
				State:                &pointer.State,
				CorrelationKey:       &pointer.CorrelationKey,
				ExecutionToken:       &pointer.MessageSubscriptionKey,
			}, nil
		}
		err = batch.Flush(t.Context())
		assert.Error(t, err)
	})
}

func testInstanceParent(t *testing.T, db *DB) {
	data := `<?xml version="1.0" encoding="UTF-8"?><bpmn:process id="Simple_Task_Process%d" name="aName" isExecutable="true"></bpmn:process></xml>`
	r := db.GenerateId()
	pd := runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("id-%d", r),
		Version:       1,
		Key:           r,
		BpmnData:      fmt.Sprintf(data, r),
		BpmnChecksum:  [16]byte{1},
	}
	err := db.SaveProcessDefinition(t.Context(), pd)
	assert.NoError(t, err)

	inst1 := runtime.DefaultProcessInstance{
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &pd,
			Key:            r,
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateActive,
			NestingDepth:   0,
		},
	}

	err = db.SaveProcessInstance(t.Context(), &inst1)
	assert.NoError(t, err)

	tok1 := runtime.ExecutionToken{
		Key:                r,
		ElementInstanceKey: 12345,
		ElementId:          "some-id",
		ProcessInstanceKey: inst1.ProcessInstance().Key,
		State:              runtime.TokenStateWaiting,
	}
	err = db.SaveToken(t.Context(), tok1)
	assert.NoError(t, err)

	inst2 := runtime.CallActivityInstance{
		ParentProcessExecutionToken:           tok1,
		ParentProcessTargetElementInstanceKey: tok1.ElementInstanceKey,
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &pd,
			Key:            r + 1,
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      time.Now(),
			State:          runtime.ActivityStateActive,
			NestingDepth:   1,
		},
	}

	err = db.SaveProcessInstance(t.Context(), &inst2)
	assert.NoError(t, err)
	dbInst1, err := db.FindProcessInstanceByKey(t.Context(), inst1.ProcessInstance().Key)
	assert.NoError(t, err)
	assert.Equal(t, runtime.ProcessTypeDefault, dbInst1.Type())
	assert.Equal(t, int64(0), dbInst1.ProcessInstance().NestingDepth)

	dbInst2, err := db.FindProcessInstanceByKey(t.Context(), inst2.ProcessInstance().Key)
	assert.NoError(t, err)
	assert.Equal(t, runtime.ProcessTypeCallActivity, dbInst2.Type())
	assert.NotNil(t, dbInst2.(*runtime.CallActivityInstance).ParentProcessExecutionToken)
	assert.Equal(t, int64(1), dbInst2.ProcessInstance().NestingDepth)

	instncs, err := db.Queries.FindProcessInstancesPage(t.Context(), sql.FindProcessInstancesPageParams{
		SortByOrder:             ssql.NullString{String: "", Valid: false},
		ProcessDefinitionKey:    0,
		ParentInstanceKey:       0,
		BusinessKey:             ssql.NullString{String: "", Valid: false},
		BpmnProcessID:           ssql.NullString{String: "", Valid: false},
		CreatedFrom:             ssql.NullInt64{Int64: 0, Valid: false},
		CreatedTo:               ssql.NullInt64{Int64: 0, Valid: false},
		State:                   ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeCallActivity:  ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeMultiInstance: ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeDefault:       ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeSubProcess:    ssql.NullInt64{Int64: 0, Valid: false},
		Offset:                  0,
		Size:                    20,
	})
	assert.NoError(t, err)
	assert.Len(t, instncs, 5)

	instncs, err = db.Queries.FindProcessInstancesPage(t.Context(), sql.FindProcessInstancesPageParams{
		SortByOrder:             ssql.NullString{String: "", Valid: false},
		ProcessDefinitionKey:    dbInst2.ProcessInstance().Definition.Key,
		ParentInstanceKey:       0,
		BusinessKey:             ssql.NullString{String: "", Valid: false},
		BpmnProcessID:           ssql.NullString{String: "", Valid: false},
		CreatedFrom:             ssql.NullInt64{Int64: 0, Valid: false},
		CreatedTo:               ssql.NullInt64{Int64: 0, Valid: false},
		State:                   ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeCallActivity:  ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeMultiInstance: ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeDefault:       ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeSubProcess:    ssql.NullInt64{Int64: 0, Valid: false},
		Offset:                  0,
		Size:                    20,
	})
	assert.NoError(t, err)
	assert.Len(t, instncs, 2)

	instncs, err = db.Queries.FindProcessInstancesPage(t.Context(), sql.FindProcessInstancesPageParams{
		SortByOrder:             ssql.NullString{String: "", Valid: false},
		ProcessDefinitionKey:    dbInst2.ProcessInstance().Definition.Key,
		ParentInstanceKey:       tok1.Key,
		BusinessKey:             ssql.NullString{String: "", Valid: false},
		BpmnProcessID:           ssql.NullString{String: "", Valid: false},
		CreatedFrom:             ssql.NullInt64{Int64: 0, Valid: false},
		CreatedTo:               ssql.NullInt64{Int64: 0, Valid: false},
		State:                   ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeCallActivity:  ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeMultiInstance: ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeDefault:       ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeSubProcess:    ssql.NullInt64{Int64: 0, Valid: false},
		Offset:                  0,
		Size:                    20,
	})
	assert.NoError(t, err)
	assert.Len(t, instncs, 1)

	subProcesses, err := db.Queries.FindProcessInstancesPage(t.Context(), sql.FindProcessInstancesPageParams{
		SortByOrder:             ssql.NullString{String: "", Valid: false},
		ProcessDefinitionKey:    inst2.ProcessInstance().Definition.Key,
		ParentInstanceKey:       inst1.ProcessInstance().GetInstanceKey(),
		BusinessKey:             ssql.NullString{String: "", Valid: false},
		BpmnProcessID:           ssql.NullString{String: "", Valid: false},
		CreatedFrom:             ssql.NullInt64{Int64: 0, Valid: false},
		CreatedTo:               ssql.NullInt64{Int64: 0, Valid: false},
		State:                   ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeCallActivity:  ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeMultiInstance: ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeDefault:       ssql.NullInt64{Int64: 0, Valid: false},
		FilterTypeSubProcess:    ssql.NullInt64{Int64: 0, Valid: false},
		Offset:                  0,
		Size:                    20,
	})
	assert.NoError(t, err)
	assert.NotEmpty(t, subProcesses)
	assert.Equal(t, tok1.Key, subProcesses[0].ParentProcessExecutionToken.Int64)

	tok2 := runtime.ExecutionToken{
		Key:                db.GenerateId(),
		ElementInstanceKey: tok1.ElementInstanceKey + 1,
		ElementId:          "some-other-id",
		ProcessInstanceKey: inst1.ProcessInstance().Key,
		State:              runtime.TokenStateWaiting,
	}
	require.NoError(t, db.SaveToken(t.Context(), tok2))

	inst3 := runtime.CallActivityInstance{
		ParentProcessExecutionToken:           tok2,
		ParentProcessTargetElementInstanceKey: tok2.ElementInstanceKey,
		ProcessInstanceData: runtime.ProcessInstanceData{
			Definition:     &pd,
			Key:            db.GenerateId(),
			VariableHolder: runtime.VariableHolder{},
			CreatedAt:      inst2.ProcessInstance().CreatedAt.Add(time.Second),
			State:          runtime.ActivityStateActive,
		},
	}
	require.NoError(t, db.SaveProcessInstance(t.Context(), &inst3))

	childProcessParams := sql.FindChildProcessInstancesPageParams{
		SortByOrder:             ssql.NullString{String: "createdAt_asc", Valid: true},
		ParentInstanceKey:       inst1.ProcessInstance().GetInstanceKey(),
		FilterTypeCallActivity:  int64(runtime.ProcessTypeCallActivity),
		FilterTypeMultiInstance: int64(runtime.ProcessTypeMultiInstance),
		FilterTypeSubProcess:    int64(runtime.ProcessTypeSubProcess),
		State:                   ssql.NullInt64{Valid: false},
		Offset:                  0,
		Size:                    20,
	}
	childProcesses, err := db.Queries.FindChildProcessInstancesPage(t.Context(), childProcessParams)
	require.NoError(t, err)
	require.Len(t, childProcesses, 2)
	assert.Equal(t, inst2.ProcessInstance().GetInstanceKey(), childProcesses[0].Key)
	assert.Equal(t, tok1.Key, childProcesses[0].ParentProcessExecutionToken.Int64)
	assert.Equal(t, inst3.ProcessInstance().GetInstanceKey(), childProcesses[1].Key)
	assert.Equal(t, tok2.Key, childProcesses[1].ParentProcessExecutionToken.Int64)
	assert.Equal(t, int64(2), childProcesses[0].TotalCount)

	childProcessParams.State = ssql.NullInt64{Int64: int64(runtime.ActivityStateCompleted), Valid: true}
	childProcesses, err = db.Queries.FindChildProcessInstancesPage(t.Context(), childProcessParams)
	require.NoError(t, err)
	assert.Empty(t, childProcesses)
}

func testFindProcessInstancesPageFiltersAndSort(t *testing.T, db *DB) {
	t.Helper()

	definitionKey := db.GenerateId()
	definition := runtime.ProcessDefinition{
		BpmnProcessId: fmt.Sprintf("filtered-process-%d", definitionKey),
		Version:       1,
		Key:           definitionKey,
		BpmnData:      `<bpmn:process id="filtered-process" isExecutable="true"></bpmn:process>`,
		BpmnChecksum:  [16]byte{1},
	}
	require.NoError(t, db.SaveProcessDefinition(t.Context(), definition))

	createdAt := time.Now().Add(-time.Hour).Truncate(time.Millisecond)
	instances := []*runtime.DefaultProcessInstance{
		{
			ProcessInstanceData: runtime.ProcessInstanceData{
				Definition:     &definition,
				Key:            db.GenerateId(),
				VariableHolder: runtime.VariableHolder{},
				CreatedAt:      createdAt,
				State:          runtime.ActivityStateTerminated,
			},
		},
		{
			ProcessInstanceData: runtime.ProcessInstanceData{
				Definition:     &definition,
				Key:            db.GenerateId(),
				VariableHolder: runtime.VariableHolder{},
				CreatedAt:      createdAt.Add(time.Second),
				State:          runtime.ActivityStateCompleted,
			},
		},
		{
			ProcessInstanceData: runtime.ProcessInstanceData{
				Definition:     &definition,
				Key:            db.GenerateId(),
				VariableHolder: runtime.VariableHolder{},
				CreatedAt:      createdAt.Add(2 * time.Second),
				State:          runtime.ActivityStateTerminated,
			},
		},
	}
	for _, instance := range instances {
		require.NoError(t, db.SaveProcessInstance(t.Context(), instance))
	}

	result, err := db.Queries.FindProcessInstancesPage(t.Context(), sql.FindProcessInstancesPageParams{
		SortByOrder:          ssql.NullString{String: "createdAt_asc", Valid: true},
		ProcessDefinitionKey: 0,
		ParentInstanceKey:    0,
		BpmnProcessID:        ssql.NullString{String: definition.BpmnProcessId, Valid: true},
		CreatedFrom:          ssql.NullInt64{Int64: createdAt.UnixMilli(), Valid: true},
		CreatedTo:            ssql.NullInt64{Valid: false},
		State:                ssql.NullInt64{Int64: int64(runtime.ActivityStateTerminated), Valid: true},
		Offset:               0,
		Size:                 20,
	})
	require.NoError(t, err)
	require.Len(t, result, 2)
	assert.Equal(t, instances[0].ProcessInstance().Key, result[0].Key)
	assert.Equal(t, instances[2].ProcessInstance().Key, result[1].Key)
	assert.Equal(t, int64(2), result[0].TotalCount)
	assert.Equal(t, int64(2), result[1].TotalCount)
}

func TestGetLatestDecisionDefinitionById(t *testing.T) {
	partition, conf, clientMgr, tStore, _ := prepareTestSetup(t, false)
	defer func() { require.NoError(t, partition.Stop()) }()

	db := newTestDB(t, partition, conf, clientMgr, tStore, "test-decision-def")

	// Helper to create and save a DMN resource definition
	saveDmnResource := func(t *testing.T, key int64) dmnruntime.DmnResourceDefinition {
		def := dmnruntime.DmnResourceDefinition{
			Id:                fmt.Sprintf("dmn-resource-%d", key),
			Version:           1,
			Key:               key,
			DmnData:           []byte(fmt.Sprintf("dmn-data-%d", key)),
			DmnChecksum:       [16]byte{1},
			DmnDefinitionName: fmt.Sprintf("resource-%d", key),
		}
		err := db.SaveDmnResourceDefinition(t.Context(), def)
		assert.NoError(t, err)
		return def
	}

	// Helper to create and save a decision definition
	saveDecision := func(t *testing.T, key int64, version int64, decisionId string, versionTag string, dmnResourceDef dmnruntime.DmnResourceDefinition) dmnruntime.DecisionDefinition {
		dec := dmnruntime.DecisionDefinition{
			Key:                      key,
			Version:                  version,
			Id:                       decisionId,
			VersionTag:               versionTag,
			DmnResourceDefinitionId:  dmnResourceDef.Id,
			DmnResourceDefinitionKey: dmnResourceDef.Key,
		}
		err := db.SaveDecisionDefinition(t.Context(), dec)
		assert.NoError(t, err)
		return dec
	}

	t.Run("returns decision definition when found", func(t *testing.T) {
		resourceKey := db.GenerateId()
		dmnResource := saveDmnResource(t, resourceKey)

		decKey := db.GenerateId()
		decisionId := fmt.Sprintf("decision-%d", decKey)
		saved := saveDecision(t, decKey, 1, decisionId, "v1", dmnResource)

		result, err := db.GetLatestDecisionDefinitionById(t.Context(), decisionId)
		assert.NoError(t, err)
		assert.Equal(t, saved.Key, result.Key)
		assert.Equal(t, saved.Version, result.Version)
		assert.Equal(t, saved.Id, result.Id)
		assert.Equal(t, saved.VersionTag, result.VersionTag)
		assert.Equal(t, saved.DmnResourceDefinitionId, result.DmnResourceDefinitionId)
		assert.Equal(t, saved.DmnResourceDefinitionKey, result.DmnResourceDefinitionKey)
	})

	t.Run("returns latest version when multiple versions exist", func(t *testing.T) {
		resourceKey := db.GenerateId()
		dmnResource := saveDmnResource(t, resourceKey)

		decisionId := fmt.Sprintf("decision-multi-%d", resourceKey)

		decKey1 := db.GenerateId()
		saveDecision(t, decKey1, 1, decisionId, "v1", dmnResource)

		decKey2 := db.GenerateId()
		latestSaved := saveDecision(t, decKey2, 2, decisionId, "v2", dmnResource)

		result, err := db.GetLatestDecisionDefinitionById(t.Context(), decisionId)
		assert.NoError(t, err)
		assert.Equal(t, latestSaved.Key, result.Key)
		assert.Equal(t, int64(2), result.Version)
		assert.Equal(t, decisionId, result.Id)
		assert.Equal(t, "v2", result.VersionTag)
	})

	t.Run("returns ErrNotFound when decision id does not exist", func(t *testing.T) {
		_, err := db.GetLatestDecisionDefinitionById(t.Context(), "non-existent-decision-id")
		assert.Error(t, err)
		assert.ErrorIs(t, err, storage.ErrNotFound)
	})
}

type testStore struct {
	id           string
	addr         string
	clusterState state.Cluster
	leader       bool
}

func (c *testStore) Addr() string {
	return c.addr
}

func (c *testStore) ClusterState() state.Cluster {
	return c.clusterState
}

func (c *testStore) ID() string {
	return c.id
}

func (c *testStore) IsLeader() bool {
	return c.leader
}

func (c *testStore) LeaderWithID() (string, string) {
	return c.addr, c.id
}

func (c *testStore) PartitionLeaderWithID(partition uint32) (string, string) {
	return c.addr, c.id
}

func (c *testStore) PartitionAbsent(uint32) bool {
	return false
}

func (c *testStore) Role() comproto.Role {
	if c.leader == true {
		return comproto.Role_ROLE_TYPE_LEADER
	} else {
		return comproto.Role_ROLE_TYPE_FOLLOWER
	}
}

func (c *testStore) LeaderID() (string, error) {
	return c.id, nil
}

func (c *testStore) Join(jr *zenproto.JoinRequest) error {
	panic("unexpected call to Join")
}

func (c *testStore) Notify(nr *zenproto.NotifyRequest) error {
	panic("unexpected call to Notify")
}

func (c *testStore) WriteNodeChange(change *comproto.NodeChange) error {
	c.clusterState = store.FsmApplyNodeChange(c, change)
	return nil
}

func (c *testStore) WritePartitionChange(change *comproto.NodePartitionChange) error {
	c.clusterState = store.FsmApplyPartitionChange(c, change)
	return nil
}
