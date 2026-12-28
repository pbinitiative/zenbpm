package partition

import (
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/pbinitiative/zenbpm/internal/appcontext"
	"github.com/pbinitiative/zenbpm/internal/cluster/client"
	"github.com/pbinitiative/zenbpm/internal/cluster/state"
	"github.com/pbinitiative/zenbpm/internal/safego"
	grpccode "google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pbinitiative/zenbpm/pkg/dmn/model/dmn"
	dmnruntime "github.com/pbinitiative/zenbpm/pkg/dmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenflake"

	ssql "database/sql"

	"github.com/bwmarrin/snowflake"
	zenproto "github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/config"
	otelPkg "github.com/pbinitiative/zenbpm/internal/otel"
	"github.com/pbinitiative/zenbpm/internal/sql"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/bpmn20"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/extensions"
	bpmnruntime "github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	metricsPkg "github.com/pbinitiative/zenbpm/pkg/otel"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/rqlite/rqlite/v10/command/proto"
	"github.com/rqlite/rqlite/v10/store"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type DB struct {
	Store   *store.Store
	Queries *sql.Queries
	// LinearizableQueries are the generated queries at LINEARIZABLE read
	// consistency: for reads whose answer must include every write the
	// partition acknowledged (see QueryContextLinearizable).
	LinearizableQueries    *sql.Queries
	logger                 hclog.Logger
	node                   *snowflake.Node
	Partition              uint32
	migrationDir           string
	tracer                 trace.Tracer
	pdCache                *ttlCache[int64, bpmnruntime.ProcessDefinition]
	drdCache               *ttlCache[int64, dmnruntime.DmnResourceDefinition]
	client                 *client.ClientManager
	zenState               func() state.Cluster
	historyDeleteBatchSize int
	cleanupCancel          context.CancelFunc
	cleanupDone            chan struct{}
	cleanupStopOnce        sync.Once
	// execDuration measures the duration of rqlite write statements, in ms
	execDuration metric.Float64Histogram
	// queryDuration measures the duration of rqlite read queries, in ms
	queryDuration metric.Float64Histogram
	// fenceMu guards fence, the restore token every write must carry while the
	// partition is fenced for a cluster restore (see partition_restore.go)
	fenceMu sync.RWMutex
	fence   *RestoreToken
	// deploymentMu orders the whole deployment (including subscriptions) against
	// fence changes. Lock it before fenceMu; ordinary writes only take fenceMu.
	deploymentMu         sync.RWMutex
	deploymentGeneration RestoreToken
}

const (
	defaultHistoryDeleteBatchSize = 1000
	dataCleanupDefaultInterval    = 30 * time.Second
	dataCleanupExpeditedInterval  = 5 * time.Second
)

type dbOptions struct {
	historyDeleteBatchSize int
	startDataCleanup       bool
}

func defaultDBOptions() dbOptions {
	return dbOptions{
		historyDeleteBatchSize: defaultHistoryDeleteBatchSize,
		startDataCleanup:       true,
	}
}

// GenerateId implements storage.Storage.
func (rq *DB) GenerateId() int64 {
	return rq.node.Generate().Int64()
}

type Querier interface {
	getQueries() *sql.Queries
	getReadDB() *DB
	getLogger() hclog.Logger
}

func (d *DB) getQueries() *sql.Queries {
	return d.Queries
}

func (d *DB) getReadDB() *DB {
	return d
}

func (d *DB) getLogger() hclog.Logger {
	return d.logger
}

func NewDB(store *store.Store, partition uint32, logger hclog.Logger, cfg config.Persistence, client *client.ClientManager, zenState func() state.Cluster) (*DB, error) {
	return newDB(store, partition, logger, cfg, client, zenState, defaultDBOptions())
}

func newDB(store *store.Store, partition uint32, logger hclog.Logger, cfg config.Persistence, client *client.ClientManager, zenState func() state.Cluster, opts dbOptions) (*DB, error) {
	node, err := snowflake.NewNode(int64(partition))
	if err != nil {
		return nil, fmt.Errorf("failed to create snowflake node for partition %d: %w", partition, err)
	}
	migrationDir := cfg.Migration.Dir
	if migrationDir == "" {
		migrationDir = sql.DefaultMigrationsDir
	}
	if opts.historyDeleteBatchSize <= 0 {
		opts.historyDeleteBatchSize = defaultHistoryDeleteBatchSize
	}
	pdCache, err := newTTLCache[int64, bpmnruntime.ProcessDefinition](cfg.ProcDefCacheSize, time.Duration(cfg.ProcDefCacheTTL))
	if err != nil {
		return nil, fmt.Errorf("failed to create process definition cache: %w", err)
	}
	drdCache, err := newTTLCache[int64, dmnruntime.DmnResourceDefinition](cfg.DecDefCacheSize, time.Duration(cfg.DecDefCacheTTL))
	if err != nil {
		return nil, fmt.Errorf("failed to create decision definition cache: %w", err)
	}
	db := &DB{
		Store:                  store,
		logger:                 logger,
		node:                   node,
		tracer:                 otel.GetTracerProvider().Tracer(fmt.Sprintf("partition-%d-rqlite", partition)),
		Partition:              partition,
		migrationDir:           migrationDir,
		pdCache:                pdCache,
		drdCache:               drdCache,
		client:                 client,
		zenState:               zenState,
		historyDeleteBatchSize: opts.historyDeleteBatchSize,
	}
	if zenState != nil {
		restore := zenState().Restore
		db.deploymentGeneration = RestoreToken{OperationID: restore.ID, Epoch: restore.Epoch}
	}
	queries := sql.New(db)
	db.Queries = queries
	db.LinearizableQueries = sql.New(linearizableDBTX{DB: db})

	meter := otel.GetMeterProvider().Meter("partition-rqlite")
	db.execDuration, err = meter.Float64Histogram("rqlite_exec_duration",
		metric.WithUnit("ms"),
		metric.WithDescription("Duration of rqlite write statements, milliseconds"),
		metric.WithExplicitBucketBoundaries(metricsPkg.LatencyBucketsMs()...))
	if err != nil {
		logger.Error("Failed to create rqlite_exec_duration instrument", "err", err)
	}
	db.queryDuration, err = meter.Float64Histogram("rqlite_query_duration",
		metric.WithUnit("ms"),
		metric.WithDescription("Duration of rqlite read queries, milliseconds"),
		metric.WithExplicitBucketBoundaries(metricsPkg.LatencyBucketsMs()...))
	if err != nil {
		logger.Error("Failed to create rqlite_query_duration instrument", "err", err)
	}

	if opts.startDataCleanup {
		cleanupCtx, cancel := context.WithCancel(context.Background())
		db.cleanupCancel = cancel
		db.cleanupDone = make(chan struct{})
		safego.Go("partition-data-cleanup", db.logger, func() {
			defer close(db.cleanupDone)
			db.scheduleDataCleanup(cleanupCtx)
		})
	}
	return db, nil
}

func (rq *DB) Close() {
	rq.cleanupStopOnce.Do(func() {
		if rq.cleanupCancel != nil {
			rq.cleanupCancel()
		}
		if rq.cleanupDone != nil {
			<-rq.cleanupDone
		}
	})
}

func (rq *DB) scheduleDataCleanup(ctx context.Context) {
	t := time.NewTicker(dataCleanupDefaultInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			t.Stop()
		}

		if _, fenced := rq.RestoreFence(); fenced {
			// a cluster restore owns the partition: its writes would be refused
			// anyway, so skip the cycle instead of logging fence errors
			t.Reset(dataCleanupDefaultInterval)
			continue
		}
		cleaningTriggered, err := rq.dataCleanup(ctx, time.Now())
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			rq.logger.Error(fmt.Sprintf("Error while performing data cleanup: %s", err))
			t.Reset(dataCleanupDefaultInterval)
			continue
		}
		if cleaningTriggered {
			// Speed up cleaning if there is a lot to clean.
			t.Reset(dataCleanupExpeditedInterval)
		} else {
			t.Reset(dataCleanupDefaultInterval)
		}
	}
}

// dataCleanup returns true if cleanup was triggered
// cleanup is being done in batches of size historyDeleteBatchSize
func (rq *DB) dataCleanup(ctx context.Context, currTime time.Time) (bool, error) {
	return rq.dataCleanupWithLimit(ctx, currTime, rq.historyDeleteBatchSize)
}

func (rq *DB) dataCleanupWithLimit(ctx context.Context, currTime time.Time, historyDeleteBatchSize int) (bool, error) {
	if historyDeleteBatchSize <= 0 {
		return false, fmt.Errorf("history delete batch size must be greater than zero")
	}
	inactiveInstancesToDelete, err := rq.Queries.FindInactiveInstancesToDelete(ctx, sql.FindInactiveInstancesToDeleteParams{
		CurrUnix: ssql.NullInt64{
			Int64: currTime.Unix(),
			Valid: true,
		},
		Limit: int64(historyDeleteBatchSize),
	})
	if err != nil {
		return false, fmt.Errorf("failed to find inactive process instances to delete: %w", err)
	}
	if len(inactiveInstancesToDelete) > 0 {
		processesNullInt64 := make([]ssql.NullInt64, len(inactiveInstancesToDelete))
		for i := range inactiveInstancesToDelete {
			processesNullInt64[i] = ssql.NullInt64{
				Int64: inactiveInstancesToDelete[i],
				Valid: true,
			}
		}
		// Queue the deletes into a single batch so they execute in one atomic
		// transaction instead of paying a consensus round-trip per statement.
		storageBatch := rq.NewBatch()
		batch, ok := storageBatch.(*DBBatch)
		if !ok {
			return true, fmt.Errorf("expected *DBBatch from NewBatch, got %T", storageBatch)
		}
		err = errors.Join(err, batch.queries.DeleteProcessInstancesDecisionInstances(ctx, processesNullInt64))
		err = errors.Join(err, batch.queries.DeleteFlowElementInstance(ctx, inactiveInstancesToDelete))
		err = errors.Join(err, batch.queries.DeleteProcessInstancesTokens(ctx, inactiveInstancesToDelete))
		err = errors.Join(err, batch.queries.DeleteProcessInstancesElementScopes(ctx, inactiveInstancesToDelete))
		err = errors.Join(err, batch.queries.DeleteProcessInstancesJobFailures(ctx, inactiveInstancesToDelete))
		err = errors.Join(err, batch.queries.DeleteProcessInstancesJobs(ctx, inactiveInstancesToDelete))
		err = errors.Join(err, batch.queries.DeleteProcessInstancesTimers(ctx, processesNullInt64))
		err = errors.Join(err, batch.queries.DeleteProcessInstancesMessageSubscriptions(ctx, processesNullInt64))
		err = errors.Join(err, batch.queries.DeleteProcessInstancesIncidents(ctx, inactiveInstancesToDelete))
		err = errors.Join(err, batch.queries.DeleteProcessInstancesErrorSubscriptions(ctx, inactiveInstancesToDelete))
		err = errors.Join(err, batch.queries.DeleteProcessInstances(ctx, inactiveInstancesToDelete))
		if err != nil {
			return true, fmt.Errorf("failed to queue history cleanup deletes: %w", err)
		}
		return true, batch.Flush(ctx)
	}
	return false, nil
}

var _ storage.ProcessDefinitionDeleter = &DB{}

func (rq *DB) DeleteProcessDefinition(ctx context.Context, processDefinitionKey int64) (bool, error) {
	hasInstances, err := rq.Queries.HasProcessInstancesOfDefinition(ctx, processDefinitionKey)
	if err != nil {
		return false, fmt.Errorf("failed to find process instances of process definition %d: %w", processDefinitionKey, err)
	}
	if hasInstances != 0 {
		return false, nil
	}
	storageBatch := rq.NewBatch()
	batch, ok := storageBatch.(*DBBatch)
	if !ok {
		return false, fmt.Errorf("expected *DBBatch from NewBatch, got %T", storageBatch)
	}
	keys := []int64{processDefinitionKey}
	err = errors.Join(
		batch.queries.DeleteProcessDefinitionsTimers(ctx, keys),
		batch.queries.DeleteProcessDefinitionsMessageSubscriptionPointers(ctx, keys),
		batch.queries.DeleteProcessDefinitionsMessageSubscriptions(ctx, keys),
		// the foreign keys refuse it if an instance was started meanwhile
		batch.queries.DeleteProcessDefinition(ctx, processDefinitionKey),
		// recorded in the transaction which deletes it: a partition which no
		// longer holds the key knows it is deleted, so that a deployment does
		// not store it again (bpmn.Engine.DeployProcessDefinition)
		batch.queries.SaveProcessDefinitionDeletion(ctx, sql.SaveProcessDefinitionDeletionParams{
			Key:       processDefinitionKey,
			DeletedAt: time.Now().UnixMilli(),
		}),
	)
	if err != nil {
		return false, fmt.Errorf("failed to queue deletes of process definition %d: %w", processDefinitionKey, err)
	}
	batch.AddPreFlushAction(ctx, func() error {
		rq.pdCache.Remove(processDefinitionKey)
		return nil
	})
	batch.changedProcessDefinitions = append(batch.changedProcessDefinitions, processDefinitionKey)
	if err := batch.Flush(ctx); err != nil {
		if hasInstances, checkErr := rq.Queries.HasProcessInstancesOfDefinition(ctx, processDefinitionKey); checkErr == nil && hasInstances != 0 {
			// the foreign keys refused the delete: an instance was started meanwhile
			return false, nil
		}
		return false, fmt.Errorf("failed to delete process definition %d: %w", processDefinitionKey, err)
	}
	return true, nil
}

// ForgetProcessDefinitionDeletion forgets that the partition deleted the
// process definition with the key, so that a definition is stored under the
// key again (storage.ProcessDefinitionStorageWriter).
func (rq *DB) ForgetProcessDefinitionDeletion(ctx context.Context, processDefinitionKey int64) error {
	return ForgetProcessDefinitionDeletionWith(ctx, rq.Queries, processDefinitionKey)
}

// ForgetProcessDefinitionDeletionWith removes the record of the deletion of
// the process definition with the key, which refuses a definition stored under
// the key (migration 0023).
func ForgetProcessDefinitionDeletionWith(ctx context.Context, db *sql.Queries, processDefinitionKey int64) error {
	if err := db.DeleteProcessDefinitionDeletion(ctx, processDefinitionKey); err != nil {
		return fmt.Errorf("failed to forget the deletion of process definition %d: %w", processDefinitionKey, err)
	}
	return nil
}

func (rq *DB) IsProcessDefinitionDeleted(ctx context.Context, processDefinitionKey int64) (bool, error) {
	deleted, err := rq.Queries.IsProcessDefinitionDeleted(ctx, processDefinitionKey)
	if err != nil {
		return false, fmt.Errorf("failed to find the deletion of process definition %d: %w", processDefinitionKey, err)
	}
	return deleted != 0, nil
}

// ForgetCachedProcessDefinitions drops the process definitions cached by the
// DB. A definition archived or deleted while another node led the partition
// was dropped from the cache of that node only.
func (rq *DB) ForgetCachedProcessDefinitions() {
	rq.pdCache.Purge()
}

// ExecuteStatements runs a write batch against the partition store. The
// restore fence is held (read) for the complete write, so entering or leaving
// the fence waits for writes that were already admitted.
func (rq *DB) ExecuteStatements(ctx context.Context, statements []*proto.Statement) ([]*proto.ExecuteQueryResponse, error) {
	rq.fenceMu.RLock()
	defer rq.fenceMu.RUnlock()
	if err := rq.checkWriteAllowedLocked(ctx); err != nil {
		return nil, err
	}
	return rq.executeStatementsUnfenced(ctx, statements)
}

func (rq *DB) executeStatementsUnfenced(ctx context.Context, statements []*proto.Statement) ([]*proto.ExecuteQueryResponse, error) {
	if len(statements) == 0 {
		return []*proto.ExecuteQueryResponse{{
			Result: &proto.ExecuteQueryResponse_E{
				E: &proto.ExecuteResult{},
			},
		}}, nil
	}
	er := &proto.ExecuteRequest{
		Request: &proto.Request{
			Transaction: true,
			DbTimeout:   int64(0),
			Statements:  statements,
		},
		Timings: false,
	}

	results, _, resultsErr := rq.Store.Execute(ctx, er)

	if resultsErr != nil {
		if ctx.Err() == context.DeadlineExceeded {
			rq.logger.Error("Context deadline exceeded for statement", "err", resultsErr)
		}
		rq.logger.Error("Error executing SQL statements", "err", resultsErr)
		return nil, resultsErr
	}
	return results, nil
}

// processDefinitionDeletedMessage is the error of a statement which stores a
// process definition under the key of a deleted one: the trigger
// process_definition_not_deleted (migration 0023) raises it.
const processDefinitionDeletedMessage = "process definition is deleted"

// statementError is the error of the statement at index i of a batch, which
// failed with message. A statement which the deletion of a process definition
// refused reports storage.ErrProcessDefinitionDeleted.
func statementError(i int, message string) error {
	err := fmt.Errorf("statement %d error: %s", i, message)
	if strings.Contains(message, processDefinitionDeletedMessage) {
		return errors.Join(err, storage.ErrProcessDefinitionDeleted)
	}
	return err
}

func statementErrorMessage(response *proto.ExecuteQueryResponse) string {
	if message := response.GetError(); message != "" {
		return message
	}
	if message := response.GetE().GetError(); message != "" {
		return message
	}
	return response.GetQ().GetError()
}

func (rq *DB) generateStatement(sql string, parameters ...interface{}) (*proto.Statement, error) {
	resultParams := make([]*proto.Parameter, 0, len(parameters))

	for _, par := range parameters {
		switch par := par.(type) {
		case nil:
			resultParams = append(resultParams, &proto.Parameter{})
		case string:
			resultParams = append(resultParams, &proto.Parameter{
				Value: &proto.Parameter_S{
					S: par,
				},
			})
		case int64:
			resultParams = append(resultParams, &proto.Parameter{
				Value: &proto.Parameter_I{
					I: par,
				},
			})
		case int32:
			resultParams = append(resultParams, &proto.Parameter{
				Value: &proto.Parameter_I{
					I: int64(par),
				},
			})
		case int:
			resultParams = append(resultParams, &proto.Parameter{
				Value: &proto.Parameter_I{
					I: int64(par),
				},
			})
		case []int:
			resultParams = append(resultParams, &proto.Parameter{
				Value: &proto.Parameter_S{
					S: strings.Trim(strings.Join(strings.Fields(fmt.Sprint(par)), ","), "[]"),
				},
			})
		case float64:
			resultParams = append(resultParams, &proto.Parameter{
				Value: &proto.Parameter_D{
					D: par,
				},
			})
		case bool:
			resultParams = append(resultParams, &proto.Parameter{
				Value: &proto.Parameter_B{
					B: par,
				},
			})
		case []byte:
			resultParams = append(resultParams, &proto.Parameter{
				Value: &proto.Parameter_Y{
					Y: par,
				},
			})
		case ssql.NullInt64:
			if par.Valid {
				resultParams = append(resultParams, &proto.Parameter{
					Value: &proto.Parameter_I{
						I: par.Int64,
					},
				})
			} else {
				resultParams = append(resultParams, &proto.Parameter{})
			}
		case ssql.NullString:
			if par.Valid {
				resultParams = append(resultParams, &proto.Parameter{
					Value: &proto.Parameter_S{
						S: par.String,
					},
				})
			} else {
				resultParams = append(resultParams, &proto.Parameter{})
			}
		default:
			return nil, fmt.Errorf("unsupported SQL parameter type %T for query %q", par, sql)
		}

	}
	return &proto.Statement{
		Sql:        sql,
		Parameters: resultParams,
	}, nil
}

func (rq *DB) queryDatabase(ctx context.Context, query string, parameters ...interface{}) ([]*proto.QueryRows, error) {
	return rq.queryDatabaseAt(ctx, proto.ConsistencyLevel_NONE, query, parameters...)
}

// queryDatabaseAt runs the query at the given read consistency level. NONE
// reads the local database as it is; LINEARIZABLE reads on the leader only,
// once every entry committed before the read is applied (rqlite falls back
// to a read through the raft log where the leader has not committed in its
// term yet), so that the answer includes every write the partition
// acknowledged. A store error is returned as is, wrapped, so that callers
// can tell store.ErrNotLeader and store.ErrNotReady apart.
func (rq *DB) queryDatabaseAt(ctx context.Context, level proto.ConsistencyLevel, query string, parameters ...interface{}) ([]*proto.QueryRows, error) {
	stmts, err := rq.generateStatement(query, parameters...)
	if err != nil {
		return nil, err
	}

	qr := &proto.QueryRequest{
		Request: &proto.Request{
			Transaction: false,
			DbTimeout:   (10 * time.Second).Nanoseconds(),
			Statements:  []*proto.Statement{stmts},
		},
		Timings:             false,
		Level:               level,
		LinearizableTimeout: (10 * time.Second).Nanoseconds(),
	}

	results, _, _, resultsErr := rq.Store.Query(ctx, qr)
	if resultsErr != nil {
		rq.logger.Error("Error executing SQL statements", "err", resultsErr)
		return nil, fmt.Errorf("failed to query the partition store: %w", resultsErr)
	}
	if len(results) == 1 && results[0].Error != "" {
		err := fmt.Errorf("error executing SQL statement %s %+v: %s", query, parameters, results[0].Error)
		rq.logger.Error(err.Error())
		return nil, err
	}
	return results, nil
}

type rqliteResult struct {
	lastInsertID int64
	rowsAffected int64
}

func (r rqliteResult) LastInsertId() (int64, error) {
	return r.lastInsertID, nil
}

func (r rqliteResult) RowsAffected() (int64, error) {
	return r.rowsAffected, nil
}

// ExecContext executes a single write SQL statement against the partition
// rqlite store. It records an "rqlite-exec" trace span and the execution
// duration metric labeled with the partition and outcome.
func (rq *DB) ExecContext(ctx context.Context, sql string, args ...interface{}) (_ ssql.Result, retErr error) {
	start := time.Now()
	ctx, execSpan := rq.tracer.Start(ctx, "rqlite-exec", trace.WithAttributes(
		attribute.String(otelPkg.AttributeExec, sql),
		attribute.String(otelPkg.AttributeArgs, fmt.Sprintf("%v", args)),
	))
	defer func() {
		if rq.execDuration != nil {
			outcome := "success"
			if retErr != nil {
				outcome = "error"
			}
			rq.execDuration.Record(ctx, float64(time.Since(start))/float64(time.Millisecond), metric.WithAttributes(
				attribute.Int64("partition", int64(rq.Partition)),
				attribute.String("outcome", outcome),
			))
		}
		execSpan.End()
	}()
	stmt, err := rq.generateStatement(sql, args...)
	if err != nil {
		execSpan.RecordError(err)
		execSpan.SetStatus(codes.Error, err.Error())
		return nil, err
	}
	result, err := rq.ExecuteStatements(ctx, []*proto.Statement{stmt})

	if err != nil {
		execSpan.RecordError(err)
		execSpan.SetStatus(codes.Error, err.Error())
		rq.logger.Error("Error executing SQL statements")
		return nil, err
	}

	lastInsertID, rowsAffected := int64(-1), int64(0)
	for _, r := range result {
		if message := statementErrorMessage(r); message != "" {
			nErr := errors.New(message)
			execSpan.RecordError(nErr)
			execSpan.SetStatus(codes.Error, nErr.Error())
			return nil, nErr
		}
		if e := r.GetE(); e != nil {
			lastInsertID, rowsAffected = e.LastInsertId, e.RowsAffected+rowsAffected
		}
	}
	return rqliteResult{lastInsertID: lastInsertID, rowsAffected: rowsAffected}, nil
}

func (rq *DB) PrepareContext(ctx context.Context, sql string) (*ssql.Stmt, error) {
	return nil, errors.New("PrepareContext not supported by rqlite")
}

// QueryContext executes a read SQL query against the partition rqlite store.
// It records an "rqlite-query" trace span and the query duration metric
// labeled with the partition and outcome.
func (rq *DB) QueryContext(ctx context.Context, query string, args ...interface{}) (_ *sql.Rows, retErr error) {
	return rq.queryContextAt(ctx, proto.ConsistencyLevel_NONE, query, args...)
}

// QueryContextLinearizable is QueryContext at LINEARIZABLE consistency (see
// queryDatabaseAt): for reads whose answer must include every write the partition acknowledged.
func (rq *DB) QueryContextLinearizable(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	return rq.queryContextAt(ctx, proto.ConsistencyLevel_LINEARIZABLE, query, args...)
}

func (rq *DB) queryContextAt(ctx context.Context, level proto.ConsistencyLevel, query string, args ...interface{}) (_ *sql.Rows, retErr error) {
	start := time.Now()
	ctx, querySpan := rq.tracer.Start(ctx, "rqlite-query", trace.WithAttributes(
		attribute.String(otelPkg.AttributeQuery, query),
		attribute.String(otelPkg.AttributeArgs, fmt.Sprintf("%v", args)),
	))
	defer func() {
		if rq.queryDuration != nil {
			outcome := "success"
			if retErr != nil {
				outcome = "error"
			}
			rq.queryDuration.Record(ctx, float64(time.Since(start))/float64(time.Millisecond), metric.WithAttributes(
				attribute.Int64("partition", int64(rq.Partition)),
				attribute.String("outcome", outcome),
			))
		}
		querySpan.End()
	}()
	results, err := rq.queryDatabaseAt(ctx, level, query, args...)
	if err != nil {
		querySpan.RecordError(err)
		querySpan.SetStatus(codes.Error, err.Error())
		return nil, err
	}
	if len(results) > 1 {
		return nil, errors.New("Multiple results not supported")
	}
	for _, r := range results {
		return sql.ConstructRows(ctx, r.Columns, r.Types, r.Values), nil
	}
	// empty results
	return sql.ConstructRows(ctx, []string{}, []string{}, []*proto.Values{}), nil
}

func (rq *DB) QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row {
	rows, err := rq.QueryContext(ctx, query, args...)
	if err != nil {
		return sql.ConstructRow(ctx, []string{}, []string{}, nil, err)
	}
	defer func() { _ = rows.Close() }()

	row := rows.Next()
	if !row {

		return sql.ConstructRow(ctx, []string{}, []string{}, nil, sql.ErrNoRows)
	} else {
		return sql.ConstructRowFromRows(ctx, rows, nil)
	}
}

var _ storage.Storage = &DB{}

func (rq *DB) NewBatch() storage.Batch {
	batch := &DBBatch{
		db:                      rq,
		stmtToRun:               make([]*proto.Statement, 0, 10),
		postFlushActions:        make([]func(), 0, 5),
		preFlushActions:         make([]func() error, 0, 5),
		logger:                  rq.logger,
		flowNodeCountOperations: make([]flowNodeCountOperation, 0, 5),
	}
	queries := sql.New(batch)
	batch.queries = queries
	return batch
}

var _ storage.DecisionDefinitionStorageReader = &DB{}

func (rq *DB) GetLatestDecisionDefinitionById(ctx context.Context, decisionId string) (dmnruntime.DecisionDefinition, error) {
	var res dmnruntime.DecisionDefinition
	decisionDefinition, err := rq.Queries.FindLatestDecisionDefinitionById(ctx, decisionId)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return res, fmt.Errorf("failed to find latest decision definition by id %s: %w", decisionId, err)
	}

	res = dmnruntime.DecisionDefinition{
		Key:                      decisionDefinition.Key,
		Version:                  decisionDefinition.Version,
		Id:                       decisionDefinition.DecisionID,
		VersionTag:               decisionDefinition.VersionTag,
		DmnResourceDefinitionId:  decisionDefinition.DmnResourceDefinitionID,
		DmnResourceDefinitionKey: decisionDefinition.DmnResourceDefinitionKey,
	}

	return res, nil
}

func (rq *DB) GetDecisionDefinitionsById(ctx context.Context, decisionId string) ([]dmnruntime.DecisionDefinition, error) {
	decisionDefinitions, err := rq.Queries.FindDecisionDefinitionsById(ctx, decisionId)
	if err != nil {
		return nil, fmt.Errorf("failed to find decisions by id: %w", err)
	}

	res := make([]dmnruntime.DecisionDefinition, len(decisionDefinitions))
	for i, dec := range decisionDefinitions {
		res[i] = dmnruntime.DecisionDefinition{
			Key:                      dec.Key,
			Version:                  dec.Version,
			Id:                       dec.DecisionID,
			VersionTag:               dec.VersionTag,
			DmnResourceDefinitionId:  dec.DmnResourceDefinitionID,
			DmnResourceDefinitionKey: dec.DmnResourceDefinitionKey,
		}
	}
	return res, nil
}

func (rq *DB) GetLatestDecisionDefinitionByIdAndVersionTag(ctx context.Context, decisionId string, versionTag string) (dmnruntime.DecisionDefinition, error) {
	var res dmnruntime.DecisionDefinition
	dbDecision, err := rq.Queries.FindLatestDecisionDefinitionByIdAndVersionTag(ctx,
		sql.FindLatestDecisionDefinitionByIdAndVersionTagParams{
			DecisionID: decisionId,
			VersionTag: versionTag,
		},
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return res, fmt.Errorf("failed to find latest decision by id %s and version tag %s: %w", decisionId, versionTag, err)
	}

	res = dmnruntime.DecisionDefinition{
		Key:                      dbDecision.Key,
		Version:                  dbDecision.Version,
		Id:                       dbDecision.DecisionID,
		VersionTag:               dbDecision.VersionTag,
		DmnResourceDefinitionId:  dbDecision.DmnResourceDefinitionID,
		DmnResourceDefinitionKey: dbDecision.DmnResourceDefinitionKey,
	}

	return res, nil
}

func (rq *DB) GetLatestDecisionDefinitionByIdAndDmnResourceDefinitionId(ctx context.Context, decisionId string, dmnResourceDefinitionId string) (dmnruntime.DecisionDefinition, error) {
	var res dmnruntime.DecisionDefinition
	dbDecision, err := rq.Queries.FindLatestDecisionDefinitionByIdAndDmnResourceDefinitionId(ctx,
		sql.FindLatestDecisionDefinitionByIdAndDmnResourceDefinitionIdParams{
			DecisionID:              decisionId,
			DmnResourceDefinitionID: dmnResourceDefinitionId,
		},
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return res, fmt.Errorf("failed to find latest decision by id %s and dmnResourceDefinitionId %s: %w", decisionId, dmnResourceDefinitionId, err)
	}

	res = dmnruntime.DecisionDefinition{
		Key:                      dbDecision.Key,
		Version:                  dbDecision.Version,
		Id:                       dbDecision.DecisionID,
		VersionTag:               dbDecision.VersionTag,
		DmnResourceDefinitionId:  dbDecision.DmnResourceDefinitionID,
		DmnResourceDefinitionKey: dbDecision.DmnResourceDefinitionKey,
	}

	return res, nil
}

func (rq *DB) GetDecisionDefinitionByIdAndDmnResourceDefinitionKey(ctx context.Context, decisionId string, dmnResourceDefinitionKey int64) (dmnruntime.DecisionDefinition, error) {
	var res dmnruntime.DecisionDefinition
	dbDecision, err := rq.Queries.FindDecisionDefinitionByIdAndDmnResourceDefinitionKey(
		ctx,
		sql.FindDecisionDefinitionByIdAndDmnResourceDefinitionKeyParams{
			DmnResourceDefinitionKey: dmnResourceDefinitionKey,
			DecisionID:               decisionId,
		})
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return res, fmt.Errorf("failed to find decision by decisionId %s and dmnResourceDefinitionKey %d: %w", decisionId, dmnResourceDefinitionKey, err)
	}

	res = dmnruntime.DecisionDefinition{
		Key:                      dbDecision.Key,
		Version:                  dbDecision.Version,
		Id:                       dbDecision.DecisionID,
		VersionTag:               dbDecision.VersionTag,
		DmnResourceDefinitionId:  dbDecision.DmnResourceDefinitionID,
		DmnResourceDefinitionKey: dbDecision.DmnResourceDefinitionKey,
	}

	return res, nil
}

var _ storage.DecisionDefinitionStorageWriter = &DB{}

func (rq *DB) SaveDecisionDefinition(ctx context.Context, decision dmnruntime.DecisionDefinition) error {
	return SaveDecisionDefinitionWith(ctx, rq.Queries, decision)
}

func SaveDecisionDefinitionWith(ctx context.Context, db *sql.Queries, decision dmnruntime.DecisionDefinition) error {
	err := db.SaveDecisionDefinition(ctx, sql.SaveDecisionDefinitionParams{
		Key:                      decision.Key,
		Version:                  decision.Version,
		DecisionID:               decision.Id,
		VersionTag:               decision.VersionTag,
		DmnResourceDefinitionID:  decision.DmnResourceDefinitionId,
		DmnResourceDefinitionKey: decision.DmnResourceDefinitionKey,
	})
	if err != nil {
		return fmt.Errorf("failed to save decision: %w", err)
	}
	return nil
}

var _ storage.DmnResourceDefinitionStorageWriter = &DB{}

func (rq *DB) SaveDmnResourceDefinition(ctx context.Context, definition dmnruntime.DmnResourceDefinition) error {
	return SaveDmnResourceDefinitionWith(ctx, rq.Queries, definition)
}

func SaveDmnResourceDefinitionWith(ctx context.Context, db *sql.Queries, definition dmnruntime.DmnResourceDefinition) error {
	err := db.SaveDmnResourceDefinition(ctx, sql.SaveDmnResourceDefinitionParams{
		DmnResourceDefinitionID: definition.Id,
		Key:                     definition.Key,
		Version:                 definition.Version,
		DmnData:                 string(definition.DmnData),
		DmnChecksum:             definition.DmnChecksum[:],
		DmnDefinitionName:       definition.DmnDefinitionName,
	})
	if err != nil {
		return fmt.Errorf("failed to save dmn resource definition: %w", err)
	}
	return nil
}

var _ storage.DmnResourceDefinitionStorageReader = &DB{}

func (rq *DB) FindLatestDmnResourceDefinitionById(ctx context.Context, dmnResourceDefinitionId string) (dmnruntime.DmnResourceDefinition, error) {
	var res dmnruntime.DmnResourceDefinition
	dbDefinition, err := rq.Queries.FindLatestDmnResourceDefinitionById(ctx, dmnResourceDefinitionId)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return res, fmt.Errorf("failed to find latest dmn resource definition by id %s: %w", dmnResourceDefinitionId, err)
	}

	dd, ok := rq.drdCache.Get(dbDefinition.Key)
	if ok {
		return dd, nil
	}

	var definitions dmn.TDefinitions
	err = xml.Unmarshal([]byte(dbDefinition.DmnData), &definitions)
	if err != nil {
		return res, fmt.Errorf("failed to unmarshal xml data: %w", err)
	}

	res = dmnruntime.DmnResourceDefinition{
		Id:                dbDefinition.DmnResourceDefinitionID,
		Version:           dbDefinition.Version,
		Key:               dbDefinition.Key,
		Definitions:       definitions,
		DmnData:           []byte(dbDefinition.DmnData),
		DmnDefinitionName: dbDefinition.DmnDefinitionName,
		DmnChecksum:       [16]byte(dbDefinition.DmnChecksum),
	}

	rq.drdCache.Add(dbDefinition.Key, res)

	return res, nil
}

func (rq *DB) FindDmnResourceDefinitionByKey(ctx context.Context, dmnResourceDefinitionKey int64) (dmnruntime.DmnResourceDefinition, error) {
	dd, ok := rq.drdCache.Get(dmnResourceDefinitionKey)
	if ok {
		return dd, nil
	}

	var res dmnruntime.DmnResourceDefinition
	drd, err := rq.Queries.FindDmnResourceDefinitionByKey(ctx, dmnResourceDefinitionKey)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return res, fmt.Errorf("failed to find latest dmn resource definition by key %d: %w", dmnResourceDefinitionKey, err)
	}

	var definitions dmn.TDefinitions
	err = xml.Unmarshal([]byte(drd.DmnData), &definitions)
	if err != nil {
		return res, fmt.Errorf("failed to unmarshal xml data: %w", err)
	}

	res = dmnruntime.DmnResourceDefinition{
		Id:                drd.DmnResourceDefinitionID,
		Version:           drd.Version,
		Key:               drd.Key,
		Definitions:       definitions,
		DmnData:           []byte(drd.DmnData),
		DmnDefinitionName: drd.DmnDefinitionName,
		DmnChecksum:       [16]byte(drd.DmnChecksum),
	}

	rq.drdCache.Add(dmnResourceDefinitionKey, res)

	return res, nil
}

func (rq *DB) FindDmnResourceDefinitionsById(ctx context.Context, dmnResourceDefinitionId string) ([]dmnruntime.DmnResourceDefinition, error) {
	drds, err := rq.Queries.FindDmnResourceDefinitionsById(ctx, dmnResourceDefinitionId)
	if err != nil {
		return nil, fmt.Errorf("failed to find dmn resource definitions by id: %w", fmt.Errorf("%w: %w", err, storage.ErrNotFound))
	}

	res := make([]dmnruntime.DmnResourceDefinition, len(drds))
	for i, def := range drds {
		drd, ok := rq.drdCache.Get(def.Key)
		if ok {
			res[i] = drd
			continue
		}

		var definitions dmn.TDefinitions
		err = xml.Unmarshal([]byte(def.DmnData), &definitions)
		if err != nil {
			return res, fmt.Errorf("failed to unmarshal xml data: %w", err)
		}
		res[i] = dmnruntime.DmnResourceDefinition{
			Id:                def.DmnResourceDefinitionID,
			Version:           def.Version,
			Key:               def.Key,
			Definitions:       definitions,
			DmnData:           []byte(def.DmnData),
			DmnDefinitionName: def.DmnDefinitionName,
			DmnChecksum:       [16]byte(def.DmnChecksum),
		}

		rq.drdCache.Add(def.Key, res[i])
	}
	return res, nil
}

var _ storage.DecisionInstanceStorageWriter = &DB{}

func (rq *DB) SaveDecisionInstance(ctx context.Context, result dmnruntime.DecisionInstance) error {
	partitionInstanceKey, pikFound := appcontext.ProcessInstanceKeyFromContext(ctx)
	flowElementInstanceKey, feikFound := appcontext.ElementInstanceKeyFromContext(ctx)

	return rq.Queries.SaveDecisionInstance(ctx, sql.SaveDecisionInstanceParams{
		Key:                      result.Key,
		DecisionID:               result.DecisionId,
		OutputVariables:          result.OutputVariables,
		EvaluatedDecisions:       result.EvaluatedDecisions,
		CreatedAt:                result.CreatedAt.UnixMilli(),
		DmnResourceDefinitionKey: result.DmnResourceDefinitionKey,
		DecisionDefinitionKey:    result.DecisionDefinitionKey,
		ProcessInstanceKey:       ssql.NullInt64{Int64: partitionInstanceKey, Valid: pikFound},
		FlowElementInstanceKey:   ssql.NullInt64{Int64: flowElementInstanceKey, Valid: feikFound},
	})
}

var _ storage.DecisionInstanceStorageReader = &DB{}

func (rq *DB) FindDecisionInstanceByKey(ctx context.Context, key int64) (dmnruntime.DecisionInstance, error) {
	result, err := rq.Queries.FindDecisionInstanceByKey(ctx, key)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return dmnruntime.DecisionInstance{}, fmt.Errorf("failed to find decision instance by key %d: %w", key, err)
	}
	var processInstanceKey int64
	if result.ProcessInstanceKey.Valid {
		processInstanceKey = result.ProcessInstanceKey.Int64
	}
	return dmnruntime.DecisionInstance{
		Key:                      result.Key,
		DecisionId:               result.DecisionID,
		OutputVariables:          result.OutputVariables,
		EvaluatedDecisions:       result.EvaluatedDecisions,
		CreatedAt:                time.UnixMilli(result.CreatedAt),
		DmnResourceDefinitionKey: result.DmnResourceDefinitionKey,
		DecisionDefinitionKey:    result.DecisionDefinitionKey,
		ProcessInstanceKey:       processInstanceKey,
	}, nil
}

var _ storage.ProcessDefinitionStorageReader = &DB{}

func (rq *DB) FindLatestProcessDefinitionById(ctx context.Context, processDefinitionId string) (bpmnruntime.ProcessDefinition, error) {
	// a definition archived or deleted meanwhile is not cached as it was read
	cacheGeneration := rq.pdCache.Generation()
	var res bpmnruntime.ProcessDefinition
	dbDefinition, err := rq.Queries.FindLatestProcessDefinitionById(ctx, processDefinitionId)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return res, fmt.Errorf("failed to find latest process definition by id %s: %w", processDefinitionId, err)
	}

	pd, ok := rq.pdCache.Get(dbDefinition.Key)
	if ok {
		return pd, nil
	}

	var definitions bpmn20.TDefinitions
	err = xml.Unmarshal([]byte(dbDefinition.BpmnData), &definitions)
	if err != nil {
		return res, fmt.Errorf("failed to unmarshal xml data: %w", err)
	}

	res = bpmnruntime.ProcessDefinition{
		BpmnProcessId:   dbDefinition.BpmnProcessID,
		Version:         int32(dbDefinition.Version), // #nosec G115 -- definition versions are bounded well below MaxInt32
		Key:             dbDefinition.Key,
		Definitions:     definitions,
		BpmnData:        dbDefinition.BpmnData,
		BpmnProcessName: dbDefinition.BpmnProcessName,
		BpmnChecksum:    [16]byte(dbDefinition.BpmnChecksum),
		VersionTag:      dbDefinition.VersionTag,
		ArchivedAt:      processDefinitionArchivedAt(dbDefinition.ArchivedAt),
	}

	rq.pdCache.AddIfUnchanged(cacheGeneration, dbDefinition.Key, res)

	return res, nil
}

func (rq *DB) FindProcessDefinitionByIDAndVersion(ctx context.Context, processDefinitionID string, version int32) (bpmnruntime.ProcessDefinition, error) {
	// a definition archived or deleted meanwhile is not cached as it was read
	cacheGeneration := rq.pdCache.Generation()
	var res bpmnruntime.ProcessDefinition
	dbDefinition, err := rq.Queries.FindProcessDefinitionByIdAndVersion(ctx, sql.FindProcessDefinitionByIdAndVersionParams{
		BpmnProcessID: processDefinitionID,
		Version:       int64(version),
	})
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return res, fmt.Errorf("failed to find process definition by id %s and version %d: %w", processDefinitionID, version, err)
	}

	pd, ok := rq.pdCache.Get(dbDefinition.Key)
	if ok {
		return pd, nil
	}

	var definitions bpmn20.TDefinitions
	if err := xml.Unmarshal([]byte(dbDefinition.BpmnData), &definitions); err != nil {
		return res, fmt.Errorf("failed to unmarshal xml data: %w", err)
	}

	res = bpmnruntime.ProcessDefinition{
		BpmnProcessId:   dbDefinition.BpmnProcessID,
		Version:         int32(dbDefinition.Version), // #nosec G115 -- definition versions are bounded well below MaxInt32
		Key:             dbDefinition.Key,
		Definitions:     definitions,
		BpmnData:        dbDefinition.BpmnData,
		BpmnProcessName: dbDefinition.BpmnProcessName,
		BpmnChecksum:    [16]byte(dbDefinition.BpmnChecksum),
		VersionTag:      dbDefinition.VersionTag,
		ArchivedAt:      processDefinitionArchivedAt(dbDefinition.ArchivedAt),
	}

	rq.pdCache.AddIfUnchanged(cacheGeneration, dbDefinition.Key, res)
	return res, nil
}

func (rq *DB) FindLatestProcessDefinitionByIDAndVersionTag(ctx context.Context, processDefinitionID string, versionTag string) (bpmnruntime.ProcessDefinition, error) {
	// a definition archived or deleted meanwhile is not cached as it was read
	cacheGeneration := rq.pdCache.Generation()
	var res bpmnruntime.ProcessDefinition
	dbDefinition, err := rq.Queries.FindLatestProcessDefinitionByIdAndVersionTag(ctx, sql.FindLatestProcessDefinitionByIdAndVersionTagParams{
		BpmnProcessID: processDefinitionID,
		VersionTag:    versionTag,
	})
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return res, fmt.Errorf("failed to find latest process definition by id %s and version tag %q: %w", processDefinitionID, versionTag, err)
	}

	pd, ok := rq.pdCache.Get(dbDefinition.Key)
	if ok {
		return pd, nil
	}

	var definitions bpmn20.TDefinitions
	if err := xml.Unmarshal([]byte(dbDefinition.BpmnData), &definitions); err != nil {
		return res, fmt.Errorf("failed to unmarshal xml data: %w", err)
	}

	res = bpmnruntime.ProcessDefinition{
		BpmnProcessId:   dbDefinition.BpmnProcessID,
		Version:         int32(dbDefinition.Version), // #nosec G115 -- definition versions are bounded well below MaxInt32
		Key:             dbDefinition.Key,
		Definitions:     definitions,
		BpmnData:        dbDefinition.BpmnData,
		BpmnProcessName: dbDefinition.BpmnProcessName,
		BpmnChecksum:    [16]byte(dbDefinition.BpmnChecksum),
		VersionTag:      dbDefinition.VersionTag,
		ArchivedAt:      processDefinitionArchivedAt(dbDefinition.ArchivedAt),
	}

	rq.pdCache.AddIfUnchanged(cacheGeneration, dbDefinition.Key, res)
	return res, nil
}

func (rq *DB) FindProcessDefinitionByKey(ctx context.Context, processDefinitionKey int64) (bpmnruntime.ProcessDefinition, error) {
	pd, ok := rq.pdCache.Get(processDefinitionKey)
	if ok {
		return pd, nil
	}
	// a definition archived or deleted meanwhile is not cached as it was read
	cacheGeneration := rq.pdCache.Generation()

	var res bpmnruntime.ProcessDefinition
	dbDefinition, err := rq.Queries.FindProcessDefinitionByKey(ctx, processDefinitionKey)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return res, fmt.Errorf("failed to find latest process definition by key %d: %w", processDefinitionKey, err)
	}

	var definitions bpmn20.TDefinitions
	err = xml.Unmarshal([]byte(dbDefinition.BpmnData), &definitions)
	if err != nil {
		return res, fmt.Errorf("failed to unmarshal xml data: %w", err)
	}

	res = bpmnruntime.ProcessDefinition{
		BpmnProcessId:   dbDefinition.BpmnProcessID,
		Version:         int32(dbDefinition.Version), // #nosec G115 -- definition versions are bounded well below MaxInt32
		Key:             dbDefinition.Key,
		Definitions:     definitions,
		BpmnData:        dbDefinition.BpmnData,
		BpmnProcessName: dbDefinition.BpmnProcessName,
		BpmnChecksum:    [16]byte(dbDefinition.BpmnChecksum),
		VersionTag:      dbDefinition.VersionTag,
		ArchivedAt:      processDefinitionArchivedAt(dbDefinition.ArchivedAt),
	}

	rq.pdCache.AddIfUnchanged(cacheGeneration, processDefinitionKey, res)

	return res, nil
}

func (rq *DB) FindProcessDefinitionsById(ctx context.Context, processId string) ([]bpmnruntime.ProcessDefinition, error) {
	// a definition archived or deleted meanwhile is not cached as it was read
	cacheGeneration := rq.pdCache.Generation()
	dbDefinitions, err := rq.Queries.FindProcessDefinitionsById(ctx, processId)
	if err != nil {
		return nil, fmt.Errorf("failed to find process definitions by id %s: %w", processId, err)
	}

	res := make([]bpmnruntime.ProcessDefinition, len(dbDefinitions))
	for i, def := range dbDefinitions {
		pd, ok := rq.pdCache.Get(def.Key)
		if ok {
			res[i] = pd
			continue
		}

		var definitions bpmn20.TDefinitions
		err = xml.Unmarshal([]byte(def.BpmnData), &definitions)
		if err != nil {
			return res, fmt.Errorf("failed to unmarshal xml data: %w", err)
		}

		res[i] = bpmnruntime.ProcessDefinition{
			BpmnProcessId:   def.BpmnProcessID,
			Version:         int32(def.Version), // #nosec G115 -- definition versions are bounded well below MaxInt32
			Key:             def.Key,
			Definitions:     definitions,
			BpmnData:        def.BpmnData,
			BpmnProcessName: def.BpmnProcessName,
			BpmnChecksum:    [16]byte(def.BpmnChecksum),
			VersionTag:      def.VersionTag,
			ArchivedAt:      processDefinitionArchivedAt(def.ArchivedAt),
		}

		rq.pdCache.AddIfUnchanged(cacheGeneration, def.Key, res[i])
	}
	return res, nil
}

func (rq *DB) FindAllProcessDefinitions(ctx context.Context) ([]bpmnruntime.ProcessDefinition, error) {
	// a definition archived or deleted meanwhile is not cached as it was read
	cacheGeneration := rq.pdCache.Generation()
	dbDefinitions, err := rq.Queries.FindAllProcessDefinitions(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to find all process definitions: %w", err)
	}

	res := make([]bpmnruntime.ProcessDefinition, len(dbDefinitions))
	for i, def := range dbDefinitions {
		pd, ok := rq.pdCache.Get(def.Key)
		if ok {
			res[i] = pd
			continue
		}

		var definitions bpmn20.TDefinitions
		err = xml.Unmarshal([]byte(def.BpmnData), &definitions)
		if err != nil {
			return res, fmt.Errorf("failed to unmarshal xml data: %w", err)
		}

		res[i] = bpmnruntime.ProcessDefinition{
			BpmnProcessId:   def.BpmnProcessID,
			Version:         int32(def.Version), // #nosec G115 -- definition versions are bounded well below MaxInt32
			Key:             def.Key,
			Definitions:     definitions,
			BpmnData:        def.BpmnData,
			BpmnProcessName: def.BpmnProcessName,
			BpmnChecksum:    [16]byte(def.BpmnChecksum),
			VersionTag:      def.VersionTag,
			ArchivedAt:      processDefinitionArchivedAt(def.ArchivedAt),
		}

		rq.pdCache.AddIfUnchanged(cacheGeneration, def.Key, res[i])
	}
	return res, nil
}

var _ storage.ProcessDefinitionStorageWriter = &DB{}

// SaveProcessDefinition stores the definition and forgets a deletion of its
// key in one transaction (see SaveProcessDefinitionWith).
func (rq *DB) SaveProcessDefinition(ctx context.Context, definition bpmnruntime.ProcessDefinition) error {
	batch := rq.NewBatch()
	if err := batch.SaveProcessDefinition(ctx, definition); err != nil {
		return err
	}
	return batch.Flush(ctx)
}

// UpdateProcessDefinitionArchivedAt marks the process definition archived, or
// takes the mark back with nil. The cached copy of the definition carries the
// mark, so it is dropped as well.
func (rq *DB) UpdateProcessDefinitionArchivedAt(ctx context.Context, processDefinitionKey int64, archivedAt *time.Time) error {
	rq.pdCache.Remove(processDefinitionKey)
	defer rq.pdCache.Remove(processDefinitionKey)
	return UpdateProcessDefinitionArchivedAtWith(ctx, rq.Queries, processDefinitionKey, archivedAt)
}

func UpdateProcessDefinitionArchivedAtWith(ctx context.Context, db *sql.Queries, processDefinitionKey int64, archivedAt *time.Time) error {
	var archivedAtMillis ssql.NullInt64
	if archivedAt != nil {
		archivedAtMillis = ssql.NullInt64{Int64: archivedAt.UnixMilli(), Valid: true}
	}
	err := db.UpdateProcessDefinitionArchivedAt(ctx, sql.UpdateProcessDefinitionArchivedAtParams{
		ArchivedAt: archivedAtMillis,
		Key:        processDefinitionKey,
	})
	if err != nil {
		return fmt.Errorf("failed to update the archival of process definition %d: %w", processDefinitionKey, err)
	}
	return nil
}

// processDefinitionArchivedAt reads the archived_at column of a process
// definition: nil while the definition is not archived.
func processDefinitionArchivedAt(archivedAt ssql.NullInt64) *time.Time {
	if !archivedAt.Valid {
		return nil
	}
	return new(time.UnixMilli(archivedAt.Int64))
}

// SaveProcessDefinitionWith stores the definition. The key of a deleted
// definition is refused by the insert itself (the trigger
// process_definition_not_deleted of migration 0023), unless the deletion was
// forgotten before (ForgetProcessDefinitionDeletionWith).
func SaveProcessDefinitionWith(ctx context.Context, db *sql.Queries, definition bpmnruntime.ProcessDefinition) error {
	err := db.SaveProcessDefinition(ctx, sql.SaveProcessDefinitionParams{
		Key:             definition.Key,
		Version:         int64(definition.Version),
		BpmnProcessID:   definition.BpmnProcessId,
		BpmnData:        definition.BpmnData,
		BpmnChecksum:    definition.BpmnChecksum[:],
		BpmnProcessName: definition.BpmnProcessName,
		VersionTag:      definition.VersionTag,
	})
	if err != nil {
		return fmt.Errorf("failed to save process definition: %w", err)
	}
	return nil
}

var _ storage.ProcessInstanceStorageReader = &DB{}
var _ storage.CompleteProcessInstanceSnapshot = &DB{}

// CompleteProcessInstanceSnapshot reports that GetProcessInstance and
// inflateProcessInstance load the same current state as RefreshProcessInstance.
func (*DB) CompleteProcessInstanceSnapshot() {}

func (rq *DB) RefreshProcessInstance(ctx context.Context, processInstance bpmnruntime.ProcessInstance) (err error) {
	processInstanceKey := processInstance.ProcessInstance().Key
	dbInstance, err := rq.Queries.GetProcessInstance(ctx, processInstance.ProcessInstance().Key)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return fmt.Errorf("failed to find process instance by key %d: %w", processInstanceKey, err)
	}

	variables := map[string]any{}
	err = json.Unmarshal([]byte(dbInstance.Variables), &variables)
	if err != nil {
		return fmt.Errorf("failed to unmarshal variables: %w", err)
	}

	var parentToken bpmnruntime.ExecutionToken
	if dbInstance.ParentProcessExecutionToken.Valid {
		parentToken, err = rq.GetTokenByKey(ctx, dbInstance.ParentProcessExecutionToken.Int64)
		if err != nil {
			return fmt.Errorf("failed to find parent process execution token by key: %w", err)
		}
	}

	switch bpmnruntime.ProcessType(dbInstance.ProcessType) {
	case bpmnruntime.ProcessTypeDefault:
		processInstance.ProcessInstance().State = bpmnruntime.ActivityState(dbInstance.State)
		processInstance.ProcessInstance().VariableHolder = bpmnruntime.NewVariableHolder(nil, variables)
	case bpmnruntime.ProcessTypeMultiInstance:
		multiInstanceInstance, ok := processInstance.(*bpmnruntime.MultiInstanceInstance)
		if !ok {
			return fmt.Errorf("processInstance is not a MultiInstanceInstance")
		}
		multiInstanceInstance.ProcessInstance().State = bpmnruntime.ActivityState(dbInstance.State)
		multiInstanceInstance.ProcessInstance().VariableHolder = bpmnruntime.NewVariableHolder(nil, variables)
		multiInstanceInstance.ParentProcessExecutionToken = parentToken
	case bpmnruntime.ProcessTypeSubProcess:
		multiInstanceInstance, ok := processInstance.(*bpmnruntime.SubProcessInstance)
		if !ok {
			return fmt.Errorf("processInstance is not a SubProcessInstance")
		}
		multiInstanceInstance.ProcessInstance().State = bpmnruntime.ActivityState(dbInstance.State)
		multiInstanceInstance.ProcessInstance().VariableHolder = bpmnruntime.NewVariableHolder(nil, variables)
		multiInstanceInstance.ParentProcessExecutionToken = parentToken
	case bpmnruntime.ProcessTypeCallActivity:
		multiInstanceInstance, ok := processInstance.(*bpmnruntime.CallActivityInstance)
		if !ok {
			return fmt.Errorf("processInstance is not a CallActivityInstance")
		}
		multiInstanceInstance.ProcessInstance().State = bpmnruntime.ActivityState(dbInstance.State)
		multiInstanceInstance.ProcessInstance().VariableHolder = bpmnruntime.NewVariableHolder(nil, variables)
		multiInstanceInstance.ParentProcessExecutionToken = parentToken
	}
	processInstance.ProcessInstance().FlowNodeCount = dbInstance.FlowNodeCount
	return nil
}

func (rq *DB) FindProcessInstanceByKey(ctx context.Context, processInstanceKey int64) (bpmnruntime.ProcessInstance, error) {
	dbInstance, err := rq.Queries.GetProcessInstance(ctx, processInstanceKey)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return nil, fmt.Errorf("failed to find process instance by key %d: %w", processInstanceKey, err)
	}

	return rq.inflateProcessInstance(ctx, rq.Queries, dbInstance)
}

func (rq *DB) inflateProcessInstance(ctx context.Context, db *sql.Queries, dbInstance sql.ProcessInstance) (bpmnruntime.ProcessInstance, error) {
	var res bpmnruntime.ProcessInstance
	variables := map[string]any{}
	err := json.Unmarshal([]byte(dbInstance.Variables), &variables)
	if err != nil {
		return res, fmt.Errorf("failed to unmarshal variables: %w", err)
	}

	definition, err := rq.FindProcessDefinitionByKey(ctx, dbInstance.ProcessDefinitionKey)
	if err != nil {
		return res, err
	}

	var parentToken bpmnruntime.ExecutionToken
	if dbInstance.ParentProcessExecutionToken.Valid {
		parentToken, err = rq.GetTokenByKey(ctx, dbInstance.ParentProcessExecutionToken.Int64)
		if err != nil {
			return res, fmt.Errorf("failed to find parent process execution token by key: %w", err)
		}
	}

	var businessKey *string
	if dbInstance.BusinessKey.Valid {
		businessKey = new(dbInstance.BusinessKey.String)
	}

	switch bpmnruntime.ProcessType(dbInstance.ProcessType) {
	case bpmnruntime.ProcessTypeDefault:
		return &bpmnruntime.DefaultProcessInstance{
			ProcessInstanceData: bpmnruntime.ProcessInstanceData{
				Definition:     &definition,
				Key:            dbInstance.Key,
				BusinessKey:    businessKey,
				VariableHolder: bpmnruntime.NewVariableHolder(nil, variables),
				CreatedAt:      time.UnixMilli(dbInstance.CreatedAt),
				State:          bpmnruntime.ActivityState(dbInstance.State),
				StartElementId: sql.FromNullString(dbInstance.StartElementID),
				HistoryTTLSec:  sql.FromNullInt64(dbInstance.HistoryTtlSec),
				NestingDepth:   dbInstance.NestingDepth,
				FlowNodeCount:  dbInstance.FlowNodeCount,
			},
		}, nil
	case bpmnruntime.ProcessTypeMultiInstance:
		if !dbInstance.ParentProcessTargetElementInstanceKey.Valid ||
			!dbInstance.ParentProcessTargetElementID.Valid ||
			!dbInstance.ParentProcessExecutionToken.Valid {
			return res, fmt.Errorf("missing required parameters")
		}
		return &bpmnruntime.MultiInstanceInstance{
			ParentProcessExecutionToken:           parentToken,
			ParentProcessTargetElementInstanceKey: dbInstance.ParentProcessTargetElementInstanceKey.Int64,
			ParentProcessTargetElementId:          dbInstance.ParentProcessTargetElementID.String,
			ProcessInstanceData: bpmnruntime.ProcessInstanceData{
				Definition:     &definition,
				Key:            dbInstance.Key,
				BusinessKey:    businessKey,
				VariableHolder: bpmnruntime.NewVariableHolder(nil, variables),
				CreatedAt:      time.UnixMilli(dbInstance.CreatedAt),
				State:          bpmnruntime.ActivityState(dbInstance.State),
				StartElementId: sql.FromNullString(dbInstance.StartElementID),
				HistoryTTLSec:  sql.FromNullInt64(dbInstance.HistoryTtlSec),
				NestingDepth:   dbInstance.NestingDepth,
				FlowNodeCount:  dbInstance.FlowNodeCount,
			},
		}, nil
	case bpmnruntime.ProcessTypeSubProcess:
		if !dbInstance.ParentProcessTargetElementInstanceKey.Valid ||
			!dbInstance.ParentProcessTargetElementID.Valid ||
			!dbInstance.ParentProcessExecutionToken.Valid {
			return res, fmt.Errorf("missing required parameters")
		}
		return &bpmnruntime.SubProcessInstance{
			ParentProcessExecutionToken:           parentToken,
			ParentProcessTargetElementInstanceKey: dbInstance.ParentProcessTargetElementInstanceKey.Int64,
			ParentProcessTargetElementId:          dbInstance.ParentProcessTargetElementID.String,
			ProcessInstanceData: bpmnruntime.ProcessInstanceData{
				Definition:     &definition,
				Key:            dbInstance.Key,
				BusinessKey:    businessKey,
				VariableHolder: bpmnruntime.NewVariableHolder(nil, variables),
				CreatedAt:      time.UnixMilli(dbInstance.CreatedAt),
				State:          bpmnruntime.ActivityState(dbInstance.State),
				StartElementId: sql.FromNullString(dbInstance.StartElementID),
				HistoryTTLSec:  sql.FromNullInt64(dbInstance.HistoryTtlSec),
				NestingDepth:   dbInstance.NestingDepth,
				FlowNodeCount:  dbInstance.FlowNodeCount,
			},
		}, nil
	case bpmnruntime.ProcessTypeCallActivity:
		if !dbInstance.ParentProcessTargetElementInstanceKey.Valid ||
			!dbInstance.ParentProcessExecutionToken.Valid {
			return res, fmt.Errorf("missing required parameters")
		}
		return &bpmnruntime.CallActivityInstance{
			ParentProcessExecutionToken:           parentToken,
			ParentProcessTargetElementInstanceKey: dbInstance.ParentProcessTargetElementInstanceKey.Int64,
			ProcessInstanceData: bpmnruntime.ProcessInstanceData{
				Definition:     &definition,
				Key:            dbInstance.Key,
				BusinessKey:    businessKey,
				VariableHolder: bpmnruntime.NewVariableHolder(nil, variables),
				CreatedAt:      time.UnixMilli(dbInstance.CreatedAt),
				State:          bpmnruntime.ActivityState(dbInstance.State),
				StartElementId: sql.FromNullString(dbInstance.StartElementID),
				HistoryTTLSec:  sql.FromNullInt64(dbInstance.HistoryTtlSec),
				NestingDepth:   dbInstance.NestingDepth,
				FlowNodeCount:  dbInstance.FlowNodeCount,
			},
		}, nil
	default:
		return res, fmt.Errorf("not Supported Process Instance type %d", dbInstance.Key)
	}
}

func (rq *DB) FindProcessInstancesByParentExecutionTokenKey(ctx context.Context, parentExecutionTokenKey int64) ([]bpmnruntime.ProcessInstance, error) {
	var res []bpmnruntime.ProcessInstance
	dbInstances, err := rq.Queries.FindProcessesByParentExecutionToken(ctx, ssql.NullInt64{
		Int64: parentExecutionTokenKey,
		Valid: true,
	})
	if err != nil {
		return res, fmt.Errorf("failed to find process instances by parentExecutionTokenKey %d: %w", parentExecutionTokenKey, err)
	}

	for _, dbInstance := range dbInstances {
		inst, err := rq.inflateProcessInstance(ctx, rq.Queries, dbInstance)
		if err != nil {
			return res, fmt.Errorf("failed to inflate process instance: %w", err)
		}
		res = append(res, inst)
	}
	return res, nil
}

// HasActiveSubProcessInstance reports whether a ready or active subprocess instance exists.
func (rq *DB) HasActiveSubProcessInstance(ctx context.Context, processInstanceKey int64) (bool, error) {
	count, err := rq.Queries.CountActiveSubProcessInstances(ctx, sql.CountActiveSubProcessInstancesParams{
		ProcessInstanceKey: processInstanceKey,
		ProcessType:        int64(bpmnruntime.ProcessTypeSubProcess),
		ActiveState:        int64(bpmnruntime.ActivityStateActive),
		ReadyState:         int64(bpmnruntime.ActivityStateReady),
	})
	if err != nil {
		return false, fmt.Errorf("failed to count active sub-process instances for process instance %d: %w", processInstanceKey, err)
	}
	return count > 0, nil
}

func (rq *DB) FindActiveProcessInstancesByDefinitionKeyAndStartElementId(ctx context.Context, processDefinitionKey int64, startElementId string) ([]bpmnruntime.ProcessInstance, error) {
	var res []bpmnruntime.ProcessInstance
	dbInstances, err := rq.Queries.FindActiveProcessInstancesByDefinitionKeyAndStartElementId(ctx, sql.FindActiveProcessInstancesByDefinitionKeyAndStartElementIdParams{
		ProcessDefinitionKey: processDefinitionKey,
		StartElementID:       sql.ToNullString(&startElementId),
	})
	if err != nil {
		return res, fmt.Errorf("failed to find active process instances by definition key %d and start element %s: %w", processDefinitionKey, startElementId, err)
	}
	for _, dbInstance := range dbInstances {
		inst, err := rq.inflateProcessInstance(ctx, rq.Queries, dbInstance)
		if err != nil {
			return res, fmt.Errorf("failed to inflate process instance: %w", err)
		}
		res = append(res, inst)
	}
	return res, nil
}

func (rq *DB) FindCancellableRootProcessInstanceKeys(ctx context.Context, processDefinitionKey int64, afterKey int64, limit int) ([]int64, error) {
	keys, err := rq.Queries.FindCancellableRootProcessInstanceKeysByDefinitionKey(ctx, sql.FindCancellableRootProcessInstanceKeysByDefinitionKeyParams{
		ProcessDefinitionKey: processDefinitionKey,
		AfterKey:             afterKey,
		Limit:                int64(limit),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find cancellable root process instances of process definition %d: %w", processDefinitionKey, err)
	}
	return keys, nil
}

var _ storage.ProcessInstanceStorageWriter = &DB{}

func (rq *DB) SaveProcessInstance(ctx context.Context, processInstance bpmnruntime.ProcessInstance) error {
	return SaveProcessInstanceWith(ctx, rq, processInstance)
}

func SaveProcessInstanceWith(ctx context.Context, db Querier, processInstance bpmnruntime.ProcessInstance) error {
	return saveProcessInstanceWithFlowNodeIncrement(ctx, db, processInstance, 0)
}

func saveProcessInstanceWithFlowNodeIncrement(ctx context.Context, db Querier, processInstance bpmnruntime.ProcessInstance, flowNodeCountIncrement int64) error {
	varStr, err := json.Marshal(processInstance.ProcessInstance().VariableHolder.LocalVariables())
	if err != nil {
		return fmt.Errorf("failed to marshal variables for instance %d: %w", processInstance.ProcessInstance().Key, err)
	}

	var businessKey string
	var bkFound bool
	if processInstance.ProcessInstance().BusinessKey != nil {
		businessKey = *processInstance.ProcessInstance().BusinessKey
		bkFound = true
	} else if processInstance.GetParentProcessInstanceKey() == nil {
		businessKey, bkFound = appcontext.BusinessKeyFromContext(ctx)
	}

	var parentProcessExecutionToken ssql.NullInt64
	var parentProcessTargetElementID ssql.NullString
	var parentProcessTargetElementInstanceKey ssql.NullInt64
	switch typedInstance := processInstance.(type) {
	case *bpmnruntime.DefaultProcessInstance:
		parentProcessExecutionToken = ssql.NullInt64{
			Int64: 0,
			Valid: false,
		}
	case *bpmnruntime.MultiInstanceInstance:
		parentProcessExecutionToken = ssql.NullInt64{
			Int64: typedInstance.ParentProcessExecutionToken.Key,
			Valid: true,
		}
		parentProcessTargetElementID = ssql.NullString{
			String: typedInstance.ParentProcessTargetElementId,
			Valid:  true,
		}
		parentProcessTargetElementInstanceKey = ssql.NullInt64{
			Int64: typedInstance.ParentProcessTargetElementInstanceKey,
			Valid: true,
		}
	case *bpmnruntime.SubProcessInstance:
		parentProcessExecutionToken = ssql.NullInt64{
			Int64: typedInstance.ParentProcessExecutionToken.Key,
			Valid: true,
		}
		parentProcessTargetElementID = ssql.NullString{
			String: typedInstance.ParentProcessTargetElementId,
			Valid:  true,
		}
		parentProcessTargetElementInstanceKey = ssql.NullInt64{
			Int64: typedInstance.ParentProcessTargetElementInstanceKey,
			Valid: true,
		}
	case *bpmnruntime.CallActivityInstance:
		parentProcessExecutionToken = ssql.NullInt64{
			Int64: typedInstance.ParentProcessExecutionToken.Key,
			Valid: true,
		}
		parentProcessTargetElementID = ssql.NullString{
			String: "",
			Valid:  false,
		}
		parentProcessTargetElementInstanceKey = ssql.NullInt64{
			Int64: typedInstance.ParentProcessTargetElementInstanceKey,
			Valid: true,
		}
	default:
		return fmt.Errorf("not Supported Process Instance type %d", processInstance.ProcessInstance().Key)
	}

	err = db.getQueries().SaveProcessInstance(ctx, sql.SaveProcessInstanceParams{
		Key:                                   processInstance.ProcessInstance().Key,
		ProcessDefinitionKey:                  processInstance.ProcessInstance().Definition.Key,
		CreatedAt:                             processInstance.ProcessInstance().CreatedAt.UnixMilli(),
		State:                                 int64(processInstance.ProcessInstance().State),
		BusinessKey:                           ssql.NullString{String: businessKey, Valid: bkFound},
		Variables:                             string(varStr),
		ParentProcessExecutionToken:           parentProcessExecutionToken,
		ParentProcessTargetElementID:          parentProcessTargetElementID,
		ParentProcessTargetElementInstanceKey: parentProcessTargetElementInstanceKey,
		ProcessType:                           int64(processInstance.Type()),
		StartElementID:                        sql.ToNullString(processInstance.ProcessInstance().StartElementId),
		NestingDepth:                          processInstance.ProcessInstance().NestingDepth,
		FlowNodeCountIncrement:                flowNodeCountIncrement,
	})
	if err != nil {
		return fmt.Errorf("failed to save process instance %d: %w", processInstance.ProcessInstance().Key, err)
	}
	if processInstance.ProcessInstance().State == bpmnruntime.ActivityStateReady {
		var historyTTLSec ssql.NullInt64
		// The history TTL is carried on the in-memory runtime object: root
		// instances take it from the request context at creation, and child
		// instances inherit their parent's TTL when they are created (see
		// resolveHistoryTTL and the child instance construction sites). This
		// avoids a synchronous read of the parent here, which on a follower
		// lagging on replication (ConsistencyLevel_NONE) could miss the parent
		// and assign the resuming request's TTL instead of the parent's.
		if ttl := processInstance.ProcessInstance().HistoryTTLSec; ttl != nil {
			historyTTLSec = ssql.NullInt64{Valid: true, Int64: *ttl}
		} else if !parentProcessExecutionToken.Valid {
			// Fallback for root instances that reached this point without a TTL
			// resolved on the runtime object (e.g. created through a path that
			// bypasses resolveHistoryTTL): honour the request context.
			if historyTTL, found := appcontext.HistoryTTLFromContext(ctx); found {
				historyTTLSec = ssql.NullInt64{Valid: true, Int64: int64(historyTTL.Seconds())}
			}
		}
		if historyTTLSec.Valid {
			err = db.getQueries().SetProcessInstanceTTL(ctx, sql.SetProcessInstanceTTLParams{
				HistoryTTLSec: historyTTLSec,
				Key:           processInstance.ProcessInstance().Key,
			})
			if err != nil {
				return fmt.Errorf("failed to set process instance TTL %d: %w", processInstance.ProcessInstance().Key, err)
			}
		}
	}
	if processInstance.ProcessInstance().State == bpmnruntime.ActivityStateCompleted ||
		processInstance.ProcessInstance().State == bpmnruntime.ActivityStateTerminated {
		pi, err := db.getReadDB().Queries.GetProcessInstance(ctx, processInstance.ProcessInstance().Key)
		if err != nil {
			return fmt.Errorf("failed to read process instance for history processing: %w", err)
		}
		if !pi.HistoryTtlSec.Valid {
			return nil
		}
		toDeleteTime := time.Now().Add(time.Duration(pi.HistoryTtlSec.Int64) * time.Second)
		err = db.getQueries().SetProcessInstanceTTL(ctx, sql.SetProcessInstanceTTLParams{
			HistoryDeleteSec: ssql.NullInt64{Valid: true, Int64: toDeleteTime.Unix()},
			Key:              processInstance.ProcessInstance().Key,
		})
		if err != nil {
			return fmt.Errorf("failed to set process instance deletion mark: %w", err)
		}
	}
	return nil
}

var _ storage.TimerStorageReader = &DB{}

func (rq *DB) GetTimer(ctx context.Context, timerKey int64) (bpmnruntime.Timer, error) {
	sqlcTimer, err := rq.Queries.GetTimerByKey(ctx, timerKey)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return bpmnruntime.Timer{}, fmt.Errorf("failed to find timer by key %d: %w", timerKey, err)
	}
	timers, err := rq.inflateTimers(ctx, []sql.Timer{sqlcTimer})
	if err != nil || len(timers) != 1 {
		return bpmnruntime.Timer{}, err
	}
	return timers[0], nil
}

func (rq *DB) FindTokenActiveTimerSubscriptions(ctx context.Context, tokenKey int64) ([]bpmnruntime.Timer, error) {
	dbTimers, err := rq.Queries.FindTokenTimers(ctx, sql.FindTokenTimersParams{
		ExecutionToken: ssql.NullInt64{Int64: tokenKey, Valid: true},
		State:          int64(bpmnruntime.TimerStateCreated),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find active element timers for token %d: %w", tokenKey, err)
	}

	return rq.inflateTimers(ctx, dbTimers)
}

func (rq *DB) FindProcessInstanceTimers(ctx context.Context, processInstanceKey int64, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error) {
	dbTimers, err := rq.Queries.FindProcessInstanceTimersInState(ctx, sql.FindProcessInstanceTimersInStateParams{
		ProcessInstanceKey: ssql.NullInt64{Int64: processInstanceKey, Valid: true},
		State:              int64(state),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find element timers for process instance %d: %w", processInstanceKey, err)
	}

	return rq.inflateTimers(ctx, dbTimers)
}

func (rq *DB) FindProcessDefinitionTimers(ctx context.Context, processDefinitionKey int64, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error) {
	dbTimers, err := rq.Queries.FindProcessDefinitionTimersInState(ctx, sql.FindProcessDefinitionTimersInStateParams{
		ProcessDefinitionKey: processDefinitionKey,
		State:                int64(state),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find timers for process definition %d: %w", processDefinitionKey, err)
	}

	return rq.inflateTimers(ctx, dbTimers)
}

func (rq *DB) FindProcessInstanceTimersByElement(ctx context.Context, processInstanceKey int64, elementId string, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error) {
	dbTimers, err := rq.Queries.FindProcessInstanceTimersInStateByElement(ctx, sql.FindProcessInstanceTimersInStateByElementParams{
		ProcessInstanceKey: ssql.NullInt64{Int64: processInstanceKey, Valid: true},
		ElementID:          elementId,
		State:              int64(state),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find timers for process instance %d element %s: %w", processInstanceKey, elementId, err)
	}

	return rq.inflateTimers(ctx, dbTimers)
}

func (rq *DB) FindProcessDefinitionTimersByElement(ctx context.Context, processDefinitionKey int64, elementId string, state bpmnruntime.TimerState) ([]bpmnruntime.Timer, error) {
	dbTimers, err := rq.Queries.FindProcessDefinitionTimersInStateByElement(ctx, sql.FindProcessDefinitionTimersInStateByElementParams{
		ProcessDefinitionKey: processDefinitionKey,
		ElementID:            elementId,
		State:                int64(state),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find timers for process definition %d element %s: %w", processDefinitionKey, elementId, err)
	}

	return rq.inflateTimers(ctx, dbTimers)
}

func (rq *DB) FindTimersTo(ctx context.Context, end time.Time) ([]bpmnruntime.Timer, error) {
	dbTimers, err := rq.Queries.FindTimersInStateTillDueAt(ctx, sql.FindTimersInStateTillDueAtParams{
		State: int64(bpmnruntime.TimerStateCreated),
		DueAt: end.UnixMilli(),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find timers till %s in state CREATED: %w", end, err)
	}

	return rq.inflateTimers(ctx, dbTimers)
}

// inflateTokensInItems populates token details from database for items that have token references.
// It's a helper to avoid duplicating token loading/inflation logic across multiple functions.
// works for both pointer and value token fields by using callback functions.
func inflateTokensInItems(ctx context.Context, q *sql.Queries, items int, getTokenKey func(i int) int64, setToken func(i int, t bpmnruntime.ExecutionToken)) error {
	tokensToLoad := make([]int64, 0)
	for i := 0; i < items; i++ {
		if key := getTokenKey(i); key != 0 {
			tokensToLoad = append(tokensToLoad, key)
		}
	}

	if len(tokensToLoad) == 0 {
		return nil
	}

	loadedTokens, err := q.GetTokens(ctx, tokensToLoad)
	if err != nil {
		return fmt.Errorf("failed to load tokens: %w", err)
	}

	for _, loadedToken := range loadedTokens {
		// we might have the same token registered for multiple items (event base gateway) so we have to go through whole array
		for i := 0; i < items; i++ {
			if getTokenKey(i) == loadedToken.Key {
				setToken(i, bpmnruntime.ExecutionToken{
					Key:                loadedToken.Key,
					ElementInstanceKey: loadedToken.ElementInstanceKey,
					ElementId:          loadedToken.ElementID,
					ProcessInstanceKey: loadedToken.ProcessInstanceKey,
					State:              bpmnruntime.TokenState(loadedToken.State),
				})
			}
		}
	}
	return nil
}

func (rq *DB) inflateTimers(ctx context.Context, dbTimers []sql.Timer) ([]bpmnruntime.Timer, error) {
	res := make([]bpmnruntime.Timer, len(dbTimers))
	tokensToLoad := make([]int64, 0)
	for i, timer := range dbTimers {
		var processInstanceKey *int64
		if timer.ProcessInstanceKey.Valid {
			processInstanceKey = &timer.ProcessInstanceKey.Int64
		}
		var elementInstanceKey *int64
		if timer.ElementInstanceKey.Valid {
			elementInstanceKey = &timer.ElementInstanceKey.Int64
		}
		var executionToken *bpmnruntime.ExecutionToken
		if timer.ExecutionToken.Valid {
			executionToken = &bpmnruntime.ExecutionToken{Key: timer.ExecutionToken.Int64}
		}
		res[i] = bpmnruntime.Timer{
			ElementId:            timer.ElementID,
			ElementInstanceKey:   elementInstanceKey,
			Key:                  timer.Key,
			ProcessDefinitionKey: timer.ProcessDefinitionKey,
			ProcessInstanceKey:   processInstanceKey,
			TimerState:           bpmnruntime.TimerState(timer.State),
			CreatedAt:            time.UnixMilli(timer.CreatedAt),
			DueAt:                time.UnixMilli(timer.DueAt),
			Token:                executionToken,
			ResolvedCycle:        timer.ResolvedCycle.String,
		}
		if executionToken != nil {
			tokensToLoad = append(tokensToLoad, executionToken.Key)
		}
		res[i].Duration = res[i].DueAt.Sub(res[i].CreatedAt)
	}
	loadedTokens, err := rq.Queries.GetTokens(ctx, tokensToLoad)
	if err != nil {
		return nil, fmt.Errorf("failed to load timer subscriptions tokens: %w", err)
	}
	for _, token := range loadedTokens {
		// we might have the same token registered for multiple subs (event base gateway) so we have to go through whole array
		for i := range res {
			if res[i].Token != nil && res[i].Token.Key == token.Key {
				res[i].Token = &bpmnruntime.ExecutionToken{
					Key:                token.Key,
					ElementInstanceKey: token.ElementInstanceKey,
					ElementId:          token.ElementID,
					ProcessInstanceKey: token.ProcessInstanceKey,
					State:              bpmnruntime.TokenState(token.State),
				}
			}
		}
	}
	return res, nil
}

var _ storage.TimerStorageWriter = &DB{}

func (rq *DB) SaveTimer(ctx context.Context, timer bpmnruntime.Timer) error {
	return SaveTimerWith(ctx, rq.Queries, timer)
}

func (rq *DB) DeleteProcessDefinitionsTimers(ctx context.Context, processDefinitionKeys []int64) error {
	return rq.Queries.DeleteProcessDefinitionsTimers(ctx, processDefinitionKeys)
}

var _ storage.TimerAdvancer = &DB{}

// The statements of AdvanceTimers are not among the queries of internal/sql,
// as sqlc does not read an UPDATE which starts from a recursive WITH. Their
// parameters are the duration in milliseconds, the process instance key or
// NULL, and the states Created and Triggered.
//
// The instance above another one is found through the token which started it.
const (
	advanceTimersScope = `
WITH RECURSIVE instance_tree(instance_key) AS (
	SELECT ?2
	UNION
	SELECT child.key
	FROM instance_tree
		INNER JOIN execution_token AS parent_token ON parent_token.process_instance_key = instance_tree.instance_key
		INNER JOIN process_instance AS child ON child.parent_process_execution_token = parent_token.key
)`
	advanceWaitingTimers = advanceTimersScope + `
UPDATE timer
SET due_at = due_at - ?1
WHERE state = ?3
	AND (?2 IS NULL OR process_instance_key IN (SELECT instance_key FROM instance_tree))`
	// The timers of instances and those of the start events of definitions, which have no instance, are
	// matched apart: neither index serves both, as each of them has one key which all timers may share.
	advanceFiredTimersOfWaitingElements = advanceTimersScope + `
UPDATE timer
SET due_at = due_at - ?1
WHERE key IN (
	SELECT fired.key
	FROM timer AS waiting
		INNER JOIN timer AS fired INDEXED BY idx_fk_timer_process_instance_key
			ON fired.process_instance_key = waiting.process_instance_key
			AND fired.process_definition_key = waiting.process_definition_key
			AND fired.element_id = waiting.element_id
	WHERE waiting.state = ?3
		AND fired.state = ?4
		AND (?2 IS NULL OR waiting.process_instance_key IN (SELECT instance_key FROM instance_tree))
	UNION ALL
	SELECT fired.key
	FROM timer AS waiting
		INNER JOIN timer AS fired INDEXED BY idx_fk_timer_process_definition_key
			ON fired.process_definition_key = waiting.process_definition_key
			AND fired.element_id = waiting.element_id
	WHERE ?2 IS NULL
		AND waiting.state = ?3
		AND fired.state = ?4
		AND waiting.process_instance_key IS NULL
		AND fired.process_instance_key IS NULL
)`
)

func (rq *DB) AdvanceTimers(ctx context.Context, by time.Duration, processInstanceKey *int64) (int64, error) {
	var scope any
	if processInstanceKey != nil {
		scope = *processInstanceKey
	}
	created, triggered := int64(bpmnruntime.TimerStateCreated), int64(bpmnruntime.TimerStateTriggered)
	waiting, err := rq.generateStatement(advanceWaitingTimers, by.Milliseconds(), scope, created)
	if err != nil {
		return 0, fmt.Errorf("failed to create the statement which advances the waiting timers: %w", err)
	}
	fired, err := rq.generateStatement(advanceFiredTimersOfWaitingElements, by.Milliseconds(), scope, created, triggered)
	if err != nil {
		return 0, fmt.Errorf("failed to create the statement which advances the fired timers: %w", err)
	}
	results, err := rq.ExecuteStatements(ctx, []*proto.Statement{waiting, fired})
	if err != nil {
		return 0, fmt.Errorf("failed to advance timers: %w", err)
	}
	for _, result := range results {
		if message := statementErrorMessage(result); message != "" {
			return 0, fmt.Errorf("failed to advance timers: %s", message)
		}
	}
	return results[0].GetE().GetRowsAffected(), nil
}

func SaveTimerWith(ctx context.Context, db *sql.Queries, timer bpmnruntime.Timer) error {
	var processInstanceKey ssql.NullInt64
	if timer.ProcessInstanceKey != nil {
		processInstanceKey = ssql.NullInt64{Int64: *timer.ProcessInstanceKey, Valid: true}
	}
	var elementInstanceKey ssql.NullInt64
	if timer.ElementInstanceKey != nil {
		elementInstanceKey = ssql.NullInt64{Int64: *timer.ElementInstanceKey, Valid: true}
	}
	var executionTokenKey ssql.NullInt64
	if timer.Token != nil {
		executionTokenKey = ssql.NullInt64{Int64: timer.Token.Key, Valid: true}
	}
	err := db.SaveTimer(ctx, sql.SaveTimerParams{
		Key:                  timer.GetKey(),
		ElementID:            timer.ElementId,
		ElementInstanceKey:   elementInstanceKey,
		ProcessDefinitionKey: timer.ProcessDefinitionKey,
		ProcessInstanceKey:   processInstanceKey,
		State:                int64(timer.TimerState),
		CreatedAt:            timer.CreatedAt.UnixMilli(),
		DueAt:                timer.DueAt.UnixMilli(),
		ExecutionToken:       executionTokenKey,
		ResolvedCycle:        ssql.NullString{String: timer.ResolvedCycle, Valid: timer.ResolvedCycle != ""},
	})
	if err != nil {
		return fmt.Errorf("failed to save timer %d: %w", timer.GetKey(), err)
	}
	return nil
}

var _ storage.JobStorageReader = &DB{}

// GetJobsInStateByTokenKey returns the jobs attached to an execution token whose state is in the supplied set.
func (rq *DB) GetJobsInStateByTokenKey(ctx context.Context, tokenKey int64, states []bpmnruntime.ActivityState) ([]bpmnruntime.Job, error) {
	int64States := make([]int64, len(states))
	for _, s := range states {
		int64States = append(int64States, int64(s))
	}
	dbJobs, err := rq.Queries.GetJobsInStateByTokenKey(ctx, sql.GetJobsInStateByTokenKeyParams{
		ExecutionTokenKey: tokenKey,
		States:            int64States,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find pending process instance jobs for execution token key %d: %w", tokenKey, err)
	}
	return rq.buildJobsWithTokens(ctx, dbJobs)
}

// FindActiveJobsByType returns the jobs in an active state whose worker-routing Type matches jobType
// and which are not waiting out a retry backoff.
func (rq *DB) FindActiveJobsByType(ctx context.Context, jobType string) ([]bpmnruntime.Job, error) {
	jobs, err := rq.Queries.FindActiveJobsByType(ctx, sql.FindActiveJobsByTypeParams{
		Type: jobType,
		Now:  time.Now().UnixMilli(),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find active jobs for type %s: %w", jobType, err)
	}
	return rq.buildJobsWithTokens(ctx, jobs)
}

// FindJobByJobKey returns the job identified by jobKey.
func (rq *DB) FindJobByJobKey(ctx context.Context, jobKey int64) (bpmnruntime.Job, error) {
	job, err := rq.Queries.FindJobByJobKey(ctx, jobKey)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return bpmnruntime.Job{}, fmt.Errorf("failed to find job with key %d: %w", jobKey, err)
	}
	tokens, err := rq.Queries.GetTokens(ctx, []int64{job.ExecutionToken})
	if err != nil {
		return bpmnruntime.Job{}, fmt.Errorf("failed to find job token %d: %w", job.ExecutionToken, err)
	}
	if len(tokens) != 1 {
		return bpmnruntime.Job{}, fmt.Errorf("failed to find job token %d in the database", job.ExecutionToken)
	}
	res, err := buildJob(rq.logger, job)
	if err != nil {
		return bpmnruntime.Job{}, err
	}
	res.Token = buildToken(tokens[0])
	return res, nil
}

// FindPendingProcessInstanceJobs returns the pending jobs owned by the given process instance.
func (rq *DB) FindPendingProcessInstanceJobs(ctx context.Context, processInstanceKey int64) ([]bpmnruntime.Job, error) {
	dbJobs, err := rq.Queries.FindProcessInstanceJobsInState(ctx, sql.FindProcessInstanceJobsInStateParams{
		ProcessInstanceKey: processInstanceKey,
		States:             []int64{int64(bpmnruntime.ActivityStateCompleting), int64(bpmnruntime.ActivityStateActive), int64(bpmnruntime.ActivityStateFailed)},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find pending process instance jobs for process instance key %d: %w", processInstanceKey, err)
	}
	return rq.buildJobsWithTokens(ctx, dbJobs)
}

// FindJobFailures returns the failures without an error code reported for the job, newest first.
func (rq *DB) FindJobFailures(ctx context.Context, jobKey int64) ([]bpmnruntime.JobFailure, error) {
	failures, err := rq.Queries.FindJobFailuresByJobKey(ctx, jobKey)
	if err != nil {
		return nil, fmt.Errorf("failed to find failures of job %d: %w", jobKey, err)
	}
	res := make([]bpmnruntime.JobFailure, len(failures))
	for i, failure := range failures {
		res[i] = BuildJobFailure(failure)
	}
	return res, nil
}

// HasJobFailureOfDelivery reports whether the job recorded a failure naming the delivery token.
func (rq *DB) HasJobFailureOfDelivery(ctx context.Context, jobKey int64, deliveryToken int64) (bool, error) {
	recorded, err := rq.Queries.HasJobFailureOfDelivery(ctx, sql.HasJobFailureOfDeliveryParams{
		JobKey:        jobKey,
		DeliveryToken: sql.ToNullInt64(&deliveryToken),
	})
	if err != nil {
		return false, fmt.Errorf("failed to find a failure of delivery %d of job %d: %w", deliveryToken, jobKey, err)
	}
	return recorded == 1, nil
}

// BuildJobFailure maps a persisted job failure row into its runtime representation.
func BuildJobFailure(failure sql.JobFailure) bpmnruntime.JobFailure {
	var incidentKey *int64
	if failure.IncidentKey.Valid {
		incidentKey = new(failure.IncidentKey.Int64)
	}
	return bpmnruntime.JobFailure{
		Key:                failure.Key,
		JobKey:             failure.JobKey,
		ProcessInstanceKey: failure.ProcessInstanceKey,
		Attempt:            int32(failure.Attempt), // #nosec G115 -- the engine writes this column from an int32 field
		FailedAt:           time.UnixMilli(failure.FailedAt),
		RetryAt:            nullInt64ToTimePtr(failure.RetryAt),
		Message:            failure.Message,
		IncidentKey:        incidentKey,
		DeliveryToken:      sql.FromNullInt64(failure.DeliveryToken),
	}
}

// buildJobsWithTokens maps job rows and hydrates their execution tokens with a single query. A job
// whose token could not be loaded keeps a token carrying only its key.
func (rq *DB) buildJobsWithTokens(ctx context.Context, dbJobs []sql.Job) ([]bpmnruntime.Job, error) {
	res := make([]bpmnruntime.Job, len(dbJobs))
	tokensToLoad := make([]int64, len(dbJobs))
	for i, dbJob := range dbJobs {
		job, err := buildJob(rq.logger, dbJob)
		if err != nil {
			return nil, err
		}
		res[i] = job
		tokensToLoad[i] = dbJob.ExecutionToken
	}
	tokens, err := rq.Queries.GetTokens(ctx, tokensToLoad)
	if err != nil {
		return nil, fmt.Errorf("failed to find job tokens: %w", err)
	}
	for _, token := range tokens {
		// several jobs may share a token (event based gateway), so every job is looked at
		for i := range res {
			if res[i].Token.Key == token.Key {
				res[i].Token = buildToken(token)
			}
		}
	}
	return res, nil
}

// buildJob maps a persisted job row into its runtime representation; the token
// carries only its key. A stored backoff policy which no longer parses, as
// after a change of its format, is logged and read as none, so that the
// engine's default applies: the reads which terminate or cancel an instance
// go through here too, and one unreadable row must not keep them from every
// job of the instance.
func buildJob(logger hclog.Logger, job sql.Job) (bpmnruntime.Job, error) {
	var inputVariables map[string]interface{}
	if job.InputVariables != "" {
		if err := json.Unmarshal([]byte(job.InputVariables), &inputVariables); err != nil {
			return bpmnruntime.Job{}, fmt.Errorf("failed to unmarshal input variables of job %d: %w", job.Key, err)
		}
	}
	var outputVariables map[string]interface{}
	if job.OutputVariables.Valid && job.OutputVariables.String != "" {
		if err := json.Unmarshal([]byte(job.OutputVariables.String), &outputVariables); err != nil {
			return bpmnruntime.Job{}, fmt.Errorf("failed to unmarshal output variables of job %d: %w", job.Key, err)
		}
	}
	headers, err := sql.JobHeadersFromJSON(job.Headers)
	if err != nil {
		return bpmnruntime.Job{}, fmt.Errorf("failed to unmarshal headers of job %d: %w", job.Key, err)
	}
	var retryBackoff []time.Duration
	if job.RetryBackoff.Valid && job.RetryBackoff.String != "" {
		policy, err := extensions.ParseRetryBackoff(job.RetryBackoff.String)
		if err != nil {
			logger.Warn("stored retry backoff of job cannot be read, the engine default applies", "jobKey", job.Key, "retryBackoff", job.RetryBackoff.String, "err", err)
		}
		retryBackoff = policy
	}
	return bpmnruntime.Job{
		ElementId:          job.ElementID,
		ElementType:        job.ElementType,
		Kind:               bpmnruntime.JobKind(job.Kind),
		ListenerEventType:  job.ListenerEventType.String,
		ElementInstanceKey: job.ElementInstanceKey,
		ProcessInstanceKey: job.ProcessInstanceKey,
		Key:                job.Key,
		Type:               job.Type,
		State:              bpmnruntime.ActivityState(job.State),
		CreatedAt:          time.UnixMilli(job.CreatedAt),
		Token: bpmnruntime.ExecutionToken{
			Key: job.ExecutionToken,
		},
		InputVariables:       inputVariables,
		OutputVariables:      outputVariables,
		Assignee:             sql.FromNullString(job.Assignee),
		Headers:              headers,
		Retries:              int32(job.Retries),  // #nosec G115 -- the engine writes this column from an int32 field
		Attempts:             int32(job.Attempts), // #nosec G115 -- the engine writes this column from an int32 field
		RetryAt:              nullInt64ToTimePtr(job.RetryAt),
		LastFailureMessage:   sql.FromNullString(job.LastFailureMessage),
		RetryBackoff:         retryBackoff,
		RetriesSetByOperator: job.RetriesSetByOperator != 0,
		DeliveryToken:        job.DeliveryToken,
		FailedDeliveryToken:  job.FailedDeliveryToken,
	}, nil
}

func buildToken(token sql.ExecutionToken) bpmnruntime.ExecutionToken {
	return bpmnruntime.ExecutionToken{
		Key:                token.Key,
		ElementInstanceKey: token.ElementInstanceKey,
		ElementId:          token.ElementID,
		ProcessInstanceKey: token.ProcessInstanceKey,
		State:              bpmnruntime.TokenState(token.State),
	}
}

var _ storage.JobStorageWriter = &DB{}

func (rq *DB) SaveJob(ctx context.Context, job bpmnruntime.Job) error {
	return SaveJobWith(ctx, rq.Queries, job)
}

// jobHeadersToJSON marshals job headers for storage. Empty headers are stored as '{}'.
func jobHeadersToJSON(headers map[string]string) (string, error) {
	if len(headers) == 0 {
		return "{}", nil
	}
	raw, err := json.Marshal(headers)
	if err != nil {
		return "", fmt.Errorf("failed to marshal job headers: %w", err)
	}
	return string(raw), nil
}

// SaveJobWith persists job using the supplied sql.Queries handle.
func SaveJobWith(ctx context.Context, db *sql.Queries, job bpmnruntime.Job) error {
	inputVariableBytes, err := json.Marshal(job.InputVariables)
	if err != nil {
		return fmt.Errorf("failed to marshal input variables for job %d: %w", job.GetKey(), err)
	}
	headersJSON, err := jobHeadersToJSON(job.Headers)
	if err != nil {
		return fmt.Errorf("failed to marshal headers for job %d: %w", job.GetKey(), err)
	}
	var outputVariableBytes []byte
	if job.OutputVariables != nil {
		outputVariableBytes, err = json.Marshal(job.OutputVariables)
		if err != nil {
			return fmt.Errorf("failed to marshal output variables for job %d: %w", job.GetKey(), err)
		}
	}
	var outputVariables ssql.NullString
	if outputVariableBytes != nil {
		outputVariables = ssql.NullString{String: string(outputVariableBytes), Valid: true}
	}
	err = db.SaveJob(ctx, sql.SaveJobParams{
		Key:                  job.GetKey(),
		ElementID:            job.ElementId,
		ElementType:          job.ElementType,
		ElementInstanceKey:   job.ElementInstanceKey,
		ProcessInstanceKey:   job.ProcessInstanceKey,
		Type:                 job.Type,
		State:                int64(job.GetState()),
		CreatedAt:            job.CreatedAt.UnixMilli(),
		InputVariables:       string(inputVariableBytes),
		OutputVariables:      outputVariables,
		ExecutionToken:       job.Token.Key,
		Assignee:             sql.ToNullString(job.Assignee),
		Retries:              int64(job.Retries),
		Attempts:             int64(job.Attempts),
		RetryAt:              timePtrToNullInt64(job.RetryAt),
		LastFailureMessage:   sql.ToNullString(job.LastFailureMessage),
		RetryBackoff:         ssql.NullString{String: extensions.FormatRetryBackoff(job.RetryBackoff), Valid: len(job.RetryBackoff) > 0},
		RetriesSetByOperator: sqlFlag(job.RetriesSetByOperator),
		DeliveryToken:        job.DeliveryToken,
		FailedDeliveryToken:  job.FailedDeliveryToken,
		Headers:              headersJSON,
		Kind:                 int64(job.Kind),
		ListenerEventType:    ssql.NullString{String: job.ListenerEventType, Valid: job.ListenerEventType != ""},
	})
	if err != nil {
		return fmt.Errorf("failed to save job %d: %w", job.GetKey(), err)
	}
	return nil
}

// RecordJobDeliveries raises the delivery token of every job the job manager
// is about to hand out, in one write, and returns the jobs it recorded a
// delivery for, each carrying the token of its delivery. A job which no longer
// waits for a worker, waits out a backoff set since it was loaded, or for which
// another delivery was recorded since, is left out and must not be handed out.
func (rq *DB) RecordJobDeliveries(ctx context.Context, jobs []sql.Job) ([]sql.Job, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	batch := &DBBatch{db: rq}
	queries := sql.New(batch)
	now := time.Now().UnixMilli()
	for _, job := range jobs {
		if _, err := queries.RecordJobDelivery(ctx, sql.RecordJobDeliveryParams{
			Key:                 job.Key,
			DeliveryToken:       job.DeliveryToken + 1,
			LoadedDeliveryToken: job.DeliveryToken,
			Now:                 now,
		}); err != nil {
			return nil, fmt.Errorf("failed to prepare the delivery of job %d: %w", job.Key, err)
		}
	}
	results, err := rq.ExecuteStatements(ctx, batch.stmtToRun)
	if err != nil {
		return nil, fmt.Errorf("failed to record the delivery of %d jobs on partition %d: %w", len(jobs), rq.Partition, err)
	}
	recorded := make([]sql.Job, 0, len(jobs))
	for i, result := range results {
		if message := statementErrorMessage(result); message != "" {
			// the statements run in one transaction, so none of them was applied
			return nil, fmt.Errorf("failed to record the delivery of job %d on partition %d: %s", jobs[i].Key, rq.Partition, message)
		}
		if result.GetE().GetRowsAffected() == 1 {
			delivered := jobs[i]
			delivered.DeliveryToken++
			recorded = append(recorded, delivered)
		}
	}
	return recorded, nil
}

// WithdrawJobDeliveries takes back the tokens of deliveries which were
// recorded but never sent, each job carrying the token of its delivery, in one
// write, so that the delivery before each counts again, and returns the jobs
// whose token went back, each carrying the token it has now. A delivery
// recorded since is left alone.
func (rq *DB) WithdrawJobDeliveries(ctx context.Context, jobs []sql.Job) ([]sql.Job, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	batch := &DBBatch{db: rq}
	queries := sql.New(batch)
	for _, job := range jobs {
		if _, err := queries.WithdrawJobDelivery(ctx, sql.WithdrawJobDeliveryParams{
			Key:                   job.Key,
			DeliveryToken:         job.DeliveryToken,
			PreviousDeliveryToken: job.DeliveryToken - 1,
		}); err != nil {
			return nil, fmt.Errorf("failed to prepare the withdrawal of delivery %d of job %d: %w", job.DeliveryToken, job.Key, err)
		}
	}
	results, err := rq.ExecuteStatements(ctx, batch.stmtToRun)
	if err != nil {
		return nil, fmt.Errorf("failed to withdraw the delivery of %d jobs on partition %d: %w", len(jobs), rq.Partition, err)
	}
	withdrawn := make([]sql.Job, 0, len(jobs))
	for i, result := range results {
		if message := statementErrorMessage(result); message != "" {
			// the statements run in one transaction, so none of them was applied
			return nil, fmt.Errorf("failed to withdraw delivery %d of job %d on partition %d: %s", jobs[i].DeliveryToken, jobs[i].Key, rq.Partition, message)
		}
		if result.GetE().GetRowsAffected() == 1 {
			previous := jobs[i]
			previous.DeliveryToken--
			withdrawn = append(withdrawn, previous)
		}
	}
	return withdrawn, nil
}

func (rq *DB) SaveJobFailure(ctx context.Context, failure bpmnruntime.JobFailure) error {
	return SaveJobFailureWith(ctx, rq.Queries, failure)
}

// SaveJobFailureWith persists a job failure using the supplied sql.Queries handle.
func SaveJobFailureWith(ctx context.Context, db *sql.Queries, failure bpmnruntime.JobFailure) error {
	err := db.SaveJobFailure(ctx, sql.SaveJobFailureParams{
		Key:                failure.Key,
		JobKey:             failure.JobKey,
		ProcessInstanceKey: failure.ProcessInstanceKey,
		Attempt:            int64(failure.Attempt),
		FailedAt:           failure.FailedAt.UnixMilli(),
		RetryAt:            timePtrToNullInt64(failure.RetryAt),
		Message:            failure.Message,
		IncidentKey:        sql.ToNullInt64(failure.IncidentKey),
		DeliveryToken:      sql.ToNullInt64(failure.DeliveryToken),
	})
	if err != nil {
		return fmt.Errorf("failed to save failure %d of job %d: %w", failure.Attempt, failure.JobKey, err)
	}
	return nil
}

func (rq *DB) SaveMessageSubscriptionPointer(ctx context.Context, pointer sql.MessageSubscriptionPointer) error {
	if _, restoring := RestoreTokenFromContext(ctx); restoring {
		// Restore reconciliation writes subscriptions into a fenced partition;
		// the routing pointer would go through the ordinary (unfenced)
		// cross-partition RPC and be refused. The coordinator wipes and rebuilds
		// every pointer table from the authoritative subscription rows after
		// definition sync, so no pointer is written here.
		return nil
	}
	zenState := rq.zenState()
	ptrPartitionId := zenState.GetPartitionIdForMessageSubscriptionPointer(pointer.Name, pointer.CorrelationKey)
	upsertPointer := func() error {
		err := rq.Queries.SaveMessageSubscriptionPointer(ctx, sql.SaveMessageSubscriptionPointerParams{
			State:                  pointer.State,
			CreatedAt:              pointer.CreatedAt,
			Name:                   pointer.Name,
			CorrelationKey:         pointer.CorrelationKey,
			MessageSubscriptionKey: pointer.MessageSubscriptionKey,
		})
		if err != nil {
			return fmt.Errorf("failed to save message subscription pointer for message subscription %d: %w", pointer.MessageSubscriptionKey, err)
		}
		return nil
	}

	if rq.Partition == ptrPartitionId && rq.Store.IsLeader() {
		oldPointer, err := rq.Queries.FindMessageSubscriptionPointer(ctx, sql.FindMessageSubscriptionPointerParams{
			CorrelationKey: pointer.CorrelationKey,
			Name:           pointer.Name,
			FilterState:    int64(bpmnruntime.ActivityStateActive),
		})
		// if pointer does not exist create it
		if errors.Is(err, sql.ErrNoRows) {
			return upsertPointer()
		}
		if pointer.State != int64(bpmnruntime.ActivityStateActive) {
			return upsertPointer()
		}

		// check if message is active in partition
		msgPartitionId := zenflake.GetPartitionId(oldPointer.MessageSubscriptionKey)
		messageLeader, err := rq.client.PartitionLeader(msgPartitionId)
		if err != nil {
			return fmt.Errorf("failed to get partition %d leader client: %w", msgPartitionId, err)
		}
		foundMessage, err := messageLeader.FindActiveMessage(ctx, &zenproto.FindActiveMessageRequest{
			Name:                   &oldPointer.Name,
			CorrelationKey:         &oldPointer.CorrelationKey,
			MessageSubscriptionKey: &oldPointer.MessageSubscriptionKey,
		})
		if grpccode.NotFound == status.Code(err) {
			// if message is not active
			return upsertPointer()
		} else if err != nil {
			return fmt.Errorf("failed to check if message assigned to pointer is active: %w", err)
		}

		// check if pointer exists
		// if yes check if message exists in its partition
		//   if the message is active forbid creation of new ptr
		//   if the message is completed overwrite ptr
		return fmt.Errorf("message %d has already active subscription for this correlationKey", foundMessage.Key)
	}

	leader, err := rq.client.PartitionLeader(ptrPartitionId)
	if err != nil {
		return fmt.Errorf("failed to get client for partition leader %d: %w", ptrPartitionId, err)
	}
	resp, err := leader.SetMessageSubscriptionPointer(ctx, &zenproto.SetMessageSubscriptionPointerRequest{
		State:                  &pointer.State,
		CreatedAt:              &pointer.CreatedAt,
		Name:                   &pointer.Name,
		CorrelationKey:         &pointer.CorrelationKey,
		MessageSubscriptionKey: &pointer.MessageSubscriptionKey,
		PartitionId:            &ptrPartitionId,
	})
	if err != nil || resp.Error != nil {
		e := fmt.Errorf("failed to save message subscription pointer for message subscription %d: %w", pointer.MessageSubscriptionKey, err)
		if err != nil {
			return fmt.Errorf("%w: %w", e, err)
		} else if resp.Error != nil {
			return fmt.Errorf("%w: %w", e, errors.New(resp.Error.GetMessage()))
		}
	}
	return nil
}

func (rq *DB) FindActiveMessageSubscriptionPointer(ctx context.Context, name string, correlationKey string) (sql.MessageSubscriptionPointer, error) {
	dbMessageSub, err := rq.Queries.FindMessageSubscriptionPointer(ctx, sql.FindMessageSubscriptionPointerParams{
		CorrelationKey: correlationKey,
		Name:           name,
		FilterState:    int64(bpmnruntime.ActivityStateActive),
	})
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return dbMessageSub, fmt.Errorf("failed to find ready message subscription pointer for name %s correlationKey %s: %w", name, correlationKey, err)
	}

	return dbMessageSub, nil
}

func (rq *DB) FindMessageSubscriptionByName(ctx context.Context, name string, correlationKey *string, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error) {
	dbMessageSub, err := rq.Queries.FindMessageSubscriptionByNameAndCorrelationKeyAndState(ctx, sql.FindMessageSubscriptionByNameAndCorrelationKeyAndStateParams{
		Name:           name,
		CorrelationKey: sql.ToNullString(correlationKey),
		State:          int64(state),
	})
	correlationKeyStr := "<nil>"
	if correlationKey != nil {
		correlationKeyStr = *correlationKey
	}
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return nil, fmt.Errorf("can't find message subscription by name %s, correlationKey %s: %w",
			name, correlationKeyStr, err)

	}

	res, err := rq.inflateMessageSubscription(ctx, dbMessageSub, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to inflate message subscription by name %s, correlationKey %s: %w",
			name, correlationKeyStr, err)
	}
	return res, nil
}

func (rq *DB) FindDefinitionMessageSubscription(ctx context.Context, processDefinitionKey int64, elementId string, name string, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error) {
	dbMessageSub, err := rq.Queries.FindDefinitionMessageSubscription(ctx, sql.FindDefinitionMessageSubscriptionParams{
		ProcessDefinitionKey: processDefinitionKey,
		ElementID:            elementId,
		Name:                 name,
		State:                int64(state),
	})
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return nil, fmt.Errorf("can't find definition message subscription for processDefinition=%d elementId=%s name=%s: %w",
			processDefinitionKey, elementId, name, err)
	}

	res, err := rq.inflateMessageSubscription(ctx, dbMessageSub, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to inflate definition message subscription for processDefinition=%d elementId=%s name=%s: %w",
			processDefinitionKey, elementId, name, err)
	}
	return res, nil
}

func (rq *DB) inflateMessageSubscription(ctx context.Context, dbMessage sql.MessageSubscription, messageToken *bpmnruntime.ExecutionToken) (bpmnruntime.MessageSubscription, error) {
	switch bpmnruntime.MessageSubscriptionType(dbMessage.Type) {
	case bpmnruntime.MessageSubscriptionTypeToken:
		return rq.inflateTokenMessageSubscription(ctx, dbMessage, messageToken)
	case bpmnruntime.MessageSubscriptionTypeInstance:
		return inflateInstanceMessageSubscription(dbMessage)
	case bpmnruntime.MessageSubscriptionTypeDefinition:
		return inflateDefinitionMessageSubscription(dbMessage)
	default:
		return nil, fmt.Errorf("unknown message subscription type %d", dbMessage.Type)
	}
}

func nullInt64Pointer(value ssql.NullInt64) *int64 {
	if !value.Valid {
		return nil
	}
	return new(value.Int64)
}

func (rq *DB) inflateTokenMessageSubscription(ctx context.Context, dbMessage sql.MessageSubscription, messageToken *bpmnruntime.ExecutionToken) (*bpmnruntime.TokenMessageSubscription, error) {
	if !dbMessage.ExecutionToken.Valid ||
		!dbMessage.CorrelationKey.Valid ||
		!dbMessage.ProcessInstanceKey.Valid {
		return nil, fmt.Errorf("missing required parameters")
	}
	if messageToken == nil {
		loadedTokens, err := rq.Queries.GetTokens(ctx, []int64{dbMessage.ExecutionToken.Int64})
		if err != nil || len(loadedTokens) != 1 {
			return nil, fmt.Errorf("failed to load message subscription token: %w", err)
		}
		messageToken = &bpmnruntime.ExecutionToken{
			Key:                loadedTokens[0].Key,
			ElementInstanceKey: loadedTokens[0].ElementInstanceKey,
			ElementId:          loadedTokens[0].ElementID,
			ProcessInstanceKey: loadedTokens[0].ProcessInstanceKey,
			State:              bpmnruntime.TokenState(loadedTokens[0].State),
		}
	}
	return &bpmnruntime.TokenMessageSubscription{
		Token:              *messageToken,
		ProcessInstanceKey: dbMessage.ProcessInstanceKey.Int64,
		CorrelationKey:     dbMessage.CorrelationKey.String,
		MessageSubscriptionData: bpmnruntime.MessageSubscriptionData{
			Key:                  dbMessage.Key,
			ElementInstanceKey:   nullInt64Pointer(dbMessage.ElementInstanceKey),
			ElementId:            dbMessage.ElementID,
			Name:                 dbMessage.Name,
			State:                bpmnruntime.ActivityState(dbMessage.State),
			ProcessDefinitionKey: dbMessage.ProcessDefinitionKey,
			CreatedAt:            time.UnixMilli(dbMessage.CreatedAt),
		},
	}, nil
}

func inflateInstanceMessageSubscription(dbMessage sql.MessageSubscription) (*bpmnruntime.InstanceMessageSubscription, error) {
	if !dbMessage.ProcessInstanceKey.Valid ||
		!dbMessage.CorrelationKey.Valid {
		return nil, fmt.Errorf("missing required parameters")
	}
	return &bpmnruntime.InstanceMessageSubscription{
		ProcessInstanceKey: dbMessage.ProcessInstanceKey.Int64,
		CorrelationKey:     dbMessage.CorrelationKey.String,
		MessageSubscriptionData: bpmnruntime.MessageSubscriptionData{
			Key:                  dbMessage.Key,
			ElementInstanceKey:   nullInt64Pointer(dbMessage.ElementInstanceKey),
			ElementId:            dbMessage.ElementID,
			Name:                 dbMessage.Name,
			State:                bpmnruntime.ActivityState(dbMessage.State),
			ProcessDefinitionKey: dbMessage.ProcessDefinitionKey,
			CreatedAt:            time.UnixMilli(dbMessage.CreatedAt),
		},
	}, nil
}

func inflateDefinitionMessageSubscription(dbMessage sql.MessageSubscription) (*bpmnruntime.DefinitionMessageSubscription, error) {
	return &bpmnruntime.DefinitionMessageSubscription{
		MessageSubscriptionData: bpmnruntime.MessageSubscriptionData{
			Key:                  dbMessage.Key,
			ElementInstanceKey:   nullInt64Pointer(dbMessage.ElementInstanceKey),
			ElementId:            dbMessage.ElementID,
			Name:                 dbMessage.Name,
			State:                bpmnruntime.ActivityState(dbMessage.State),
			ProcessDefinitionKey: dbMessage.ProcessDefinitionKey,
			CreatedAt:            time.UnixMilli(dbMessage.CreatedAt),
		},
	}, nil
}

var _ storage.MessageStorageReader = &DB{}

func (rq *DB) FindTokenMessageSubscriptions(ctx context.Context, tokenKey int64, state bpmnruntime.ActivityState) ([]bpmnruntime.MessageSubscription, error) {
	dbMessages, err := rq.Queries.FindTokenMessageSubscriptions(ctx, sql.FindTokenMessageSubscriptionsParams{
		ExecutionToken: sql.ToNullInt64(&tokenKey),
		State:          int64(state),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find token message subscriptions for token %d in state %d: %w", tokenKey, state, err)
	}

	res := make([]bpmnruntime.MessageSubscription, len(dbMessages))
	loadedTokens, err := rq.Queries.GetTokens(ctx, []int64{tokenKey})
	if err != nil || len(loadedTokens) != 1 {
		return res, fmt.Errorf("failed to load message subscription token: %w", err)
	}
	token := bpmnruntime.ExecutionToken{
		Key:                loadedTokens[0].Key,
		ElementInstanceKey: loadedTokens[0].ElementInstanceKey,
		ElementId:          loadedTokens[0].ElementID,
		ProcessInstanceKey: loadedTokens[0].ProcessInstanceKey,
		State:              bpmnruntime.TokenState(loadedTokens[0].State),
	}

	for i, mes := range dbMessages {
		res[i], err = rq.inflateMessageSubscription(ctx, mes, &token)
		if err != nil {
			return res, fmt.Errorf("failed to inflate message subscription: %w", err)
		}
	}
	return res, nil
}

func (rq *DB) FindMessageSubscriptionByKey(ctx context.Context, messageSubscriptionKey int64, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error) {
	return rq.findMessageSubscriptionByKey(ctx, rq.Queries, messageSubscriptionKey, state)
}

var _ storage.CommittedMessageSubscriptionReader = &DB{}

// FindCommittedMessageSubscriptionByKey is FindMessageSubscriptionByKey at
// STRONG consistency: the read is an entry of the raft log of its own. It is
// for the caller which has to know what became of a write that reported an
// error. Such a write may be in the log, not committed yet, when the node lost
// its leadership with it on its way. On a node which does not lead the read
// fails. On one which leads, again or still, its entry comes after every entry
// the log holds, so it is answered once those are applied, the write among
// them if it is committed, and a write the log does not hold is lost.
//
// A LINEARIZABLE read would do as long as a write which reported an error is
// never left on its way on a node which still leads in the same term, as
// rqlite and raft have it today: it waits for what is committed, not for what
// is appended. The read through the log does not rest on that.
func (rq *DB) FindCommittedMessageSubscriptionByKey(ctx context.Context, messageSubscriptionKey int64, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error) {
	return rq.findMessageSubscriptionByKey(ctx, sql.New(strongDBTX{DB: rq}), messageSubscriptionKey, state)
}

// strongDBTX runs the generated queries at STRONG read consistency, through
// the raft log (see FindCommittedMessageSubscriptionByKey); writes and
// prepared statements are the partition's own.
type strongDBTX struct {
	*DB
}

func (s strongDBTX) QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error) {
	return s.DB.queryContextAt(ctx, proto.ConsistencyLevel_STRONG, query, args...)
}

func (s strongDBTX) QueryRowContext(ctx context.Context, query string, args ...interface{}) *sql.Row {
	rows, err := s.QueryContext(ctx, query, args...)
	if err != nil {
		return sql.ConstructRow(ctx, []string{}, []string{}, nil, err)
	}
	defer func() { _ = rows.Close() }()
	if !rows.Next() {
		return sql.ConstructRow(ctx, []string{}, []string{}, nil, sql.ErrNoRows)
	}
	return sql.ConstructRowFromRows(ctx, rows, nil)
}

func (rq *DB) findMessageSubscriptionByKey(ctx context.Context, queries *sql.Queries, messageSubscriptionKey int64, state bpmnruntime.ActivityState) (bpmnruntime.MessageSubscription, error) {
	var res bpmnruntime.MessageSubscription
	dbMessageSub, err := queries.GetMessageSubscriptionByKey(ctx, sql.GetMessageSubscriptionByKeyParams{
		Key:   messageSubscriptionKey,
		State: int64(state),
	})
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return res, fmt.Errorf("failed to find active message subscription %d: %w", messageSubscriptionKey, err)
	}

	res, err = rq.inflateMessageSubscription(ctx, dbMessageSub, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to inflate message subscription by key %d: %w", messageSubscriptionKey, err)
	}
	return res, nil
}

func (rq *DB) FindProcessInstanceMessageSubscriptions(ctx context.Context, processInstanceKey int64, state bpmnruntime.ActivityState) ([]bpmnruntime.MessageSubscription, error) {
	dbMessages, err := rq.Queries.FindProcessInstanceMessageSubscriptions(ctx, sql.FindProcessInstanceMessageSubscriptionsParams{
		ProcessInstanceKey: sql.ToNullInt64(&processInstanceKey),
		State:              int64(state),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find message subscriptions for process %d: %w", processInstanceKey, err)
	}
	res := make([]bpmnruntime.MessageSubscription, len(dbMessages))
	tokensToLoad := make([]int64, len(dbMessages))
	for i, mes := range dbMessages {
		if mes.ExecutionToken.Valid {
			tokensToLoad[i] = mes.ExecutionToken.Int64
		}
	}
	loadedTokens, err := rq.Queries.GetTokens(ctx, tokensToLoad)
	if err != nil {
		return nil, fmt.Errorf("failed to load message subscriptions tokens: %w", err)
	}
	tokensByKey := make(map[int64]sql.ExecutionToken, len(loadedTokens))
	for _, token := range loadedTokens {
		tokensByKey[token.Key] = token
	}
	for i, mes := range dbMessages {
		var messageToken *bpmnruntime.ExecutionToken
		if mes.ExecutionToken.Valid {
			if token, ok := tokensByKey[mes.ExecutionToken.Int64]; ok {
				messageToken = &bpmnruntime.ExecutionToken{
					Key:                token.Key,
					ElementInstanceKey: token.ElementInstanceKey,
					ElementId:          token.ElementID,
					ProcessInstanceKey: token.ProcessInstanceKey,
					State:              bpmnruntime.TokenState(token.State),
				}
			}
		}
		res[i], err = rq.inflateMessageSubscription(ctx, mes, messageToken)
		if err != nil {
			return nil, fmt.Errorf("failed to inflate message subscription %d: %w", mes.Key, err)
		}
	}
	return res, nil
}

var _ storage.MessageStorageWriter = &DB{}

func (rq *DB) SaveMessageSubscription(ctx context.Context, subscription bpmnruntime.MessageSubscription) error {
	var correlationKey *string
	switch subscription := subscription.(type) {
	case *bpmnruntime.TokenMessageSubscription:
		correlationKey = &subscription.CorrelationKey
	case *bpmnruntime.InstanceMessageSubscription:
		correlationKey = &subscription.CorrelationKey
	case *bpmnruntime.DefinitionMessageSubscription:
		correlationKey = new("")
	}
	if correlationKey != nil {
		err := rq.SaveMessageSubscriptionPointer(ctx, sql.MessageSubscriptionPointer{
			State:                  int64(subscription.MessageSubscription().State),
			CreatedAt:              subscription.MessageSubscription().CreatedAt.UnixMilli(),
			Name:                   subscription.MessageSubscription().Name,
			CorrelationKey:         *correlationKey,
			MessageSubscriptionKey: subscription.MessageSubscription().Key,
		})
		if err != nil {
			return fmt.Errorf("failed to update message %d pointer: %w", subscription.MessageSubscription().Key, err)
		}
	}

	return SaveMessageSubscriptionWith(ctx, rq.Queries, subscription)
}

func (rq *DB) DeleteProcessDefinitionsMessageSubscriptions(ctx context.Context, processDefinitionKeys []int64) error {
	if err := rq.Queries.DeleteProcessDefinitionsMessageSubscriptionPointers(ctx, processDefinitionKeys); err != nil {
		return fmt.Errorf("failed to delete message subscription pointers for process definitions %v: %w", processDefinitionKeys, err)
	}
	if err := rq.Queries.DeleteProcessDefinitionsMessageSubscriptions(ctx, processDefinitionKeys); err != nil {
		return fmt.Errorf("failed to delete message subscriptions for process definitions %v: %w", processDefinitionKeys, err)
	}
	return nil
}

func SaveMessageSubscriptionWith(ctx context.Context, db *sql.Queries, subscription bpmnruntime.MessageSubscription) error {
	var processInstanceKey ssql.NullInt64
	var executionTokenKey ssql.NullInt64
	var correlationKey ssql.NullString
	var elementInstanceKey ssql.NullInt64
	if key := subscription.MessageSubscription().ElementInstanceKey; key != nil {
		elementInstanceKey = ssql.NullInt64{Int64: *key, Valid: true}
	}
	var messageSubscriptionType bpmnruntime.MessageSubscriptionType
	switch subscription := subscription.(type) {
	case *bpmnruntime.TokenMessageSubscription:
		messageSubscriptionType = bpmnruntime.MessageSubscriptionTypeToken
		executionTokenKey = ssql.NullInt64{
			Int64: subscription.Token.Key,
			Valid: true,
		}
		processInstanceKey = ssql.NullInt64{
			Int64: subscription.ProcessInstanceKey,
			Valid: true,
		}
		correlationKey = ssql.NullString{
			String: subscription.CorrelationKey,
			Valid:  true,
		}
	case *bpmnruntime.InstanceMessageSubscription:
		messageSubscriptionType = bpmnruntime.MessageSubscriptionTypeInstance
		processInstanceKey = ssql.NullInt64{
			Int64: subscription.ProcessInstanceKey,
			Valid: true,
		}
		correlationKey = ssql.NullString{
			String: subscription.CorrelationKey,
			Valid:  true,
		}
	case *bpmnruntime.DefinitionMessageSubscription:
		messageSubscriptionType = bpmnruntime.MessageSubscriptionTypeDefinition
	default:
		return fmt.Errorf("unsupported subscription type: %T", subscription)
	}
	err := db.SaveMessageSubscription(ctx, sql.SaveMessageSubscriptionParams{
		Key:                  subscription.MessageSubscription().Key,
		ElementID:            subscription.MessageSubscription().ElementId,
		ProcessDefinitionKey: subscription.MessageSubscription().ProcessDefinitionKey,
		ProcessInstanceKey:   processInstanceKey,
		ElementInstanceKey:   elementInstanceKey,
		Name:                 subscription.MessageSubscription().Name,
		State:                int64(subscription.MessageSubscription().State),
		CreatedAt:            subscription.MessageSubscription().CreatedAt.UnixMilli(),
		ExecutionToken:       executionTokenKey,
		CorrelationKey:       correlationKey,
		Type:                 int64(messageSubscriptionType),
	})
	if err != nil {
		return fmt.Errorf("failed to save message subscription %d: %w", subscription.MessageSubscription().Key, err)
	}
	return nil
}

var _ storage.TokenStorageReader = &DB{}

func (rq *DB) GetCompletedTokensForProcessInstance(ctx context.Context, processInstanceKey int64) ([]bpmnruntime.ExecutionToken, error) {
	return GetTokensForProcessInstance(ctx, rq.Queries, rq.Partition, processInstanceKey, []int64{int64(bpmnruntime.TokenStateCompleted)})
}

func (rq *DB) GetTokenByKey(ctx context.Context, key int64) (bpmnruntime.ExecutionToken, error) {
	token, err := rq.Queries.GetTokens(ctx, []int64{key})
	if err != nil {
		return bpmnruntime.ExecutionToken{}, fmt.Errorf("failed to find token by key %d: %w", key, err)
	}
	if len(token) != 1 {
		return bpmnruntime.ExecutionToken{}, fmt.Errorf("invalid key %d: %w", key, storage.ErrNotFound)
	}

	return bpmnruntime.ExecutionToken{
		Key:                token[0].Key,
		ElementInstanceKey: token[0].ElementInstanceKey,
		ElementId:          token[0].ElementID,
		ProcessInstanceKey: token[0].ProcessInstanceKey,
		State:              bpmnruntime.TokenState(token[0].State),
		CreatedAt:          time.UnixMilli(token[0].CreatedAt),
	}, nil
}

func (rq *DB) GetRunningTokens(ctx context.Context) ([]bpmnruntime.ExecutionToken, error) {
	return GetActiveTokens(ctx, rq.Queries, rq.Partition)
}

func (rq *DB) FindRunningTokensAfter(ctx context.Context, afterTokenKey int64, limit int64) ([]bpmnruntime.ExecutionToken, error) {
	tokens, err := rq.Queries.GetRunningTokensAfter(ctx, sql.GetRunningTokensAfterParams{
		State:         int64(bpmnruntime.TokenStateRunning),
		AfterTokenKey: afterTokenKey,
		RowLimit:      limit,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find running tokens after key %d: %w", afterTokenKey, err)
	}
	return mapExecutionTokens(tokens), nil
}

func (rq *DB) FindRecoverableRunningTokens(
	ctx context.Context,
	afterTokenKey int64,
	runningBefore time.Time,
	limit int64,
) ([]bpmnruntime.ExecutionToken, error) {
	tokens, err := rq.Queries.GetRecoverableRunningTokens(ctx, sql.GetRecoverableRunningTokensParams{
		State:         int64(bpmnruntime.TokenStateRunning),
		AfterTokenKey: afterTokenKey,
		RunningBefore: runningBefore.UnixMilli(),
		RowLimit:      limit,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find recoverable running tokens after key %d: %w", afterTokenKey, err)
	}
	return mapExecutionTokens(tokens), nil
}

func GetActiveTokens(ctx context.Context, db *sql.Queries, partitionId uint32) ([]bpmnruntime.ExecutionToken, error) {
	tokens, err := db.GetTokensInState(ctx, int64(bpmnruntime.TokenStateRunning))
	return mapExecutionTokens(tokens), err
}

func mapExecutionTokens(tokens []sql.ExecutionToken) []bpmnruntime.ExecutionToken {
	res := make([]bpmnruntime.ExecutionToken, len(tokens))
	for i, tok := range tokens {
		res[i] = bpmnruntime.ExecutionToken{
			Key:                tok.Key,
			ElementInstanceKey: tok.ElementInstanceKey,
			ElementId:          tok.ElementID,
			ProcessInstanceKey: tok.ProcessInstanceKey,
			State:              bpmnruntime.TokenState(tok.State),
			CreatedAt:          time.UnixMilli(tok.CreatedAt),
		}
	}
	return res
}

func (rq *DB) GetAllTokensForProcessInstance(ctx context.Context, processInstanceKey int64) ([]bpmnruntime.ExecutionToken, error) {
	tokens, err := rq.Queries.GetAllTokensForProcessInstance(ctx, processInstanceKey)
	res := make([]bpmnruntime.ExecutionToken, len(tokens))
	for i, tok := range tokens {
		res[i] = bpmnruntime.ExecutionToken{
			Key:                tok.Key,
			ElementInstanceKey: tok.ElementInstanceKey,
			ElementId:          tok.ElementID,
			ProcessInstanceKey: tok.ProcessInstanceKey,
			State:              bpmnruntime.TokenState(tok.State),
			CreatedAt:          time.UnixMilli(tok.CreatedAt),
		}
	}
	return res, err
}

func (rq *DB) GetActiveTokensForProcessInstance(ctx context.Context, processInstanceKey int64) ([]bpmnruntime.ExecutionToken, error) {
	return GetTokensForProcessInstance(ctx, rq.Queries, rq.Partition, processInstanceKey, []int64{int64(bpmnruntime.TokenStateWaiting), int64(bpmnruntime.TokenStateRunning), int64(bpmnruntime.TokenStateFailed)})
}

func GetTokensForProcessInstance(ctx context.Context, db *sql.Queries, partitionId uint32, processInstanceKey int64, states []int64) ([]bpmnruntime.ExecutionToken, error) {
	tokens, err := db.GetTokensForProcessInstance(ctx, sql.GetTokensForProcessInstanceParams{
		ProcessInstanceKey: processInstanceKey,
		States:             states,
	})
	res := make([]bpmnruntime.ExecutionToken, len(tokens))
	for i, tok := range tokens {
		res[i] = bpmnruntime.ExecutionToken{
			Key:                tok.Key,
			ElementInstanceKey: tok.ElementInstanceKey,
			ElementId:          tok.ElementID,
			ProcessInstanceKey: tok.ProcessInstanceKey,
			State:              bpmnruntime.TokenState(tok.State),
			CreatedAt:          time.UnixMilli(tok.CreatedAt),
		}
	}
	return res, err
}

var _ storage.TokenStorageWriter = &DB{}

func (rq *DB) SaveToken(ctx context.Context, token bpmnruntime.ExecutionToken) error {
	return SaveToken(ctx, rq.Queries, token)
}

func SaveToken(ctx context.Context, db *sql.Queries, token bpmnruntime.ExecutionToken) error {
	return db.SaveToken(ctx, sql.SaveTokenParams{
		Key:                token.Key,
		ElementInstanceKey: token.ElementInstanceKey,
		ElementID:          token.ElementId,
		ProcessInstanceKey: token.ProcessInstanceKey,
		State:              int64(token.State),
		CreatedAt:          time.Now().UnixMilli(),
	})
}

var _ storage.FlowElementInstanceReader = &DB{}

func (rq *DB) GetFlowElementInstanceCountByProcessInstanceKey(ctx context.Context, processInstanceKey int64) (int64, error) {
	count, err := rq.Queries.CountFlowElementInstances(ctx, processInstanceKey)
	if err != nil {
		return 0, fmt.Errorf("failed to count element instances for process instance %d: %w", processInstanceKey, err)
	}
	return count, nil
}

func (rq *DB) GetFlowElementInstancesByProcessInstanceKey(ctx context.Context, processInstanceKey int64, orderByTimeCreated bool) ([]bpmnruntime.FlowElementInstance, error) {
	flowElementInstances, err := rq.Queries.GetFlowElementInstances(ctx, sql.GetFlowElementInstancesParams{
		ProcessInstanceKey: processInstanceKey,
		Offset:             0,
		Limit:              1000,
	})
	if err != nil {
		return nil, err
	}

	result := make([]bpmnruntime.FlowElementInstance, 0, len(flowElementInstances))
	for _, flowElementInstance := range flowElementInstances {
		var inputVariables map[string]any
		err = json.Unmarshal([]byte(flowElementInstance.InputVariables), &inputVariables)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal input variables for flow element instance %d: %w", flowElementInstance.Key, err)
		}
		var outputVariables map[string]any
		err = json.Unmarshal([]byte(flowElementInstance.OutputVariables), &outputVariables)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal output variables for flow element instance %d: %w", flowElementInstance.Key, err)
		}
		result = append(result, bpmnruntime.FlowElementInstance{
			Key:                flowElementInstance.Key,
			ProcessInstanceKey: flowElementInstance.ProcessInstanceKey,
			ElementId:          flowElementInstance.ElementID,
			ElementType:        flowElementInstance.ElementType,
			CreatedAt:          time.UnixMilli(flowElementInstance.CreatedAt),
			CompletedAt:        nullInt64ToTimePtr(flowElementInstance.CompletedAt),
			ExecutionTokenKey:  flowElementInstance.ExecutionTokenKey,
			InputVariables:     inputVariables,
			OutputVariables:    outputVariables,
		})
	}
	if orderByTimeCreated {
		sort.Slice(result, func(i, j int) bool {
			if result[i].CreatedAt.Compare(result[j].CreatedAt) > 0 {
				return true
			}
			return false
		})
	}
	return result, nil
}

func (rq *DB) GetFlowElementInstanceByKey(ctx context.Context, key int64) (bpmnruntime.FlowElementInstance, error) {
	var res bpmnruntime.FlowElementInstance
	flowElementInstance, err := rq.Queries.GetFlowElementInstanceByKey(ctx, key)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return res, storage.ErrNotFound
		}
		return res, err
	}

	var inputVariables map[string]any
	err = json.Unmarshal([]byte(flowElementInstance.InputVariables), &inputVariables)
	if err != nil {
		return res, fmt.Errorf("failed to unmarshal input variables for flow element instance %d: %w", flowElementInstance.Key, err)
	}
	var outputVariables map[string]any
	err = json.Unmarshal([]byte(flowElementInstance.OutputVariables), &outputVariables)
	if err != nil {
		return res, fmt.Errorf("failed to unmarshal output variables for flow element instance %d: %w", flowElementInstance.Key, err)
	}

	return bpmnruntime.FlowElementInstance{
		Key:                flowElementInstance.Key,
		ProcessInstanceKey: flowElementInstance.ProcessInstanceKey,
		ElementId:          flowElementInstance.ElementID,
		ElementType:        flowElementInstance.ElementType,
		CreatedAt:          time.UnixMilli(flowElementInstance.CreatedAt),
		CompletedAt:        nullInt64ToTimePtr(flowElementInstance.CompletedAt),
		ExecutionTokenKey:  flowElementInstance.ExecutionTokenKey,
		InputVariables:     inputVariables,
		OutputVariables:    outputVariables,
	}, nil
}

var _ storage.FlowElementInstanceWriter = &DB{}

func (rq *DB) SaveFlowElementInstance(ctx context.Context, flowElementInstance bpmnruntime.FlowElementInstance) error {
	return SaveFlowElementInstanceWith(ctx, rq.Queries, flowElementInstance)
}

func (rq *DB) UpdateOutputFlowElementInstance(ctx context.Context, flowElementInstance bpmnruntime.FlowElementInstance) error {
	err := UpdateOutputFlowElementInstanceWith(ctx, rq.Queries, flowElementInstance)
	if err != nil {
		return err
	}
	return nil
}

func (rq *DB) CompleteFlowElementInstance(ctx context.Context, key int64, completedAt time.Time) error {
	return CompleteFlowElementInstanceWith(ctx, rq.Queries, key, completedAt)
}

func CompleteFlowElementInstanceWith(ctx context.Context, db *sql.Queries, key int64, completedAt time.Time) error {
	return db.CompleteFlowElementInstance(ctx, sql.CompleteFlowElementInstanceParams{
		CompletedAt: ssql.NullInt64{Int64: completedAt.UnixMilli(), Valid: true},
		Key:         key,
	})
}

var _ storage.FlowNodeCounterReader = &DB{}

func (rq *DB) GetFlowNodeCount(ctx context.Context, processInstanceKey int64) (int64, error) {
	count, err := rq.Queries.GetFlowNodeCount(ctx, processInstanceKey)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, nil
		}
		return 0, fmt.Errorf("failed to get flow node count of process instance %d: %w", processInstanceKey, err)
	}
	return count, nil
}

var _ storage.FlowNodeCounterWriter = &DB{}

func (rq *DB) IncrementFlowNodeCount(ctx context.Context, processInstanceKey int64) error {
	return IncrementFlowNodeCountWith(ctx, rq.Queries, processInstanceKey)
}

func (rq *DB) ResetProcessInstanceFlowNodeCount(ctx context.Context, processInstanceKey int64) error {
	return ResetProcessInstanceFlowNodeCountWith(ctx, rq.Queries, processInstanceKey)
}

func IncrementFlowNodeCountWith(ctx context.Context, db *sql.Queries, processInstanceKey int64) error {
	return db.IncrementFlowNodeCount(ctx, processInstanceKey)
}

func ResetProcessInstanceFlowNodeCountWith(ctx context.Context, db *sql.Queries, processInstanceKey int64) error {
	return db.ResetProcessInstanceFlowNodeCount(ctx, processInstanceKey)
}

func UpdateOutputFlowElementInstanceWith(ctx context.Context, db *sql.Queries, flowElementInstance bpmnruntime.FlowElementInstance) error {
	inputVariablesString, err := json.Marshal(flowElementInstance.InputVariables)
	if err != nil {
		return fmt.Errorf("failed to marshal input variables for flow element instance %d: %w", flowElementInstance.Key, err)
	}
	outputVariablesString, err := json.Marshal(flowElementInstance.OutputVariables)
	if err != nil {
		return fmt.Errorf("failed to marshal output variables for flow element instance %d: %w", flowElementInstance.Key, err)
	}
	return db.UpdateOutputFlowElementInstance(
		ctx,
		sql.UpdateOutputFlowElementInstanceParams{
			Key:                flowElementInstance.Key,
			ElementID:          flowElementInstance.ElementId,
			ElementType:        flowElementInstance.ElementType,
			ProcessInstanceKey: flowElementInstance.ProcessInstanceKey,
			CreatedAt:          flowElementInstance.CreatedAt.UnixMilli(),
			ExecutionTokenKey:  flowElementInstance.ExecutionTokenKey,
			InputVariables:     string(inputVariablesString),
			OutputVariables:    string(outputVariablesString),
			CompletedAt:        timePtrToNullInt64(flowElementInstance.CompletedAt),
		},
	)
}

func SaveFlowElementInstanceWith(ctx context.Context, db *sql.Queries, element bpmnruntime.FlowElementInstance) error {
	inputVariablesString, err := json.Marshal(element.InputVariables)
	if err != nil {
		return fmt.Errorf("failed to marshal variables for flow element instance %d: %w", element.Key, err)
	}
	outputVariablesString, err := json.Marshal(element.OutputVariables)
	if err != nil {
		return fmt.Errorf("failed to marshal variables for flow element instance %d: %w", element.Key, err)
	}
	return db.SaveFlowElementInstance(
		ctx,
		sql.SaveFlowElementInstanceParams{
			Key:                element.Key,
			ElementID:          element.ElementId,
			ElementType:        element.ElementType,
			ProcessInstanceKey: element.ProcessInstanceKey,
			CreatedAt:          element.CreatedAt.UnixMilli(),
			ExecutionTokenKey:  element.ExecutionTokenKey,
			InputVariables:     string(inputVariablesString),
			OutputVariables:    string(outputVariablesString),
			CompletedAt:        timePtrToNullInt64(element.CompletedAt),
		},
	)
}

func nullInt64ToTimePtr(n ssql.NullInt64) *time.Time {
	if !n.Valid {
		return nil
	}
	t := time.UnixMilli(n.Int64)
	return &t
}

func timePtrToNullInt64(t *time.Time) ssql.NullInt64 {
	if t == nil {
		return ssql.NullInt64{}
	}
	return ssql.NullInt64{
		Int64: t.UnixMilli(),
		Valid: true,
	}
}

var _ storage.IncidentStorageReader = &DB{}

// buildIncident maps a persisted incident row together with its (already loaded) execution token
// into the runtime representation. A zero-value token is expected for tokenless incidents.
// If the incident references a token that could not be loaded, fall back to the incident's
// own snapshot fields so the incident remains distinguishable from a tokenless one.
func buildIncident(incident sql.Incident, token sql.ExecutionToken) bpmnruntime.Incident {
	tokenKey := token.Key
	tokenElementInstanceKey := token.ElementInstanceKey
	tokenElementId := token.ElementID
	tokenProcessInstanceKey := token.ProcessInstanceKey
	if tokenKey == 0 && incident.ExecutionToken != 0 {
		tokenKey = incident.ExecutionToken
		tokenElementInstanceKey = incident.ElementInstanceKey
		tokenElementId = incident.ElementID
		tokenProcessInstanceKey = incident.ProcessInstanceKey
	}

	res := bpmnruntime.Incident{
		Key:                incident.Key,
		ElementInstanceKey: incident.ElementInstanceKey,
		ElementId:          incident.ElementID,
		ProcessInstanceKey: incident.ProcessInstanceKey,
		Type:               bpmnruntime.IncidentType(incident.IncidentType),
		Message:            incident.Message,
		CreatedAt:          time.UnixMilli(incident.CreatedAt),
		ResolvedAt:         nullInt64ToTimePtr(incident.ResolvedAt),
		JobKey:             sql.FromNullInt64(incident.JobKey),
		Token: bpmnruntime.ExecutionToken{
			Key:                tokenKey,
			ElementInstanceKey: tokenElementInstanceKey,
			ElementId:          tokenElementId,
			ProcessInstanceKey: tokenProcessInstanceKey,
			State:              bpmnruntime.TokenState(token.State),
		},
	}
	return res
}

// inflateIncidents hydrates the current execution token state for a batch of incidents using a single
// token query. Incidents with a zero execution_token (e.g. event subprocess start event subscriptions
// created during process instance creation) are left with a zero-value token.
func inflateIncidents(ctx context.Context, db *sql.Queries, incidents []sql.Incident) ([]bpmnruntime.Incident, error) {
	tokenKeys := incidentTokenKeys(incidents)

	tokensByKey := make(map[int64]sql.ExecutionToken, len(tokenKeys))
	if len(tokenKeys) > 0 {
		tokens, err := db.GetTokens(ctx, tokenKeys)
		if err != nil {
			return nil, fmt.Errorf("failed to find tokens for incidents: %w", err)
		}
		for _, token := range tokens {
			tokensByKey[token.Key] = token
		}
	}

	res := make([]bpmnruntime.Incident, len(incidents))
	for i, incident := range incidents {
		res[i] = buildIncident(incident, tokensByKey[incident.ExecutionToken])
	}
	return res, nil
}

func incidentTokenKeys(incidents []sql.Incident) []int64 {
	tokenKeysMap := make(map[int64]struct{}, len(incidents))
	for _, incident := range incidents {
		if incident.ExecutionToken != 0 {
			tokenKeysMap[incident.ExecutionToken] = struct{}{}
		}
	}

	tokenKeys := make([]int64, 0, len(tokenKeysMap))
	for key := range tokenKeysMap {
		tokenKeys = append(tokenKeys, key)
	}
	sort.Slice(tokenKeys, func(i, j int) bool { return tokenKeys[i] < tokenKeys[j] })
	return tokenKeys
}

func (rq *DB) FindIncidentsByExecutionTokenKey(ctx context.Context, executionTokenKey int64) ([]bpmnruntime.Incident, error) {
	incidents, err := rq.Queries.FindIncidentsByExecutionTokenKey(ctx, executionTokenKey)
	if err != nil {
		return nil, fmt.Errorf("failed to find incidents for execution token %d: %w", executionTokenKey, err)
	}
	return inflateIncidents(ctx, rq.Queries, incidents)
}

func (rq *DB) FindIncidentByKey(ctx context.Context, key int64) (bpmnruntime.Incident, error) {
	return FindIncidentByKey(ctx, rq.Queries, key)
}

func FindIncidentByKey(ctx context.Context, db *sql.Queries, key int64) (bpmnruntime.Incident, error) {
	incident, err := db.FindIncidentByKey(ctx, key)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = storage.ErrNotFound
		}
		return bpmnruntime.Incident{}, fmt.Errorf("incident with key %d not found: %w", key, err)
	}

	var token sql.ExecutionToken
	// A zero execution_token means the incident is not bound to an execution token (e.g. event subprocess start event subscriptions created during process instance creation).
	if incident.ExecutionToken != 0 {
		tokens, getErr := db.GetTokens(ctx, []int64{incident.ExecutionToken})
		if getErr != nil {
			return bpmnruntime.Incident{}, fmt.Errorf("failed to find tokens for incident %d: %w", key, getErr)
		}
		if len(tokens) > 0 {
			token = tokens[0]
		}
	}
	return buildIncident(incident, token), nil
}

func (rq *DB) FindIncidentsByProcessInstanceKey(ctx context.Context, processInstanceKey int64) ([]bpmnruntime.Incident, error) {
	return FindIncidentsByProcessInstanceKey(ctx, rq.Queries, processInstanceKey)
}

func FindIncidentsByProcessInstanceKey(ctx context.Context, db *sql.Queries, processInstanceKey int64) ([]bpmnruntime.Incident, error) {
	incidents, err := db.FindIncidentsByProcessInstanceKey(ctx, processInstanceKey)
	if err != nil {
		return nil, fmt.Errorf("failed to find incidents for process instance %d: %w", processInstanceKey, err)
	}
	return inflateIncidents(ctx, db, incidents)
}

var _ storage.ElementScopeStorageReader = &DB{}

func (rq *DB) FindElementScope(ctx context.Context, elementInstanceKey int64) (bpmnruntime.ElementScope, error) {
	row, err := rq.Queries.FindElementScope(ctx, elementInstanceKey)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return bpmnruntime.ElementScope{}, storage.ErrNotFound
		}
		return bpmnruntime.ElementScope{}, fmt.Errorf("failed to find the scope of element instance %d: %w", elementInstanceKey, err)
	}
	scope := bpmnruntime.ElementScope{
		ElementInstanceKey: row.Key,
		ProcessInstanceKey: row.ProcessInstanceKey,
		Phase:              bpmnruntime.ElementPhase(row.Phase),
		ListenerIndex:      int(row.ListenerIndex),
	}
	if err := json.Unmarshal([]byte(row.InputVariables), &scope.InputVariables); err != nil {
		return bpmnruntime.ElementScope{}, fmt.Errorf("failed to unmarshal the input variables of the scope of element instance %d: %w", elementInstanceKey, err)
	}
	if err := json.Unmarshal([]byte(row.LocalVariables), &scope.LocalVariables); err != nil {
		return bpmnruntime.ElementScope{}, fmt.Errorf("failed to unmarshal the local variables of the scope of element instance %d: %w", elementInstanceKey, err)
	}
	return scope, nil
}

var _ storage.ElementScopeStorageWriter = &DB{}

func (rq *DB) SaveElementScope(ctx context.Context, scope bpmnruntime.ElementScope) error {
	return SaveElementScopeWith(ctx, rq.Queries, scope)
}

// SaveElementScopeWith persists the scope of an element instance using the supplied sql.Queries handle.
func SaveElementScopeWith(ctx context.Context, db *sql.Queries, scope bpmnruntime.ElementScope) error {
	inputVariables, err := json.Marshal(variablesOrNone(scope.InputVariables))
	if err != nil {
		return fmt.Errorf("failed to marshal the input variables of the scope of element instance %d: %w", scope.ElementInstanceKey, err)
	}
	localVariables, err := json.Marshal(variablesOrNone(scope.LocalVariables))
	if err != nil {
		return fmt.Errorf("failed to marshal the local variables of the scope of element instance %d: %w", scope.ElementInstanceKey, err)
	}
	err = db.SaveElementScope(ctx, sql.SaveElementScopeParams{
		Key:                scope.ElementInstanceKey,
		ProcessInstanceKey: scope.ProcessInstanceKey,
		Phase:              int64(scope.Phase),
		ListenerIndex:      int64(scope.ListenerIndex),
		InputVariables:     string(inputVariables),
		LocalVariables:     string(localVariables),
	})
	if err != nil {
		return fmt.Errorf("failed to save the scope of element instance %d: %w", scope.ElementInstanceKey, err)
	}
	return nil
}

// variablesOrNone answers the variables, and an empty map for none, so that
// a scope always reads back with maps which can be written to.
func variablesOrNone(variables map[string]any) map[string]any {
	if variables == nil {
		return map[string]any{}
	}
	return variables
}

func (rq *DB) DeleteElementScope(ctx context.Context, elementInstanceKey int64) error {
	return DeleteElementScopeWith(ctx, rq.Queries, elementInstanceKey)
}

// DeleteElementScopeWith removes the scope of an element instance using the supplied sql.Queries handle.
func DeleteElementScopeWith(ctx context.Context, db *sql.Queries, elementInstanceKey int64) error {
	if err := db.DeleteElementScope(ctx, elementInstanceKey); err != nil {
		return fmt.Errorf("failed to delete the scope of element instance %d: %w", elementInstanceKey, err)
	}
	return nil
}

var _ storage.IncidentStorageWriter = &DB{}

func (rq *DB) SaveIncident(ctx context.Context, incident bpmnruntime.Incident) error {
	return SaveIncidentWith(ctx, rq.Queries, incident)
}

func SaveIncidentWith(ctx context.Context, db *sql.Queries, incident bpmnruntime.Incident) error {
	return db.SaveIncident(ctx, sql.SaveIncidentParams{
		Key:                incident.Key,
		ElementInstanceKey: incident.ElementInstanceKey,
		ElementID:          incident.ElementId,
		ProcessInstanceKey: incident.ProcessInstanceKey,
		IncidentType:       string(incident.Type),
		Message:            incident.Message,
		CreatedAt:          incident.CreatedAt.UnixMilli(),
		ResolvedAt:         timePtrToNullInt64(incident.ResolvedAt),
		ExecutionToken:     incident.Token.Key,
		JobKey:             sql.ToNullInt64(incident.JobKey),
	})
}

var _ storage.ErrorSubscriptionStorageReader = &DB{}

func (rq *DB) FindTokenErrorSubscriptions(ctx context.Context, tokenKey int64, state bpmnruntime.ErrorState) ([]bpmnruntime.ErrorSubscription, error) {

	errorSubscriptions, err := rq.Queries.FindTokenErrorSubscriptions(ctx, sql.FindTokenErrorSubscriptionsParams{
		ExecutionToken: tokenKey,
		State:          int64(state),
	})

	if err != nil {
		return nil, fmt.Errorf("failed to find error subscriptions for token %d: %w", tokenKey, fmt.Errorf("%w: %w", err, storage.ErrNotFound))
	}

	return rq.inflateErrorSubscription(ctx, errorSubscriptions)
}

func (rq *DB) FindProcessInstanceErrorSubscriptions(ctx context.Context, processInstanceKey int64, state bpmnruntime.ErrorState) ([]bpmnruntime.ErrorSubscription, error) {
	errorSubscriptions, err := rq.Queries.FindProcessInstanceErrorSubscriptions(ctx, sql.FindProcessInstanceErrorSubscriptionsParams{
		ProcessInstanceKey: processInstanceKey,
		State:              int64(state),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to find error subscriptions for process %d: %w", processInstanceKey, fmt.Errorf("%w: %w", err, storage.ErrNotFound))
	}

	return rq.inflateErrorSubscription(ctx, errorSubscriptions)
}

func (rq *DB) inflateErrorSubscription(ctx context.Context, errorSubscriptions []sql.ErrorSubscription) ([]bpmnruntime.ErrorSubscription, error) {

	result := make([]bpmnruntime.ErrorSubscription, len(errorSubscriptions))
	tokensToLoad := make([]int64, len(errorSubscriptions))

	for i, errorSubscriptionRow := range errorSubscriptions {
		var errorCode *string
		if errorSubscriptionRow.ErrorCode.Valid {
			errorCode = &errorSubscriptionRow.ErrorCode.String
		}

		result[i] = bpmnruntime.ErrorSubscription{
			ElementId:            errorSubscriptionRow.ElementID,
			ElementInstanceKey:   errorSubscriptionRow.ElementInstanceKey,
			Key:                  errorSubscriptionRow.Key,
			ProcessDefinitionKey: errorSubscriptionRow.ProcessDefinitionKey,
			ProcessInstanceKey:   errorSubscriptionRow.ProcessInstanceKey,
			State:                bpmnruntime.ErrorState(errorSubscriptionRow.State),
			CreatedAt:            time.UnixMilli(errorSubscriptionRow.CreatedAt),
			ErrorCode:            errorCode,
			Token:                bpmnruntime.ExecutionToken{Key: errorSubscriptionRow.ExecutionToken},
		}
		tokensToLoad[i] = errorSubscriptionRow.ExecutionToken
	}
	loadedTokens, err := rq.Queries.GetTokens(ctx, tokensToLoad)
	if err != nil {
		return nil, fmt.Errorf("failed to load error subscriptions tokens: %w", err)
	}
	for _, token := range loadedTokens {
		for i := range result {
			if result[i].Token.Key == token.Key {
				result[i].Token = bpmnruntime.ExecutionToken{
					Key:                token.Key,
					ElementInstanceKey: token.ElementInstanceKey,
					ElementId:          token.ElementID,
					ProcessInstanceKey: token.ProcessInstanceKey,
					State:              bpmnruntime.TokenState(token.State),
				}
			}
		}
	}
	return result, nil
}

var _ storage.ErrorSubscriptionStorageWriter = &DB{}

func (rq *DB) SaveErrorSubscription(ctx context.Context, errorSubscription bpmnruntime.ErrorSubscription) error {
	return SaveErrorSubscriptionWith(ctx, rq.Queries, errorSubscription)
}

func SaveErrorSubscriptionWith(ctx context.Context, db *sql.Queries, errorSubscription bpmnruntime.ErrorSubscription) error {
	errorCode := ssql.NullString{}
	if errorSubscription.ErrorCode != nil {
		errorCode = ssql.NullString{String: *errorSubscription.ErrorCode, Valid: true}
	}

	err := db.SaveErrorSubscription(ctx, sql.SaveErrorSubscriptionParams{
		Key:                  errorSubscription.GetKey(),
		ElementID:            errorSubscription.ElementId,
		ElementInstanceKey:   errorSubscription.ElementInstanceKey,
		ProcessDefinitionKey: errorSubscription.ProcessDefinitionKey,
		ProcessInstanceKey:   errorSubscription.ProcessInstanceKey,
		ErrorCode:            errorCode,
		State:                int64(errorSubscription.GetState()),
		CreatedAt:            errorSubscription.CreatedAt.UnixMilli(),
		ExecutionToken:       errorSubscription.Token.Key,
	})
	if err != nil {
		return fmt.Errorf("failed to save error subscription %d: %w", errorSubscription.GetKey(), err)
	}
	return nil
}

type flowNodeCountOperation struct {
	processInstanceKey int64
	reset              bool
}

type DBBatch struct {
	db                      *DB
	stmtToRun               []*proto.Statement
	queries                 *sql.Queries
	postFlushActions        []func()
	preFlushActions         []func() error
	logger                  hclog.Logger
	flowNodeCountOperations []flowNodeCountOperation
	// changedProcessDefinitions are the keys of the process definitions the
	// batch changes. Their cached copies are dropped once the batch was sent,
	// also where the storage reports an error: the write may be made all the
	// same, after a read which cached the copy it changes.
	changedProcessDefinitions []int64
}

func (b *DBBatch) getQueries() *sql.Queries {
	return b.queries
}

func (b *DBBatch) getReadDB() *DB {
	return b.db
}

func (b *DBBatch) getLogger() hclog.Logger {
	return b.logger
}

func (b *DBBatch) ExecContext(_ context.Context, sql string, args ...interface{}) (ssql.Result, error) {
	stmt, err := b.db.generateStatement(sql, args...)
	if err != nil {
		return nil, err
	}
	b.stmtToRun = append(b.stmtToRun, stmt)
	return rqliteResult{}, nil
}

func (b *DBBatch) PrepareContext(_ context.Context, _ string) (*ssql.Stmt, error) {
	return nil, fmt.Errorf("PrepareContext is not supported by RqLiteDBBatch")
}

func (b *DBBatch) QueryContext(_ context.Context, _ string, _ ...interface{}) (*sql.Rows, error) {
	return nil, fmt.Errorf("QueryContext is not supported by RqLiteDBBatch")
}

func (b *DBBatch) QueryRowContext(ctx context.Context, _ string, _ ...interface{}) *sql.Row {
	// Return a row carrying the error (surfaced on Scan), matching DB.QueryRowContext.
	return sql.ConstructRow(ctx, []string{}, []string{}, nil, fmt.Errorf("QueryRowContext is not supported by RqLiteDBBatch"))
}

var _ storage.Batch = &DBBatch{}

func (b *DBBatch) AddPostFlushAction(_ context.Context, f func()) {
	b.postFlushActions = append(b.postFlushActions, f)
}
func (b *DBBatch) AddPreFlushAction(_ context.Context, f func() error) {
	b.preFlushActions = append(b.preFlushActions, f)
}

func (b *DBBatch) Flush(ctx context.Context) error {
	for _, operation := range b.flowNodeCountOperations {
		if operation.reset {
			if err := ResetProcessInstanceFlowNodeCountWith(ctx, b.queries, operation.processInstanceKey); err != nil {
				return fmt.Errorf("failed to queue flow node count reset for process instance %d: %w", operation.processInstanceKey, err)
			}
			continue
		}
		if err := IncrementFlowNodeCountWith(ctx, b.queries, operation.processInstanceKey); err != nil {
			return fmt.Errorf("failed to queue flow node count increment for process instance %d: %w", operation.processInstanceKey, err)
		}
	}
	b.flowNodeCountOperations = b.flowNodeCountOperations[:0]
	for _, action := range b.preFlushActions {
		err := action()
		if err != nil {
			funcName := runtime.FuncForPC(reflect.ValueOf(action).Pointer()).Name()
			return fmt.Errorf("failed pre-flush action %s: %w", funcName, err)
		}
	}
	ctx, execSpan := b.db.tracer.Start(ctx, "rqlite-batch", trace.WithAttributes(
		attribute.String(otelPkg.AttributeExec, fmt.Sprintf("%v", b.stmtToRun)),
	))
	defer func() {
		execSpan.End()
	}()
	resp, err := b.db.ExecuteStatements(ctx, b.stmtToRun)
	for _, key := range b.changedProcessDefinitions {
		b.db.pdCache.Remove(key)
	}
	if err != nil {
		b.logger.Error(fmt.Sprintf("failed to flush statements: %s", err))
		return err
	}
	var stmtErr error
	for i, res := range resp {
		if message := statementErrorMessage(res); message != "" {
			stmtErr = errors.Join(stmtErr, statementError(i, message))
		}
	}
	if stmtErr != nil {
		b.logger.Error(fmt.Sprintf("failed to flush - statements error: %s", stmtErr))
		return stmtErr
	}
	for _, action := range b.postFlushActions {
		action()
	}
	return nil
}

var _ storage.ProcessDefinitionStorageWriter = &DBBatch{}

func (b *DBBatch) SaveProcessDefinition(ctx context.Context, definition bpmnruntime.ProcessDefinition) error {
	return SaveProcessDefinitionWith(ctx, b.queries, definition)
}

// ForgetProcessDefinitionDeletion queues the removal of the record of the
// deletion of the process definition with the key: a definition the batch
// stores under the key after it is not refused.
func (b *DBBatch) ForgetProcessDefinitionDeletion(ctx context.Context, processDefinitionKey int64) error {
	return ForgetProcessDefinitionDeletionWith(ctx, b.queries, processDefinitionKey)
}

// UpdateProcessDefinitionArchivedAt queues the update of the archival mark of
// the process definition. The cached copy of the definition is dropped before
// the batch is written and again once it is, so that a read in between does not
// keep the copy from before.
func (b *DBBatch) UpdateProcessDefinitionArchivedAt(ctx context.Context, processDefinitionKey int64, archivedAt *time.Time) error {
	b.preFlushActions = append(b.preFlushActions, func() error {
		b.db.pdCache.Remove(processDefinitionKey)
		return nil
	})
	b.changedProcessDefinitions = append(b.changedProcessDefinitions, processDefinitionKey)
	return UpdateProcessDefinitionArchivedAtWith(ctx, b.queries, processDefinitionKey, archivedAt)
}

var _ storage.DmnResourceDefinitionStorageWriter = &DBBatch{}

func (b *DBBatch) SaveDmnResourceDefinition(ctx context.Context, definition dmnruntime.DmnResourceDefinition) error {
	return SaveDmnResourceDefinitionWith(ctx, b.queries, definition)
}

var _ storage.DecisionDefinitionStorageWriter = &DBBatch{}

func (b *DBBatch) SaveDecisionDefinition(ctx context.Context, decision dmnruntime.DecisionDefinition) error {
	return SaveDecisionDefinitionWith(ctx, b.queries, decision)
}

var _ storage.ProcessInstanceStorageWriter = &DBBatch{}

func (b *DBBatch) SaveProcessInstance(ctx context.Context, processInstance bpmnruntime.ProcessInstance) error {
	flowNodeCountIncrement, remaining := b.peekFlowNodeCountIncrement(processInstance.ProcessInstance().Key)
	if err := saveProcessInstanceWithFlowNodeIncrement(ctx, b, processInstance, flowNodeCountIncrement); err != nil {
		// Leave the operation queue untouched so the folded increments are not lost:
		// Flush will still materialize them as standalone counter statements.
		return err
	}
	b.flowNodeCountOperations = remaining
	return nil
}

// peekFlowNodeCountIncrement folds increments queued before the first reset for this instance
// into an increment for its upsert and returns the operations that must remain queued. A reset
// and every operation after it remain queued so reset/increment order is preserved when Flush
// materializes the remaining counter statements. Increments queued after the upsert is folded
// are deliberately left for Flush: counter statements only touch the counter column, so their
// position relative to the upsert statement is irrelevant. The queue itself is not mutated;
// callers commit the returned remaining slice only after the upsert has been queued successfully.
func (b *DBBatch) peekFlowNodeCountIncrement(processInstanceKey int64) (int64, []flowNodeCountOperation) {
	var increment int64
	seenReset := false
	remaining := make([]flowNodeCountOperation, 0, len(b.flowNodeCountOperations))
	for _, operation := range b.flowNodeCountOperations {
		if operation.processInstanceKey != processInstanceKey {
			remaining = append(remaining, operation)
			continue
		}
		if operation.reset {
			seenReset = true
		}
		if seenReset {
			remaining = append(remaining, operation)
			continue
		}
		increment++
	}
	return increment, remaining
}

var _ storage.TimerStorageWriter = &DBBatch{}

func (b *DBBatch) SaveTimer(ctx context.Context, timer bpmnruntime.Timer) error {
	return SaveTimerWith(ctx, b.queries, timer)
}

func (b *DBBatch) DeleteProcessDefinitionsTimers(ctx context.Context, processDefinitionKeys []int64) error {
	return b.queries.DeleteProcessDefinitionsTimers(ctx, processDefinitionKeys)
}

var _ storage.JobStorageWriter = &DBBatch{}

func (b *DBBatch) SaveJob(ctx context.Context, job bpmnruntime.Job) error {
	return SaveJobWith(ctx, b.queries, job)
}

func (b *DBBatch) SaveJobFailure(ctx context.Context, failure bpmnruntime.JobFailure) error {
	return SaveJobFailureWith(ctx, b.queries, failure)
}

var _ storage.MessageStorageWriter = &DBBatch{}

func (b *DBBatch) SaveMessageSubscription(ctx context.Context, subscription bpmnruntime.MessageSubscription) error {
	var correlationKey *string
	switch subscription := subscription.(type) {
	case *bpmnruntime.TokenMessageSubscription:
		correlationKey = &subscription.CorrelationKey
	case *bpmnruntime.InstanceMessageSubscription:
		correlationKey = &subscription.CorrelationKey
	case *bpmnruntime.DefinitionMessageSubscription:
		correlationKey = new("")
	}
	if correlationKey != nil {
		b.AddPreFlushAction(ctx, func() error {
			err := b.db.SaveMessageSubscriptionPointer(ctx, sql.MessageSubscriptionPointer{
				State:                  int64(subscription.MessageSubscription().State),
				CreatedAt:              subscription.MessageSubscription().CreatedAt.UnixMilli(),
				Name:                   subscription.MessageSubscription().Name,
				CorrelationKey:         *correlationKey,
				MessageSubscriptionKey: subscription.MessageSubscription().Key,
			})
			if err != nil {
				return fmt.Errorf("failed to update message %d pointer: %w", subscription.MessageSubscription().Key, err)
			}
			return nil
		})
	}
	return SaveMessageSubscriptionWith(ctx, b.queries, subscription)
}

func (b *DBBatch) DeleteProcessDefinitionsMessageSubscriptions(ctx context.Context, processDefinitionKeys []int64) error {
	if err := b.queries.DeleteProcessDefinitionsMessageSubscriptionPointers(ctx, processDefinitionKeys); err != nil {
		return fmt.Errorf("failed to delete message subscription pointers for process definitions %v: %w", processDefinitionKeys, err)
	}
	if err := b.queries.DeleteProcessDefinitionsMessageSubscriptions(ctx, processDefinitionKeys); err != nil {
		return fmt.Errorf("failed to delete message subscriptions for process definitions %v: %w", processDefinitionKeys, err)
	}
	return nil
}

var _ storage.TokenStorageWriter = &DBBatch{}

func (b *DBBatch) SaveToken(ctx context.Context, token bpmnruntime.ExecutionToken) error {
	return SaveToken(ctx, b.queries, token)
}

func (b *DBBatch) SaveFlowElementInstance(ctx context.Context, historyItem bpmnruntime.FlowElementInstance) error {
	return SaveFlowElementInstanceWith(ctx, b.queries, historyItem)
}

func (b *DBBatch) UpdateOutputFlowElementInstance(ctx context.Context, historyItem bpmnruntime.FlowElementInstance) error {
	return UpdateOutputFlowElementInstanceWith(ctx, b.queries, historyItem)
}

func (b *DBBatch) CompleteFlowElementInstance(ctx context.Context, key int64, completedAt time.Time) error {
	return CompleteFlowElementInstanceWith(ctx, b.queries, key, completedAt)
}

var _ storage.FlowNodeCounterWriter = &DBBatch{}

func (b *DBBatch) IncrementFlowNodeCount(_ context.Context, processInstanceKey int64) error {
	b.flowNodeCountOperations = append(b.flowNodeCountOperations, flowNodeCountOperation{processInstanceKey: processInstanceKey})
	return nil
}

func (b *DBBatch) ResetProcessInstanceFlowNodeCount(_ context.Context, processInstanceKey int64) error {
	b.flowNodeCountOperations = append(b.flowNodeCountOperations, flowNodeCountOperation{
		processInstanceKey: processInstanceKey,
		reset:              true,
	})
	return nil
}

var _ storage.ElementScopeStorageWriter = &DBBatch{}

func (b *DBBatch) SaveElementScope(ctx context.Context, scope bpmnruntime.ElementScope) error {
	return SaveElementScopeWith(ctx, b.queries, scope)
}

func (b *DBBatch) DeleteElementScope(ctx context.Context, elementInstanceKey int64) error {
	return DeleteElementScopeWith(ctx, b.queries, elementInstanceKey)
}

var _ storage.IncidentStorageWriter = &DBBatch{}

func (b *DBBatch) SaveIncident(ctx context.Context, incident bpmnruntime.Incident) error {
	return SaveIncidentWith(ctx, b.queries, incident)
}

var _ storage.ErrorSubscriptionStorageWriter = &DBBatch{}

func (b *DBBatch) SaveErrorSubscription(ctx context.Context, errorSubscription bpmnruntime.ErrorSubscription) error {
	return SaveErrorSubscriptionWith(ctx, b.queries, errorSubscription)
}
