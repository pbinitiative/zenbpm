package partition

import (
	"context"
	ssql "database/sql"
	"fmt"

	zenproto "github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	bpmnruntime "github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	rqproto "github.com/rqlite/rqlite/v10/command/proto"
)

// ListDefinitionRefs lists all process and DMN definition keys on this partition.
func (rq *DB) ListDefinitionRefs(ctx context.Context) ([]*zenproto.DefinitionRef, error) {
	var out []*zenproto.DefinitionRef
	collect := func(query string, typ zenproto.DefinitionType) (err error) {
		rows, err := rq.QueryContext(ctx, query)
		if err != nil {
			return err
		}
		defer zenerr.CloseJoin(rows, &err, "definition rows")
		for rows.Next() {
			var key int64
			var archivedAt ssql.NullInt64
			if err := rows.Scan(&key, &archivedAt); err != nil {
				return err
			}
			ref := &zenproto.DefinitionRef{Key: new(key), Type: typ.Enum()}
			if archivedAt.Valid {
				ref.ArchivedAt = new(archivedAt.Int64)
			}
			out = append(out, ref)
		}
		return rows.Err()
	}
	if err := collect("SELECT key, archived_at FROM process_definition", zenproto.DefinitionType_DEFINITION_TYPE_PROCESS); err != nil {
		return nil, fmt.Errorf("failed to list process definitions: %w", err)
	}
	if err := collect("SELECT key, NULL FROM dmn_resource_definition", zenproto.DefinitionType_DEFINITION_TYPE_DMN_RESOURCE); err != nil {
		return nil, fmt.Errorf("failed to list dmn resource definitions: %w", err)
	}
	return out, nil
}

// DefinitionResource is a definition as stored on this partition, complete
// with the version metadata an import into another partition preserves.
type DefinitionResource struct {
	Data         []byte
	ResourceName string
	Version      int32
	// Decisions holds, for a DMN resource, the versions of its decision
	// definitions; empty for process definitions.
	Decisions []*zenproto.DecisionDefinitionRef
}

// GetDefinitionResource returns the raw resource (and its versions) for
// importing a definition into a partition that misses it.
func (rq *DB) GetDefinitionResource(ctx context.Context, key int64, defType zenproto.DefinitionType) (DefinitionResource, error) {
	switch defType {
	case zenproto.DefinitionType_DEFINITION_TYPE_PROCESS:
		row := rq.QueryRowContext(ctx, "SELECT bpmn_data, bpmn_process_id, version FROM process_definition WHERE key = ?", key)
		var data, processID string
		var version int64
		if err := row.Scan(&data, &processID, &version); err != nil {
			return DefinitionResource{}, fmt.Errorf("failed to load process definition %d: %w", key, err)
		}
		return DefinitionResource{Data: []byte(data), ResourceName: processID + ".bpmn", Version: int32(version)}, nil // #nosec G115 -- definition versions are small counters
	case zenproto.DefinitionType_DEFINITION_TYPE_DMN_RESOURCE:
		row := rq.QueryRowContext(ctx, "SELECT dmn_data, version FROM dmn_resource_definition WHERE key = ?", key)
		var data string
		var version int64
		if err := row.Scan(&data, &version); err != nil {
			return DefinitionResource{}, fmt.Errorf("failed to load dmn resource definition %d: %w", key, err)
		}
		decisions, err := rq.decisionDefinitionVersions(ctx, key)
		if err != nil {
			return DefinitionResource{}, err
		}
		return DefinitionResource{Data: []byte(data), Version: int32(version), Decisions: decisions}, nil // #nosec G115 -- definition versions are small counters
	}
	return DefinitionResource{}, fmt.Errorf("unknown definition type %v", defType)
}

func (rq *DB) decisionDefinitionVersions(ctx context.Context, resourceKey int64) (decisions []*zenproto.DecisionDefinitionRef, err error) {
	rows, err := rq.QueryContext(ctx, "SELECT decision_id, version FROM decision_definition WHERE dmn_resource_definition_key = ? ORDER BY decision_id", resourceKey)
	if err != nil {
		return nil, fmt.Errorf("failed to load decision definitions of dmn resource definition %d: %w", resourceKey, err)
	}
	defer zenerr.CloseJoin(rows, &err, "decision definition rows")
	for rows.Next() {
		var id string
		var version int64
		if err := rows.Scan(&id, &version); err != nil {
			return nil, fmt.Errorf("failed to load decision definitions of dmn resource definition %d: %w", resourceKey, err)
		}
		decisions = append(decisions, &zenproto.DecisionDefinitionRef{DecisionId: new(id), Version: new(int32(version))}) // #nosec G115 -- definition versions are small counters
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to load decision definitions of dmn resource definition %d: %w", resourceKey, err)
	}
	return decisions, nil
}

// SchemaVersion returns the filename of the newest migration applied to this
// partition's local store. Used to stamp backups and validate restores.
func (rq *DB) SchemaVersion(ctx context.Context) (string, error) {
	migs, err := rq.Queries.GetMigrations(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to read applied migrations: %w", err)
	}
	var latest string
	for _, m := range migs {
		if m.Name > latest {
			latest = m.Name
		}
	}
	return latest, nil
}

// DataStats returns definition and instance row counts used by the restore
// empty-cluster check. Definitions include both BPMN and DMN resources.
func (rq *DB) DataStats(ctx context.Context) (definitions int64, instances int64, err error) {
	row := rq.QueryRowContext(ctx,
		`SELECT (SELECT COUNT(*) FROM process_definition) +
		        (SELECT COUNT(*) FROM dmn_resource_definition),
		        (SELECT COUNT(*) FROM process_instance)`)
	err = row.Scan(&definitions, &instances)
	return definitions, instances, err
}

// ListActiveMessageSubscriptions returns every ACTIVE subscription row on this
// partition — the authoritative source for rebuilding pointer tables. There is
// deliberately no sqlc query for this (internal/sql is out of scope), so it
// uses the raw read path.
func (rq *DB) ListActiveMessageSubscriptions(ctx context.Context) (out []*zenproto.MessageSubscriptionRow, err error) {
	rows, err := rq.QueryContext(ctx,
		"SELECT key, name, correlation_key, created_at, state FROM message_subscription WHERE state = ?",
		int64(bpmnruntime.ActivityStateActive))
	if err != nil {
		return nil, fmt.Errorf("failed to list active message subscriptions: %w", err)
	}
	defer zenerr.CloseJoin(rows, &err, "message subscription rows")
	for rows.Next() {
		r := &zenproto.MessageSubscriptionRow{}
		var key, createdAt, state int64
		var name, ck string
		if err := rows.Scan(&key, &name, &ck, &createdAt, &state); err != nil {
			return nil, err
		}
		r.Key, r.Name, r.CorrelationKey, r.CreatedAt, r.State = new(key), new(name), new(ck), new(createdAt), new(state)
		out = append(out, r)
	}
	return out, rows.Err()
}

// RebuildMessageSubscriptionPointers wipes this partition's pointer table and
// re-inserts the given rows in one raft-replicated batch.
func (rq *DB) RebuildMessageSubscriptionPointers(ctx context.Context, rows []*zenproto.MessageSubscriptionRow) error {
	statements := make([]*rqproto.Statement, 0, len(rows)+1)
	statements = append(statements, &rqproto.Statement{Sql: "DELETE FROM message_subscription_pointer"})
	for _, r := range rows {
		st, err := rq.generateStatement(
			"INSERT INTO message_subscription_pointer(state, created_at, name, correlation_key, message_subscription_key) VALUES (?, ?, ?, ?, ?)",
			r.GetState(), r.GetCreatedAt(), r.GetName(), r.GetCorrelationKey(), r.GetKey())
		if err != nil {
			return fmt.Errorf("failed to build pointer insert: %w", err)
		}
		statements = append(statements, st)
	}
	results, err := rq.ExecuteStatements(ctx, statements)
	if err != nil {
		return fmt.Errorf("failed to rebuild message subscription pointers: %w", err)
	}
	for _, res := range results {
		if message := statementErrorMessage(res); message != "" {
			return fmt.Errorf("pointer rebuild statement failed: %s", message)
		}
	}
	return nil
}
