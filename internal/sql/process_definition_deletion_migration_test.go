package sql

import (
	stdsql "database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/require"
)

func TestProcessDefinitionDeletionMigrationUpAndDown(t *testing.T) {
	db, err := stdsql.Open("sqlite3", ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx := t.Context()
	_, err = db.ExecContext(ctx, `
		CREATE TABLE process_definition (
			key INTEGER PRIMARY KEY,
			version INTEGER NOT NULL,
			bpmn_process_id TEXT NOT NULL
		);
	`)
	require.NoError(t, err)

	up, err := readMigrationFile(DefaultMigrationsDir, "0023_process_definition_deletion.up.sql")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, string(up))
	require.NoError(t, err)

	_, err = db.ExecContext(ctx, "INSERT INTO process_definition_deletion (key, deleted_at) VALUES (1, 1700000000000)")
	require.NoError(t, err)
	var deletedAt int64
	require.NoError(t, db.QueryRowContext(ctx, "SELECT deleted_at FROM process_definition_deletion WHERE key = 1").Scan(&deletedAt))
	require.Equal(t, int64(1700000000000), deletedAt)
	_, err = db.ExecContext(ctx, "INSERT INTO process_definition_deletion (key) VALUES (2)")
	require.Error(t, err, "a deletion carries its moment")

	_, err = db.ExecContext(ctx, "INSERT INTO process_definition (key, version, bpmn_process_id) VALUES (1, 1, 'order')")
	require.ErrorContains(t, err, "process definition is deleted", "the key of a deleted definition is refused")
	_, err = db.ExecContext(ctx, "INSERT INTO process_definition (key, version, bpmn_process_id) VALUES (3, 1, 'order')")
	require.NoError(t, err, "a key which is not deleted is stored")
	_, err = db.ExecContext(ctx, `
		DELETE FROM process_definition_deletion WHERE key = 1;
		INSERT INTO process_definition (key, version, bpmn_process_id) VALUES (1, 2, 'order');
	`)
	require.NoError(t, err, "a key whose deletion is forgotten is stored")

	down, err := readMigrationFile(DefaultMigrationsDir, "0023_process_definition_deletion.down.sql")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, string(down))
	require.NoError(t, err)

	var objects int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_schema WHERE name IN ('process_definition_deletion', 'process_definition_not_deleted')").Scan(&objects))
	require.Zero(t, objects)
	_, err = db.ExecContext(ctx, "INSERT INTO process_definition (key, version, bpmn_process_id) VALUES (4, 1, 'order')")
	require.NoError(t, err, "a definition is stored without the deletions")
}
