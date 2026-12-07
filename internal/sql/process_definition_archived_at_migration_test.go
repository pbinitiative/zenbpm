package sql

import (
	stdsql "database/sql"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/require"
)

func TestProcessDefinitionArchivedAtMigrationUpAndDownPreservesExistingData(t *testing.T) {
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
		INSERT INTO process_definition (key, version, bpmn_process_id) VALUES (1, 1, 'order'), (2, 2, 'order');
	`)
	require.NoError(t, err)

	up, err := readMigrationFile(DefaultMigrationsDir, "0022_process_definition_archived_at.up.sql")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, string(up))
	require.NoError(t, err)

	// a definition deployed before the migration is not archived
	for _, key := range []int64{1, 2} {
		var archivedAt stdsql.NullInt64
		require.NoError(t, db.QueryRowContext(ctx, "SELECT archived_at FROM process_definition WHERE key = ?", key).Scan(&archivedAt))
		require.False(t, archivedAt.Valid)
	}
	_, err = db.ExecContext(ctx, "UPDATE process_definition SET archived_at = 1700000000000 WHERE key = 2")
	require.NoError(t, err)
	var archivedAt int64
	require.NoError(t, db.QueryRowContext(ctx, "SELECT archived_at FROM process_definition WHERE key = 2").Scan(&archivedAt))
	require.Equal(t, int64(1700000000000), archivedAt)

	down, err := readMigrationFile(DefaultMigrationsDir, "0022_process_definition_archived_at.down.sql")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, string(down))
	require.NoError(t, err)

	rows, err := db.QueryContext(ctx, "SELECT name FROM pragma_table_info('process_definition')")
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	var columns []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		columns = append(columns, name)
	}
	require.NoError(t, rows.Err())
	require.Equal(t, []string{"key", "version", "bpmn_process_id"}, columns)
	var definitions int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM process_definition").Scan(&definitions))
	require.Equal(t, 2, definitions)
}
