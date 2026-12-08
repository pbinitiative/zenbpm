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

	down, err := readMigrationFile(DefaultMigrationsDir, "0023_process_definition_deletion.down.sql")
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, string(down))
	require.NoError(t, err)

	var tables int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table' AND name = 'process_definition_deletion'").Scan(&tables))
	require.Zero(t, tables)
}
