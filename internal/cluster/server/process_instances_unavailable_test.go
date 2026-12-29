package server

import (
	"context"
	stdsql "database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/internal/sql"
	"github.com/rqlite/rqlite/v10/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGetProcessInstancesKeepsAStoreWhichClosedBetweenItsReadsUnavailable
// covers the second read of the listing: a store which closes after the page
// was read is answered in the response, where the asking node can tell it
// from an unexpected failure, and not as an error of the call.
func TestGetProcessInstancesKeepsAStoreWhichClosedBetweenItsReadsUnavailable(t *testing.T) {
	server := &Server{controller: &queriesController{db: closingAfterThePageDBTX{}}}

	resp, err := server.GetProcessInstances(t.Context(), &proto.GetProcessInstancesRequest{
		Partitions: []uint32{1},
		Page:       new(int32(1)),
		Size:       new(int32(10)),
	})

	require.NoError(t, err)
	require.NotNil(t, resp.GetError())
	assert.Equal(t, uint32(zenerr.UnavailableCode), resp.GetError().GetCode())
}

// queriesController hands out queries on the given database.
type queriesController struct {
	fakeController
	db sql.DBTX
}

func (c *queriesController) PartitionQueries(context.Context, uint32) *sql.Queries {
	return sql.New(c.db)
}

// closingAfterThePageDBTX answers the page of process instances with no rows
// and every read of execution tokens as a store which is not open.
type closingAfterThePageDBTX struct{}

func (closingAfterThePageDBTX) QueryContext(ctx context.Context, query string, _ ...interface{}) (*sql.Rows, error) {
	if strings.Contains(query, "GetTokens") {
		return nil, store.ErrNotOpen
	}
	return sql.ConstructRows(ctx, nil, nil, nil), nil
}
func (closingAfterThePageDBTX) QueryRowContext(ctx context.Context, _ string, _ ...interface{}) *sql.Row {
	return sql.ConstructRow(ctx, nil, nil, nil, errors.New("not expected"))
}
func (closingAfterThePageDBTX) ExecContext(context.Context, string, ...interface{}) (stdsql.Result, error) {
	return nil, errors.New("not expected")
}
func (closingAfterThePageDBTX) PrepareContext(context.Context, string) (*stdsql.Stmt, error) {
	return nil, errors.New("not expected")
}
