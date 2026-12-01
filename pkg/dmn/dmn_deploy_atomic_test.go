package dmn

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/pbinitiative/zenbpm/pkg/dmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errWriteLost = errors.New("lost the lead while writing")

// decisionWriteFailingStorage fails the writes of decision definitions as
// long as failing is set, the write of a batch as a whole.
type decisionWriteFailingStorage struct {
	*inmemory.Storage
	failing bool
}

func (s *decisionWriteFailingStorage) SaveDecisionDefinition(ctx context.Context, definition runtime.DecisionDefinition) error {
	if s.failing {
		return errWriteLost
	}
	return s.Storage.SaveDecisionDefinition(ctx, definition)
}

func (s *decisionWriteFailingStorage) NewBatch() storage.Batch {
	return &flushFailingBatch{Batch: s.Storage.NewBatch(), storage: s}
}

type flushFailingBatch struct {
	storage.Batch
	storage *decisionWriteFailingStorage
}

func (b *flushFailingBatch) Flush(ctx context.Context) error {
	if b.storage.failing {
		return errWriteLost
	}
	return b.Batch.Flush(ctx)
}

// A deployment which is sent again is answered without writing anything when
// its resource is stored already, so a resource must never be stored without
// its decisions: a deployment whose write of the decisions failed, as on a
// leader which lost its lead, would be reported deployed by the one sent
// after it, with decisions nobody can evaluate.
func TestSaveDmnResourceDefinitionStoresTheResourceAndItsDecisionsAsOne(t *testing.T) {
	store := &decisionWriteFailingStorage{Storage: inmemory.NewStorage(), failing: true}
	dmnEngine.persistence = store
	t.Cleanup(func() { dmnEngine.persistence = inmemory.NewStorage() })
	ctx := t.Context()
	definition, xmldata, err := dmnEngine.ParseDmnFromFile(filepath.Join(".", "test-data", "bulk-evaluation-test", "can-autoliquidate-rule.dmn"))
	require.NoError(t, err)
	key := dmnEngine.generateKey()

	_, _, err = dmnEngine.SaveDmnResourceDefinition(ctx, definition, xmldata, key)
	require.ErrorIs(t, err, errWriteLost)
	resources, err := store.FindDmnResourceDefinitionsById(ctx, definition.Id)
	require.NoError(t, err)
	assert.Empty(t, resources, "the resource must not be stored without its decisions")

	// the same deployment, sent again as a retry does
	store.failing = false
	resource, decisions, err := dmnEngine.SaveDmnResourceDefinition(ctx, definition, xmldata, key)
	require.NoError(t, err)
	assert.Equal(t, key, resource.Key)
	require.Len(t, decisions, 1)
	stored, err := store.GetDecisionDefinitionsById(ctx, decisions[0].Id)
	require.NoError(t, err)
	require.Len(t, stored, 1)
	assert.Equal(t, key, stored[0].DmnResourceDefinitionKey)
}
