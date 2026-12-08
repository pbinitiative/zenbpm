package server

import (
	"errors"
	"fmt"
	"testing"

	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/pkg/bpmn"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/rqlite/rqlite/v10/store"
	"github.com/stretchr/testify/assert"
)

// A change of a definition which did not find something is taken for a
// partition with nothing to change only where the definition is confirmed
// gone; where it is stored, or the lookup cannot tell, the change failed.
func TestAChangeWhichDidNotFindSomethingIsNotFoundOnlyWhereTheDefinitionIsGone(t *testing.T) {
	notFound := fmt.Errorf("failed to find process instance 7: %w", storage.ErrNotFound)
	for name, testCase := range map[string]struct {
		findErr error
		code    zenerr.ZenErrorCode
	}{
		"the definition is gone":        {findErr: fmt.Errorf("failed to find process definition 5: %w", storage.ErrNotFound), code: zenerr.NotFoundCode},
		"the definition is stored":      {findErr: nil, code: zenerr.TechnicalErrorCode},
		"the lookup fails":              {findErr: errors.New("disk I/O error"), code: zenerr.TechnicalErrorCode},
		"the partition is not led here": {findErr: store.ErrNotLeader, code: zenerr.UnavailableCode},
	} {
		t.Run(name, func(t *testing.T) {
			zerr := changedDefinitionError(notFound, func() error { return testCase.findErr })
			assert.Equal(t, testCase.code, zerr.Code)
		})
	}

	looked := false
	zerr := changedDefinitionError(bpmn.ErrProcessDefinitionInUse, func() error { looked = true; return nil })
	assert.Equal(t, zenerr.ConflictCode, zerr.Code)
	assert.False(t, looked, "another failure needs no lookup")
}
