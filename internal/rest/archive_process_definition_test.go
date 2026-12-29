package rest

import (
	"errors"
	"testing"

	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The archival of a process whose versions fail one after another answers
// with the status of the first failure and the message of every one of them.
func TestAnArchivalFailingOnSeveralVersionsReportsEveryFailure(t *testing.T) {
	err := errors.Join(
		zenerr.ClusterError(errors.New("version 1 is not archived")),
		zenerr.TechnicalError(errors.New("version 2 is not archived")),
	)

	response := archiveProcessDefinitionFailure(t.Context(), err)

	require.IsType(t, public.ArchiveProcessDefinition502JSONResponse{}, response)
	failure := public.Error(response.(public.ArchiveProcessDefinition502JSONResponse))
	assert.Equal(t, "CLUSTER_ERROR", failure.Code)
	assert.Equal(t, err.Error(), failure.Message)
	assert.Contains(t, failure.Message, "version 1 is not archived")
	assert.Contains(t, failure.Message, "version 2 is not archived")
}

func TestAnArchivalFailingOnOneVersionReportsItsFailure(t *testing.T) {
	response := archiveProcessDefinitionFailure(t.Context(), zenerr.NotFound(errors.New("process definition 1 not found")))

	assert.Equal(t, public.ArchiveProcessDefinition404JSONResponse{Code: "NOT_FOUND", Message: "process definition 1 not found"}, response)
}

// An unexpected failure tracks every failure of the archival, not only the
// first.
func TestAnUnexpectedArchivalFailureTracksEveryFailure(t *testing.T) {
	ctx, nextEvent := newRESTRecordingContext(t)
	err := errors.Join(
		zenerr.TechnicalError(errors.New("version 1 is not archived")),
		zenerr.TechnicalError(errors.New("version 2 is not archived")),
	)

	response := archiveProcessDefinitionFailure(ctx, err)

	require.IsType(t, public.ArchiveProcessDefinition500JSONResponse{}, response)
	failure := public.Error(response.(public.ArchiveProcessDefinition500JSONResponse))
	assert.Equal(t, "TECHNICAL_ERROR", failure.Code)
	assert.Equal(t, err.Error(), failure.Message)
	event := nextEvent()
	require.NotEmpty(t, event.Exception)
	tracked := ""
	for _, exception := range event.Exception {
		tracked += exception.Value + "\n"
	}
	assert.Contains(t, tracked, "version 2 is not archived")
}
