package rest

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreateProcessDefinitionRejectsUnreadableBody(t *testing.T) {
	request := public.CreateProcessDefinitionRequestObject{Body: failingReader{}}

	response, err := (&Server{}).CreateProcessDefinition(t.Context(), request)

	require.NoError(t, err)
	require.IsType(t, public.CreateProcessDefinition400JSONResponse{}, response)
}

// A deployment the node cannot take at the moment is no fault of the request:
// it answers 503, which a client retries, where a refused resource answers 400
// and anything else 500.
func TestCreateProcessDefinitionAnswersAnUnavailableNodeWith503(t *testing.T) {
	unavailable := createProcessDefinitionErrorResponse(t.Context(), fmt.Errorf("deploy: %w", zenerr.Unavailable(errors.New("deploy it again later"))))
	require.IsType(t, public.CreateProcessDefinition503JSONResponse{}, unavailable)
	answer := httptest.NewRecorder()
	require.NoError(t, unavailable.VisitCreateProcessDefinitionResponse(answer))
	assert.Equal(t, http.StatusServiceUnavailable, answer.Code)
	assert.JSONEq(t, `{"code":"UNAVAILABLE","message":"deploy it again later"}`, answer.Body.String())

	require.IsType(t, public.CreateProcessDefinition400JSONResponse{},
		createProcessDefinitionErrorResponse(t.Context(), zenerr.BadRequest(errors.New("no process"))))
	require.IsType(t, public.CreateProcessDefinition500JSONResponse{},
		createProcessDefinitionErrorResponse(t.Context(), zenerr.ClusterError(errors.New("no leader"))))
	require.IsType(t, public.CreateProcessDefinition500JSONResponse{},
		createProcessDefinitionErrorResponse(t.Context(), errors.New("anything else")))
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errors.New("read failed")
}
