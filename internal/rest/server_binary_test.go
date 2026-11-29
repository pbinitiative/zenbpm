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
// it answers 503, which a client retries, and so is one the cluster could not
// route, as when a partition has no leader: it answers 502, like every other
// request which could not be routed. A refused resource answers 400 and
// anything else 500.
func TestCreateProcessDefinitionAnswersAnUnavailableNodeWith503(t *testing.T) {
	unavailable := createProcessDefinitionErrorResponse(t.Context(), fmt.Errorf("deploy: %w", zenerr.Unavailable(errors.New("deploy it again later"))))
	require.IsType(t, public.CreateProcessDefinition503JSONResponse{}, unavailable)
	answer := httptest.NewRecorder()
	require.NoError(t, unavailable.VisitCreateProcessDefinitionResponse(answer))
	assert.Equal(t, http.StatusServiceUnavailable, answer.Code)
	assert.JSONEq(t, `{"code":"UNAVAILABLE","message":"deploy it again later"}`, answer.Body.String())

	require.IsType(t, public.CreateProcessDefinition400JSONResponse{},
		createProcessDefinitionErrorResponse(t.Context(), zenerr.BadRequest(errors.New("no process"))))
	unroutable := createProcessDefinitionErrorResponse(t.Context(), zenerr.ClusterError(errors.New("no leader available to deploy to within 15s")))
	require.IsType(t, public.CreateProcessDefinition502JSONResponse{}, unroutable)
	answer = httptest.NewRecorder()
	require.NoError(t, unroutable.VisitCreateProcessDefinitionResponse(answer))
	assert.Equal(t, http.StatusBadGateway, answer.Code)
	assert.JSONEq(t, `{"code":"CLUSTER_ERROR","message":"no leader available to deploy to within 15s"}`, answer.Body.String())

	require.IsType(t, public.CreateProcessDefinition500JSONResponse{},
		createProcessDefinitionErrorResponse(t.Context(), errors.New("anything else")))
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errors.New("read failed")
}
