package rest

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/pbinitiative/zenbpm/pkg/bpmn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreateProcessDefinitionRejectsUnreadableBody(t *testing.T) {
	request := public.CreateProcessDefinitionRequestObject{Body: failingReader{}}

	response, err := (&Server{}).CreateProcessDefinition(t.Context(), request)

	require.NoError(t, err)
	require.IsType(t, public.CreateProcessDefinition400JSONResponse{}, response)
}

// A deployment which cannot be taken at the moment is no fault of the request:
// it answers 503, which a client retries. A partition which cannot serve it is
// an expected condition and not tracked. A deployment the cluster could not
// route answers 502, like every other request which could not be routed. A
// refused resource answers 400 and anything else 500.
func TestCreateProcessDefinitionAnswersAnUnavailablePartitionWith503(t *testing.T) {
	// the recording context fails the test on an event nobody asked for
	ctx, _ := newRESTRecordingContext(t)
	unavailable := createProcessDefinitionErrorResponse(ctx, fmt.Errorf("deploy: %w", zenerr.Unavailable(errors.New("no leader available to deploy to within 15s"))))
	require.IsType(t, public.CreateProcessDefinition503JSONResponse{}, unavailable)
	answer := httptest.NewRecorder()
	require.NoError(t, unavailable.VisitCreateProcessDefinitionResponse(answer))
	assert.Equal(t, http.StatusServiceUnavailable, answer.Code)
	assert.JSONEq(t, `{"code":"UNAVAILABLE","message":"no leader available to deploy to within 15s"}`, answer.Body.String())

	require.IsType(t, public.CreateProcessDefinition400JSONResponse{},
		createProcessDefinitionErrorResponse(ctx, zenerr.BadRequest(errors.New("no process"))))
	unroutable := createProcessDefinitionErrorResponse(ctx, zenerr.ClusterError(errors.New("failed to redirect the deployment")))
	require.IsType(t, public.CreateProcessDefinition502JSONResponse{}, unroutable)
	answer = httptest.NewRecorder()
	require.NoError(t, unroutable.VisitCreateProcessDefinitionResponse(answer))
	assert.Equal(t, http.StatusBadGateway, answer.Code)
	assert.JSONEq(t, `{"code":"CLUSTER_ERROR","message":"failed to redirect the deployment"}`, answer.Body.String())
}

// A node which could not check the timer expressions of a deployment answers
// 503 as well, the same request is accepted later, but it is tracked like an
// internal error: it may take a restart of the node to end. So is anything
// which answers 500.
func TestCreateProcessDefinitionTracksTimerExpressionsNotChecked(t *testing.T) {
	ctx, nextEvent := newRESTRecordingContext(t)
	notChecked := createProcessDefinitionErrorResponse(ctx,
		zenerr.Unavailable(fmt.Errorf("the process definition was not deployed, deploy it again later: %w", bpmn.ErrTimerExpressionsNotChecked)))
	require.IsType(t, public.CreateProcessDefinition503JSONResponse{}, notChecked)
	answer := httptest.NewRecorder()
	require.NoError(t, notChecked.VisitCreateProcessDefinitionResponse(answer))
	assert.Equal(t, http.StatusServiceUnavailable, answer.Code)
	assert.JSONEq(t,
		`{"code":"UNAVAILABLE","message":"the process definition was not deployed, deploy it again later: the timer expressions of a deployment cannot be checked at the moment"}`,
		answer.Body.String())
	nextEvent()

	require.IsType(t, public.CreateProcessDefinition500JSONResponse{},
		createProcessDefinitionErrorResponse(ctx, errors.New("anything else")))
	nextEvent()
}

type failingReader struct{}

func (failingReader) Read([]byte) (int, error) {
	return 0, errors.New("read failed")
}
