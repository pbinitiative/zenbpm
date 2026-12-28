package rest

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"time"

	"github.com/pbinitiative/zenbpm/internal/cluster"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/extensions"
)

// advanceTimersCodeIncomplete is the error code of an advance which failed
// after it began: timers may have been moved. With every other code none were.
const advanceTimersCodeIncomplete = "ADVANCE_INCOMPLETE"

// handleAdvanceTimers makes the waiting timers due earlier, for tests of
// processes. It is refused unless the cluster runs in test mode.
func (s *Server) handleAdvanceTimers(w http.ResponseWriter, r *http.Request) {
	by, processInstanceKey, err := readAdvanceTimersRequest(r.Body)
	if err != nil {
		writeAdvanceTimersError(w, r, err)
		return
	}
	advanced, err := s.node.AdvanceTimers(r.Context(), by, processInstanceKey)
	if err != nil {
		writeAdvanceTimersError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, struct {
		AdvancedTimers int64 `json:"advancedTimers"`
	}{AdvancedTimers: advanced})
}

// readAdvanceTimersRequest is strict about the body: a key which is misspelt or
// null would move the timers of all instances, which cannot be taken back.
func readAdvanceTimersRequest(content io.Reader) (time.Duration, *int64, error) {
	var body struct {
		Duration           string          `json:"duration"`
		ProcessInstanceKey json.RawMessage `json:"processInstanceKey"`
	}
	decoder := json.NewDecoder(content)
	decoder.DisallowUnknownFields()
	err := decoder.Decode(&body)
	if err == nil {
		if _, trailing := decoder.Token(); trailing == nil {
			err = errors.New("there is more after the JSON object")
		} else if !errors.Is(trailing, io.EOF) {
			err = trailing
		}
	}
	var processInstanceKey *int64
	if err == nil && body.ProcessInstanceKey != nil {
		if err = json.Unmarshal(body.ProcessInstanceKey, &processInstanceKey); err == nil && processInstanceKey == nil {
			err = errors.New("processInstanceKey is null, leave it out to advance the timers of all instances")
		}
	}
	if err != nil {
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			return 0, nil, zenerr.PayloadTooLarge(err)
		}
		return 0, nil, zenerr.BadRequest(fmt.Errorf("invalid request body: %w", err))
	}
	by, err := parseAdvanceDuration(body.Duration)
	if err != nil {
		return 0, nil, zenerr.BadRequest(err)
	}
	return by, processInstanceKey, nil
}

// parseAdvanceDuration reads the duration like the backoff of a job: without
// years and months, whose length depends on the date.
func parseAdvanceDuration(value string) (time.Duration, error) {
	by, err := extensions.ParseBackoffDuration(value)
	switch {
	case err != nil:
		return 0, fmt.Errorf("duration %w", err)
	case by <= 0:
		return 0, fmt.Errorf("duration %q must be longer than zero", value)
	case by == math.MaxInt64: // what a longer duration saturates at
		return 0, fmt.Errorf("duration %q is longer than 292 years", value)
	}
	return by, nil
}

func writeAdvanceTimersError(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, cluster.ErrTimersPartlyAdvanced) {
		response := public.Error{Code: advanceTimersCodeIncomplete, Message: err.Error()}
		writeJSON(w, http.StatusInternalServerError, trackInternalServerErrorResponse(r.Context(), err, response))
		return
	}
	var zerr *zenerr.ZenError
	if !errors.As(err, &zerr) {
		zerr = zenerr.TechnicalError(err)
	}
	switch zerr.Code {
	case zenerr.BadRequestCode:
		writeJSON(w, http.StatusBadRequest, zerr.ToApiError())
	case zenerr.ForbiddenCode:
		writeJSON(w, http.StatusForbidden, zerr.ToApiError())
	case zenerr.NotFoundCode:
		writeJSON(w, http.StatusNotFound, zerr.ToApiError())
	case zenerr.PayloadTooLargeCode:
		writeJSON(w, http.StatusRequestEntityTooLarge, zerr.ToApiError())
	case zenerr.ClusterErrorCode:
		writeJSON(w, http.StatusBadGateway, zerr.ToApiError())
	case zenerr.UnavailableCode:
		writeJSON(w, http.StatusServiceUnavailable, zerr.ToApiError())
	default:
		writeJSON(w, http.StatusInternalServerError, trackInternalServerError(r.Context(), zerr))
	}
}
