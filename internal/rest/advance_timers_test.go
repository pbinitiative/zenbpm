package rest

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/internal/cluster"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseAdvanceDuration(t *testing.T) {
	for value, expected := range map[string]time.Duration{
		"PT5M":       5 * time.Minute,
		"PT1S":       time.Second,
		"P1DT2H":     26 * time.Hour,
		"P1W":        7 * 24 * time.Hour,
		"P106751D":   106751 * 24 * time.Hour,
		"PT2562047H": 2562047 * time.Hour,
	} {
		by, err := parseAdvanceDuration(value)
		require.NoError(t, err, value)
		assert.Equal(t, expected, by, value)
	}
}

// The server of this test has no node, so whatever is answered was found out
// before a timer could be moved.
func TestAdvanceTimersRefusesABadRequest(t *testing.T) {
	for name, body := range map[string]string{
		"no body":                    ``,
		"no JSON":                    `PT5M`,
		"no duration":                `{}`,
		"an empty duration":          `{"duration":""}`,
		"a number":                   `{"duration":300}`,
		"no ISO 8601 duration":       `{"duration":"5m"}`,
		"zero":                       `{"duration":"PT0S"}`,
		"a negative duration":        `{"duration":"-PT5M"}`,
		"a negative part":            `{"duration":"PT-5M"}`,
		"a fraction of a second":     `{"duration":"PT0.5S"}`,
		"an unfinished duration":     `{"duration":"PT"}`,
		"something after it":         `{"duration":"PT5M and more"}`,
		"a number beyond an integer": `{"duration":"PT99999999999999999999H"}`,
		"a month":                    `{"duration":"P1M"}`,
		"a year":                     `{"duration":"P1Y"}`,
		"more days than fit":         `{"duration":"P106752D"}`,
		"more hours than fit":        `{"duration":"PT9223372036854775807H"}`,
		"a misspelt key":             `{"duration":"PT5M","instanceKey":7}`,
		"a key which is null":        `{"duration":"PT5M","processInstanceKey":null}`,
		"a second object":            `{"duration":"PT5M"}{"processInstanceKey":7}`,
		"text after the object":      `{"duration":"PT5M"} and more`,
		"a key which is no number":   `{"duration":"PT5M","processInstanceKey":"abc"}`,
		"a key which does not fit":   `{"duration":"PT5M","processInstanceKey":9223372036854775808}`,
		"a key with a decimal point": `{"duration":"PT5M","processInstanceKey":1.5}`,
	} {
		t.Run(name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			(&Server{}).handleAdvanceTimers(recorder, httptest.NewRequest(http.MethodPost, "/system/v1/timers/advance", strings.NewReader(body)))

			assert.Equal(t, http.StatusBadRequest, recorder.Code, recorder.Body.String())
			var answer public.Error
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &answer))
			assert.Equal(t, "BAD_REQUEST", answer.Code)
			assert.NotEmpty(t, answer.Message)
		})
	}
}

func TestAdvanceTimersRefusesATooLargeBody(t *testing.T) {
	request := httptest.NewRequest(http.MethodPost, "/system/v1/timers/advance", strings.NewReader(`{"duration":"PT5M"}`))
	recorder := httptest.NewRecorder()
	request.Body = http.MaxBytesReader(recorder, request.Body, 5)

	(&Server{}).handleAdvanceTimers(recorder, request)

	assert.Equal(t, http.StatusRequestEntityTooLarge, recorder.Code)
	assert.Contains(t, recorder.Body.String(), "PAYLOAD_TOO_LARGE")
}

func TestAdvanceTimersReadsTheKey(t *testing.T) {
	by, processInstanceKey, err := readAdvanceTimersRequest(strings.NewReader(`{"duration":"PT5M","processInstanceKey":9223372036854775807}` + "\n"))
	require.NoError(t, err)
	assert.Equal(t, 5*time.Minute, by)
	assert.Equal(t, new(int64(math.MaxInt64)), processInstanceKey)

	_, processInstanceKey, err = readAdvanceTimersRequest(strings.NewReader(`{"duration":"PT5M"}`))
	require.NoError(t, err)
	assert.Nil(t, processInstanceKey)
}

func TestAdvanceTimersFailureTellsWhetherTimersMayHaveMoved(t *testing.T) {
	refused := zenerr.Forbidden(errors.New("the leader does not run in test mode"))
	for name, tt := range map[string]struct {
		err    error
		status int
		code   string
	}{
		"refused by a leader before a timer moved": {refused, http.StatusForbidden, "FORBIDDEN"},
		"failed after it began":                    {fmt.Errorf("%w: %w", cluster.ErrTimersPartlyAdvanced, zenerr.Unavailable(errors.New("gone"))), http.StatusInternalServerError, "ADVANCE_INCOMPLETE"},
		"failed before it began":                   {zenerr.TechnicalError(errors.New("unexpected")), http.StatusInternalServerError, "TECHNICAL_ERROR"},
	} {
		t.Run(name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			writeAdvanceTimersError(recorder, httptest.NewRequest(http.MethodPost, "/system/v1/timers/advance", nil), tt.err)

			assert.Equal(t, tt.status, recorder.Code)
			var answer public.Error
			require.NoError(t, json.Unmarshal(recorder.Body.Bytes(), &answer))
			assert.Equal(t, tt.code, answer.Code)
			assert.Equal(t, tt.err.Error(), answer.Message)
		})
	}
}
