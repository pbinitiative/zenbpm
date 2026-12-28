package e2e

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/internal/rest/public"
	bpmnruntime "github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The engine of this suite runs in test mode, see TestMain. The other tests share
// it, so every call here is limited to an instance: the call for all timers and
// its refusal without test mode are tested in test/e2e/cluster.
func TestAdvanceTimers(t *testing.T) {
	t.Run("of an instance and those below it", func(t *testing.T) {
		deployAdvanceTimersDefinition(t, "simple-timer-catch-event.bpmn", "PT1S", "PT5M") // the called process
		instance := createProcessInstanceWithVariables(t, deployAdvanceTimersDefinition(t, "timer_advance/timer-advance-nested-scopes.bpmn"), nil)
		// they begin in the background: two in the instance, one in its sub process, two in a
		// multi-instance body and one in the called process
		require.Eventually(t, func() bool { return waitingTimersOfTree(t, instance.Key) == 6 }, 10*time.Second, 20*time.Millisecond)

		assert.Equal(t, int64(6), advanceTimers(t, map[string]any{"duration": "PT5M", "processInstanceKey": instance.Key}))
		assert.Equal(t, 1, waitingTimersOfTree(t, instance.Key), "the event sub process has begun, and waits for the timer in its body")
		assert.Equal(t, int64(1), advanceTimers(t, map[string]any{"duration": "PT5M", "processInstanceKey": instance.Key}))
		requireProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
	})

	t.Run("of one instance", func(t *testing.T) {
		catchEvent := deployAdvanceTimersDefinition(t, "simple-timer-catch-event.bpmn", "PT1S", "PT5M")
		instance := createProcessInstanceWithVariables(t, catchEvent, nil)
		other := createProcessInstanceWithVariables(t, catchEvent, nil)
		dueAt := waitingTimerDueAt(t, other.Key)

		assert.Equal(t, int64(1), advanceTimers(t, map[string]any{"duration": "PT5M", "processInstanceKey": instance.Key}))

		requireProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assert.Equal(t, dueAt, waitingTimerDueAt(t, other.Key), "the timer of the other instance stays")
		assert.Zero(t, advanceTimers(t, map[string]any{"duration": "PT5M", "processInstanceKey": instance.Key}), "an ended instance has none")
	})

	t.Run("of an unknown instance", func(t *testing.T) {
		catchEvent := deployAdvanceTimersDefinition(t, "simple-timer-catch-event.bpmn", "PT1S", "PT5M")
		status, answer := postAdvanceTimers(t, map[string]any{"duration": "PT5M", "processInstanceKey": catchEvent})
		assert.Equal(t, http.StatusNotFound, status)
		assert.Contains(t, string(answer), "NOT_FOUND")
	})

	t.Run("by no duration", func(t *testing.T) {
		status, answer := postAdvanceTimers(t, map[string]any{"duration": "PT0S"})
		assert.Equal(t, http.StatusBadRequest, status)
		var failure public.Error
		require.NoError(t, json.Unmarshal(answer, &failure))
		assert.Equal(t, "BAD_REQUEST", failure.Code)
	})
}

// deployAdvanceTimersDefinition deploys a test case of the engine with strings
// of it replaced, given as pairs of old and new.
func deployAdvanceTimersDefinition(t *testing.T, fixture string, oldnew ...string) int64 {
	t.Helper()
	content, err := os.ReadFile("../../pkg/bpmn/test-cases/" + fixture)
	require.NoError(t, err)
	deployed, err := deployDefinitionFromBytes(t, []byte(strings.NewReplacer(oldnew...).Replace(string(content))))
	require.NoError(t, err)
	if deployed.JSON200 != nil {
		return deployed.JSON200.ProcessDefinitionKey
	}
	require.NotNil(t, deployed.JSON201, "body: %s", string(deployed.Body))
	return deployed.JSON201.ProcessDefinitionKey
}

func postAdvanceTimers(t *testing.T, body map[string]any) (int, []byte) {
	t.Helper()
	answer, status, _, err := app.NewRequest(t).WithMethod(http.MethodPost).WithPath("/system/v1/timers/advance").WithBody(body).Do()
	require.NoError(t, err)
	return status, answer
}

func advanceTimers(t *testing.T, body map[string]any) int64 {
	t.Helper()
	status, answer := postAdvanceTimers(t, body)
	require.Equal(t, http.StatusOK, status, "body: %s", string(answer))
	var result struct {
		AdvancedTimers int64 `json:"advancedTimers"`
	}
	require.NoError(t, json.Unmarshal(answer, &result))
	return result.AdvancedTimers
}

func waitingTimerDueAt(t *testing.T, processInstanceKey int64) time.Time {
	t.Helper()
	timers, err := mustGetPartitionStore(t, processInstanceKey).FindProcessInstanceTimers(t.Context(), processInstanceKey, bpmnruntime.TimerStateCreated)
	require.NoError(t, err)
	require.Len(t, timers, 1)
	return timers[0].DueAt
}

// requireProcessInstanceState does not wait: an advance answers after its effect.
func requireProcessInstanceState(t *testing.T, processInstanceKey int64, expected zenclient.ProcessInstanceState) {
	t.Helper()
	instance, err := app.restClient.GetProcessInstanceWithResponse(t.Context(), processInstanceKey)
	require.NoError(t, err)
	require.NotNil(t, instance.JSON200, "body: %s", string(instance.Body))
	require.Equal(t, expected, instance.JSON200.State)
}

// waitingTimersOfTree counts the waiting timers of the instance and of those below it.
func waitingTimersOfTree(t *testing.T, processInstanceKey int64) int {
	t.Helper()
	store := mustGetPartitionStore(t, processInstanceKey)
	timers, err := store.FindProcessInstanceTimers(t.Context(), processInstanceKey, bpmnruntime.TimerStateCreated)
	require.NoError(t, err)
	count := len(timers)
	tokens, err := store.GetAllTokensForProcessInstance(t.Context(), processInstanceKey)
	require.NoError(t, err)
	for _, token := range tokens {
		children, err := store.FindProcessInstancesByParentExecutionTokenKey(t.Context(), token.Key)
		require.NoError(t, err)
		for _, child := range children {
			count += waitingTimersOfTree(t, child.ProcessInstance().Key)
		}
	}
	return count
}
