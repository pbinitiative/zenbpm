package e2e

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/pbinitiative/zenbpm/pkg/zenflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	endEventSinglePathPath        = "testdata/end_event/end_event_single_path.bpmn"
	endEventParallelPath          = "testdata/end_event/end_event_parallel.bpmn"
	endEventWithEventSubProcesses = "testdata/end_event/end_event_with_event_sub_processes.bpmn"

	terminateEndEventParallelPath               = "testdata/terminate_end_event/terminate_end_event_parallel.bpmn"
	terminateEndEventCleanupPath                = "testdata/terminate_end_event/terminate_end_event_cleanup.bpmn"
	terminateEndEventInSubProcessPath           = "testdata/terminate_end_event/terminate_end_event_in_sub_process.bpmn"
	terminateEndEventCallActivityParentPath     = "testdata/terminate_end_event/terminate_end_event_call_activity_parent.bpmn"
	terminateEndEventCalledProcessPath          = "testdata/terminate_end_event/terminate_end_event_called_process.bpmn"
	terminateEndEventInMultiInstanceSubProcPath = "testdata/terminate_end_event/terminate_end_event_in_multi_instance_sub_process.bpmn"

	// Message names of the fixtures above; each instance subscribes with its own correlation key.
	endEventSubProcessMessageName  = "end-event-e2e-event-sub-process"
	terminateBoundaryMessageName   = "terminate-end-event-e2e-boundary"
	terminateCatchMessageName      = "terminate-end-event-e2e-catch"
	terminateCalledProcessIDInBPMN = "terminate_end_event_called_process"
)

func uniqueEndEventCorrelationKey(prefix string) string {
	return fmt.Sprintf("end-event-%s-%d", prefix, time.Now().UnixNano())
}

// assertProcessInstanceTokensExactly asserts the complete set of execution tokens of a process
// instance, read from its partition store: exactly one token per expected element, in the expected state.
func assertProcessInstanceTokensExactly(t testing.TB, processInstanceKey int64, expected map[string]runtime.TokenState) {
	t.Helper()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		store, err := app.node.GetPartitionStore(t.Context(), zenflake.GetPartitionId(processInstanceKey))
		if !assert.NoError(collect, err) {
			return
		}
		tokens, err := store.GetAllTokensForProcessInstance(t.Context(), processInstanceKey)
		if !assert.NoError(collect, err) {
			return
		}

		actual := make(map[string]runtime.TokenState, len(tokens))
		for _, token := range tokens {
			_, duplicate := actual[token.ElementId]
			assert.Falsef(collect, duplicate, "process instance %d has more than one token on element %s", processInstanceKey, token.ElementId)
			actual[token.ElementId] = token.State
		}
		assert.Equal(collect, expected, actual)
	}, 5*time.Second, 100*time.Millisecond, "process instance %d should expose exactly the expected tokens", processInstanceKey)
}

// assertProcessInstanceHistoryFullyCompleted asserts that the history of a process instance has no
// active entry left. A flow element interrupted by a terminate end event is recorded as completed,
// as the history has no separate cancelled state.
func assertProcessInstanceHistoryFullyCompleted(t testing.TB, processInstanceKey int64) {
	t.Helper()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		response, err := app.restClient.GetHistoryWithResponse(t.Context(), processInstanceKey, &zenclient.GetHistoryParams{
			Size: new(int32(100)),
		})
		if !assert.NoError(collect, err) || !assert.NotNil(collect, response.JSON200) || !assert.NotNil(collect, response.JSON200.Items) {
			return
		}
		items := *response.JSON200.Items
		assert.Len(collect, items, response.JSON200.TotalCount, "history must fit into a single page")
		assert.NotEmpty(collect, items)
		for _, item := range items {
			assert.NotNilf(collect, item.CompletedAt, "history entry %s (%d) should be completed", item.ElementId, item.Key)
		}
	}, 5*time.Second, 100*time.Millisecond, "process instance %d history should have no active entry", processInstanceKey)
}

func assertProcessInstanceHasNoActiveElementInstances(t testing.TB, processInstanceKey int64) {
	t.Helper()

	instance, err := getProcessInstance(t, processInstanceKey)
	require.NoError(t, err)
	require.Empty(t, instance.ActiveElementInstances, "process instance %d should have no active element instance", processInstanceKey)
}

// assertJobCompletionRefused asserts that a job which no longer waits for a worker cannot be completed.
func assertJobCompletionRefused(t testing.TB, jobKey int64, expectedMessage string) {
	t.Helper()

	response, err := app.restClient.CompleteJobWithResponse(t.Context(), jobKey, zenclient.CompleteJobJSONRequestBody{})
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, response.StatusCode(), "unexpected complete job response: %s body: %s", response.Status(), string(response.Body))
	require.NotNil(t, response.JSON409)
	require.Contains(t, response.JSON409.Message, expectedMessage)
}

// assertMessageNotCorrelated asserts that no subscription is left to consume a message.
func assertMessageNotCorrelated(t testing.TB, messageName string, correlationKey string) {
	t.Helper()

	response, err := publishMessageWithResponse(t, messageName, correlationKey, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusNotFound, response.StatusCode(), "message %s with correlation key %s should not be correlated: %s", messageName, correlationKey, string(response.Body))
}
