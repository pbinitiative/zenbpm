package e2e

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	endEventSingleFlowPath            = "testdata/end_event/end_event_single_flow.bpmn"
	endEventParallelPath              = "testdata/end_event/end_event_parallel.bpmn"
	endEventWithEventSubProcessesPath = "testdata/end_event/end_event_with_event_sub_processes.bpmn"
	endEventWithIgnoredMappingsPath   = "testdata/end_event/end_event_with_ignored_mappings.bpmn"

	// Each instance subscribes to this message with its own correlation key.
	endEventSubProcessMessageName = "end-event-e2e-event-sub-process"
)

func uniqueEndEventCorrelationKey(prefix string) string {
	return fmt.Sprintf("end-event-%s-%d", prefix, time.Now().UnixNano())
}

// assertProcessTokensEventuallyExact waits until the execution tokens of a process instance, read from
// its partition store, are exactly the expected ones. It is the eventual form of assertProcessTokensExact.
func assertProcessTokensEventuallyExact(t testing.TB, processInstanceKey int64, expected []processTokenExpectation) {
	t.Helper()

	expectedSnapshot := make([]string, 0, len(expected))
	for _, expectedToken := range expected {
		expectedSnapshot = append(expectedSnapshot, fmt.Sprintf("%s:%s", expectedToken.elementID, expectedToken.state.String()))
	}
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		tokens, err := getAllProcessInstanceTokens(t, processInstanceKey)
		if !assert.NoError(collect, err) {
			return
		}
		actualSnapshot := make([]string, 0, len(tokens))
		for _, token := range tokens {
			actualSnapshot = append(actualSnapshot, fmt.Sprintf("%s:%s", token.ElementId, token.State.String()))
		}
		assert.ElementsMatch(collect, expectedSnapshot, actualSnapshot)
	}, 5*time.Second, 100*time.Millisecond, "process instance %d should expose exactly the expected tokens", processInstanceKey)
}

// getProcessInstanceHistory reads the history of a process instance, which must fit into a single page.
func getProcessInstanceHistory(t testing.TB, processInstanceKey int64) ([]zenclient.FlowElementHistory, error) {
	t.Helper()

	response, err := app.restClient.GetHistoryWithResponse(t.Context(), processInstanceKey, &zenclient.GetHistoryParams{
		Size: new(int32(100)),
	})
	if err != nil {
		return nil, err
	}
	if response.JSON200 == nil || response.JSON200.Items == nil {
		return nil, fmt.Errorf("history response is empty: %s", response.Status())
	}
	items := *response.JSON200.Items
	if len(items) != response.JSON200.TotalCount {
		return nil, fmt.Errorf("history of process instance %d does not fit into a single page", processInstanceKey)
	}
	return items, nil
}

// assertProcessInstanceHistoryFullyCompleted asserts that the history of a process instance has no
// active entry left. A flow element interrupted by a terminate end event is recorded as completed,
// as the history has no separate cancelled state.
func assertProcessInstanceHistoryFullyCompleted(t testing.TB, processInstanceKey int64) {
	t.Helper()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		items, err := getProcessInstanceHistory(t, processInstanceKey)
		if !assert.NoError(collect, err) {
			return
		}
		assert.NotEmpty(collect, items)
		for _, item := range items {
			assert.NotNilf(collect, item.CompletedAt, "history entry %s (%d) should be completed", item.ElementId, item.Key)
		}
	}, 5*time.Second, 100*time.Millisecond, "process instance %d history should have no active entry", processInstanceKey)
}

// waitForActiveHistoryEntries waits until the history of a process instance holds exactly one active
// entry for each of the given elements, and returns their element ids by history entry key.
func waitForActiveHistoryEntries(t testing.TB, processInstanceKey int64, elementIDs ...string) map[int64]string {
	t.Helper()

	var active map[int64]string
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		items, err := getProcessInstanceHistory(t, processInstanceKey)
		if !assert.NoError(collect, err) {
			return
		}
		active = make(map[int64]string)
		activeElementIDs := make([]string, 0, len(items))
		for _, item := range items {
			if item.CompletedAt == nil {
				active[item.Key] = item.ElementId
				activeElementIDs = append(activeElementIDs, item.ElementId)
			}
		}
		assert.ElementsMatch(collect, elementIDs, activeElementIDs)
	}, 5*time.Second, 100*time.Millisecond, "process instance %d should have exactly the active history entries %v", processInstanceKey, elementIDs)
	return active
}

// assertHistoryEntriesCompleted asserts that each of the given history entries is still in the
// history of the process instance, unchanged in its element, and now completed.
func assertHistoryEntriesCompleted(t testing.TB, processInstanceKey int64, entries map[int64]string) {
	t.Helper()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		items, err := getProcessInstanceHistory(t, processInstanceKey)
		if !assert.NoError(collect, err) {
			return
		}
		byKey := make(map[int64]zenclient.FlowElementHistory, len(items))
		for _, item := range items {
			byKey[item.Key] = item
		}
		for key, elementID := range entries {
			item, found := byKey[key]
			if !assert.Truef(collect, found, "history entry %s (%d) should still exist", elementID, key) {
				continue
			}
			assert.Equal(collect, elementID, item.ElementId)
			assert.NotNilf(collect, item.CompletedAt, "history entry %s (%d) should be completed", elementID, key)
		}
	}, 5*time.Second, 100*time.Millisecond, "the interrupted history entries of process instance %d should be completed", processInstanceKey)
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

// assertProcessInstanceStaysActive asserts that a process instance is active and does not leave that state
// for a while. A child scope completes its parent asynchronously, so a single read right after the child
// ended could see the parent active just before it completes.
func assertProcessInstanceStaysActive(t testing.TB, processInstanceKey int64) {
	t.Helper()

	waitForProcessInstanceState(t, processInstanceKey, zenclient.ProcessInstanceStateActive)
	require.Never(t, func() bool {
		instance, err := getProcessInstance(t, processInstanceKey)
		return err == nil && instance.State != zenclient.ProcessInstanceStateActive
	}, 500*time.Millisecond, 50*time.Millisecond, "process instance %d should stay active", processInstanceKey)
}
