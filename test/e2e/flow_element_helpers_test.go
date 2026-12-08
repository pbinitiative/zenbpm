package e2e

import (
	"fmt"
	"net/http"
	"sort"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/pbinitiative/zenbpm/pkg/zenflake"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type flowElementHistoryState string

const (
	flowElementHistoryStateActive    flowElementHistoryState = "active"
	flowElementHistoryStateCompleted flowElementHistoryState = "completed"
)

type flowElementHistoryExpectation struct {
	elementID string
	state     flowElementHistoryState
}

func getFlowElementByElementId(t testing.TB, processInstanceKey int64, elementId string) runtime.FlowElementInstance {
	t.Helper()

	store, err := app.node.GetPartitionStore(t.Context(), zenflake.GetPartitionId(processInstanceKey))
	require.NoError(t, err)

	flowElements, err := store.GetFlowElementInstancesByProcessInstanceKey(t.Context(), processInstanceKey, false)
	require.NoError(t, err)

	for _, flowElement := range flowElements {
		if flowElement.ElementId == elementId {
			return flowElement
		}
	}

	t.Fatalf("Flow element %s not found in process instance %d", elementId, processInstanceKey)
	return runtime.FlowElementInstance{}
}

func assertFlowElementInputVariables(t testing.TB, processInstanceKey int64, elementId string, expectedVariables map[string]any) {
	t.Helper()

	flowElement := getFlowElementByElementId(t, processInstanceKey, elementId)

	require.Equal(t, expectedVariables, flowElement.InputVariables)
}

func assertFlowElementOutputVariables(t testing.TB, processInstanceKey int64, elementId string, expectedVariables map[string]any) {
	t.Helper()

	flowElement := getFlowElementByElementId(t, processInstanceKey, elementId)

	require.Equal(t, expectedVariables, flowElement.OutputVariables)
}

func assertExactCompletedProcessInstanceHistory(t testing.TB, processInstanceKey int64, expectedElementIDs []string) {
	t.Helper()

	expectedHistory := make([]flowElementHistoryExpectation, 0, len(expectedElementIDs))
	for _, elementID := range expectedElementIDs {
		expectedHistory = append(expectedHistory, completedFlowElementHistory(elementID))
	}

	assertExactProcessInstanceHistoryStates(t, processInstanceKey, expectedHistory...)
}

func assertExactProcessInstanceHistoryStates(t testing.TB, processInstanceKey int64, expectedHistory ...flowElementHistoryExpectation) {
	t.Helper()

	history, err := getProcessInstanceHistory(t, processInstanceKey)
	require.NoError(t, err)
	require.Len(t, history, len(expectedHistory), "history should contain exactly the expected flow elements")
	sort.Slice(history, func(i, j int) bool {
		if history[i].CreatedAt.Equal(history[j].CreatedAt) {
			return history[i].Key < history[j].Key
		}
		return history[i].CreatedAt.Before(history[j].CreatedAt)
	})

	for index, expected := range expectedHistory {
		actual := history[index]
		require.Equalf(t, expected.elementID, actual.ElementId, "unexpected flow element at history index %d", index)

		switch expected.state {
		case flowElementHistoryStateActive:
			require.Nilf(t, actual.CompletedAt, "flow element %s at history index %d should be active", actual.ElementId, index)
		case flowElementHistoryStateCompleted:
			require.NotNilf(t, actual.CompletedAt, "flow element %s at history index %d should be completed", actual.ElementId, index)
			require.Falsef(t, actual.CompletedAt.Before(actual.CreatedAt), "flow element %s completed before it was created", actual.ElementId)
		default:
			require.Failf(t, "unsupported flow element history state", "state %q for element %s is not supported", expected.state, expected.elementID)
		}
	}
}

func activeFlowElementHistory(elementID string) flowElementHistoryExpectation {
	return flowElementHistoryExpectation{elementID: elementID, state: flowElementHistoryStateActive}
}

func completedFlowElementHistory(elementID string) flowElementHistoryExpectation {
	return flowElementHistoryExpectation{elementID: elementID, state: flowElementHistoryStateCompleted}
}

// getProcessInstanceHistory reads the whole history of a process instance, page by page. It returns an
// error when the history changed between two pages, so that callers polling the history read it again.
func getProcessInstanceHistory(t testing.TB, processInstanceKey int64) ([]zenclient.FlowElementHistory, error) {
	t.Helper()

	const pageSize int32 = 100
	var history []zenclient.FlowElementHistory
	seen := make(map[int64]struct{})
	totalCount := -1
	for page := int32(1); ; page++ {
		response, err := app.restClient.GetHistoryWithResponse(t.Context(), processInstanceKey, &zenclient.GetHistoryParams{
			Page: new(page),
			Size: new(pageSize),
		})
		if err != nil {
			return nil, err
		}
		if response.StatusCode() != http.StatusOK || response.JSON200 == nil || response.JSON200.Items == nil {
			return nil, fmt.Errorf("unexpected history response for process instance %d: %s", processInstanceKey, response.Status())
		}
		if totalCount == -1 {
			totalCount = response.JSON200.TotalCount
		} else if response.JSON200.TotalCount != totalCount {
			return nil, fmt.Errorf("history of process instance %d changed while it was read: total count %d, then %d", processInstanceKey, totalCount, response.JSON200.TotalCount)
		}
		items := *response.JSON200.Items
		for _, item := range items {
			if _, duplicate := seen[item.Key]; duplicate {
				return nil, fmt.Errorf("history of process instance %d changed while it was read: entry %d on more than one page", processInstanceKey, item.Key)
			}
			seen[item.Key] = struct{}{}
		}
		history = append(history, items...)
		if len(history) > response.JSON200.TotalCount {
			return nil, fmt.Errorf("history pages of process instance %d hold more entries than the reported total count %d", processInstanceKey, response.JSON200.TotalCount)
		}
		if len(history) == response.JSON200.TotalCount {
			return history, nil
		}
		if len(items) == 0 {
			return nil, fmt.Errorf("history page %d of process instance %d is empty before the total count %d was reached", page, processInstanceKey, response.JSON200.TotalCount)
		}
	}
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
