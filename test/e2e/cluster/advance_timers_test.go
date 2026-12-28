//go:build cluster_e2e

package cluster

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAdvanceTimersFromEveryNode asks each node of the cluster in turn, so
// also those which do not lead the partition the timers are on.
func TestAdvanceTimersFromEveryNode(t *testing.T) {
	tc := NewTestCluster(t, 3, WithTestMode())
	defer tc.Teardown(t)
	WaitForHealthy(t, tc, 150*time.Second)
	WaitForPartitions(t, tc, 1, 30*time.Second)
	require.NotEmpty(t, tc.Followers())

	leader := tc.Leader()
	DeployDefinitionOnNode(t, leader, "timer_expression/timer-expression-catch-event.bpmn")
	catchEvent := GetFirstDefinitionKey(t, leader)
	newInstance := func() int64 {
		return CreateInstanceOnNode(t, leader, catchEvent, map[string]interface{}{"dueAt": time.Now().Add(5 * time.Minute).Format(time.RFC3339Nano)})
	}
	for _, node := range tc.RunningNodes() {
		first, second := newInstance(), newInstance()

		status, body := advanceTimersOnNode(t, node, fmt.Sprintf(`{"duration":"PT5M","processInstanceKey":%d}`, first))
		require.Equal(t, http.StatusOK, status, "node %s: %s", node.ID, body)
		assert.JSONEq(t, `{"advancedTimers":1}`, body)
		waitForInstanceToComplete(t, leader, first)
		state, found := getInstanceState(t, leader, second)
		require.True(t, found)
		assert.Equal(t, zenclient.ProcessInstanceStateActive, state, "the other instance waits on")

		status, body = advanceTimersOnNode(t, node, `{"duration":"PT5M"}`)
		require.Equal(t, http.StatusOK, status, "node %s: %s", node.ID, body)
		assert.JSONEq(t, `{"advancedTimers":1}`, body)
		waitForInstanceToComplete(t, leader, second)
	}

	// its timer is an hour away
	DeployDefinitionOnNode(t, leader, "timer_expression/timer-expression-process-start.bpmn")
	status, body := advanceTimersOnNode(t, tc.Followers()[0], `{"duration":"PT1H"}`)
	require.Equal(t, http.StatusOK, status, body)
	assert.JSONEq(t, `{"advancedTimers":1}`, body)
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		instances, err := leader.RestClient.GetProcessInstancesWithResponse(t.Context(),
			&zenclient.GetProcessInstancesParams{BpmnProcessId: new("timer-expression-process-start")})
		if assert.NoError(c, err) && assert.NotNil(c, instances.JSON200) {
			assert.Equal(c, 1, instances.JSON200.TotalCount, "the start event has fired once")
		}
	}, 30*time.Second, 20*time.Millisecond)
}

func TestAdvanceTimersIsRefusedByAClusterWhichIsNotInTestMode(t *testing.T) {
	tc := NewTestCluster(t, 1)
	defer tc.Teardown(t)
	WaitForHealthy(t, tc, 150*time.Second)
	WaitForPartitions(t, tc, 1, 30*time.Second)
	node := tc.Leader()
	DeployDefinitionOnNode(t, node, "timer_expression/timer-expression-catch-event.bpmn")
	dueAt := time.Now().Add(5 * time.Minute).Truncate(time.Second)
	instance := CreateInstanceOnNode(t, node, GetFirstDefinitionKey(t, node), map[string]interface{}{"dueAt": dueAt.Format(time.RFC3339)})

	status, body := advanceTimersOnNode(t, node, `{"duration":"PT5M"}`)

	assert.Equal(t, http.StatusForbidden, status)
	assert.Contains(t, body, `"FORBIDDEN"`)
	store, err := node.ZenNode.GetPartitionStore(t.Context(), 1)
	require.NoError(t, err)
	timers, err := store.FindProcessInstanceTimers(t.Context(), instance, runtime.TimerStateCreated)
	require.NoError(t, err)
	require.Len(t, timers, 1)
	assert.WithinDuration(t, dueAt, timers[0].DueAt, 0, "the timer is not moved")
}

func advanceTimersOnNode(t *testing.T, node *TestNode, body string) (int, string) {
	t.Helper()
	response, err := http.Post("http://"+node.RestAddr+"/system/v1/timers/advance", "application/json", strings.NewReader(body))
	require.NoError(t, err)
	defer func() { require.NoError(t, response.Body.Close()) }()
	content, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.True(t, json.Valid(content), "body: %s", content)
	return response.StatusCode, string(content)
}

// waitForInstanceToComplete waits for the follower which answers the query to
// catch up: the timers have fired on the leader before an advance answers.
func waitForInstanceToComplete(t *testing.T, node *TestNode, instanceKey int64) {
	t.Helper()
	require.Eventually(t, func() bool {
		state, found := getInstanceState(t, node, instanceKey)
		return found && state == zenclient.ProcessInstanceStateCompleted
	}, 30*time.Second, 20*time.Millisecond, "the timer of instance %d fires", instanceKey)
}
