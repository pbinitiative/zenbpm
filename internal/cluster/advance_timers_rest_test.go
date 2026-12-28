package cluster_test

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/internal/cluster"
	"github.com/pbinitiative/zenbpm/internal/cluster/command/proto"
	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAdvanceTimersOverRestIsForbiddenOutsideOfTestMode(t *testing.T) {
	node := newTestNode(t)
	baseURL := node.startRestServer(t)

	status, answer := postAdvanceTimers(t, baseURL, `{"duration":"PT5M"}`)

	assert.Equal(t, http.StatusForbidden, status)
	assert.Equal(t, "FORBIDDEN", answer.Code)
	assert.Contains(t, answer.Message, "CLUSTER_ENGINE_TEST_MODE")
}

func TestAdvanceTimersOverRestAnswersLikeTheOtherCallsWhileItCannotBeServed(t *testing.T) {
	const everyTimer = `{"duration":"PT5M"}`
	ofInstance := fmt.Sprintf(`{"duration":"PT5M","processInstanceKey":%d}`, keyInPartition())
	for name, tt := range map[string]struct {
		prepare func(*testing.T, *testNode)
		body    string
		status  int
		code    string
	}{
		"no partition is formed yet":           {func(*testing.T, *testNode) {}, everyTimer, http.StatusServiceUnavailable, "UNAVAILABLE"},
		"no partition is formed yet for a key": {func(*testing.T, *testNode) {}, ofInstance, http.StatusServiceUnavailable, "UNAVAILABLE"},
		"the partition has no leader": {func(t *testing.T, n *testNode) {
			n.bootstrap(t)
			n.setServingNode(t, closedAddress(t), proto.Role_ROLE_TYPE_LEADER)
			n.setServingNode(t, closedAddress(t), proto.Role_ROLE_TYPE_UNKNOWN)
		}, everyTimer, http.StatusServiceUnavailable, "UNAVAILABLE"},
		"the leader cannot be reached": {func(t *testing.T, n *testNode) {
			n.bootstrap(t)
			n.setServingNode(t, closedAddress(t), proto.Role_ROLE_TYPE_LEADER)
		}, everyTimer, http.StatusServiceUnavailable, "UNAVAILABLE"},
		"the node taken for the leader does not serve the partition": {func(t *testing.T, n *testNode) {
			n.bootstrap(t)
			n.setServingNode(t, n.startClusterServer(t), proto.Role_ROLE_TYPE_LEADER)
		}, everyTimer, http.StatusServiceUnavailable, "UNAVAILABLE"},
		"a restore is in progress": {func(t *testing.T, n *testNode) {
			n.bootstrap(t)
			n.setServingNode(t, n.startClusterServer(t), proto.Role_ROLE_TYPE_LEADER)
			n.beginRestore(t)
		}, everyTimer, http.StatusBadGateway, "CLUSTER_ERROR"},
	} {
		t.Run(name, func(t *testing.T) {
			node := newTestNode(t)
			cluster.SetTestMode(node.node)
			tt.prepare(t, node)

			status, answer := postAdvanceTimers(t, node.startRestServer(t), tt.body)

			assert.Equal(t, tt.status, status, "%+v", answer)
			assert.Equal(t, tt.code, answer.Code)
			assert.NotEmpty(t, answer.Message)
		})
	}
}

// beginRestore records in the cluster state a restore which goes on.
func (n *testNode) beginRestore(t *testing.T) {
	t.Helper()
	_, err := n.store.WriteRestoreChange(t.Context(), &proto.RestoreOperationChange{
		Action:          proto.RestoreOperationChange_RESTORE_ACTION_ACQUIRE.Enum(),
		OperationId:     new("restore"),
		CoordinatorId:   new(n.store.ID()),
		TotalPartitions: new(uint32(1)),
		TimestampMillis: new(time.Now().UnixMilli()),
		LeaseMillis:     new(int64(60_000)),
	})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return n.store.ClusterState().RestoreInProgress() }, 10*time.Second, 10*time.Millisecond)
}

func postAdvanceTimers(t *testing.T, baseURL string, body string) (int, public.Error) {
	t.Helper()
	response, err := http.Post(baseURL+"/system/v1/timers/advance", "application/json", strings.NewReader(body))
	require.NoError(t, err)
	defer func() { require.NoError(t, response.Body.Close()) }()
	content, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	assert.Equal(t, "application/json", response.Header.Get("Content-Type"))
	var answer public.Error
	require.NoError(t, json.Unmarshal(content, &answer), "body %s", content)
	return response.StatusCode, answer
}
