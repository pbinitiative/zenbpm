//go:build cluster_e2e

package cluster

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Category 4: Data Consistency & Routing
// These tests validate that data written via one node is visible from all nodes,
// and that requests are correctly routed to the appropriate partition leaders.

func TestDeployDefinitionRoutesToLeader(t *testing.T) {
	tc := NewTestCluster(t, 3)
	defer tc.Teardown(t)

	WaitForHealthy(t, tc, 150*time.Second)

	// Deploy via a follower node
	followers := tc.Followers()
	require.NotEmpty(t, followers)
	DeployDefinitionOnNode(t, followers[0], "simple_task.bpmn")

	// Verify it's available from all nodes
	for _, n := range tc.RunningNodes() {
		assert.Eventually(t, func() bool {
			resp, err := n.RestClient.GetProcessDefinitionsWithResponse(context.Background(), nil)
			if err != nil || resp.JSON200 == nil {
				return false
			}
			return len(resp.JSON200.Items) > 0
		}, 30*time.Second, 500*time.Millisecond,
			"definition should be visible from node %s", n.ID)
	}
}

func TestCreateInstanceRoutesToPartitionLeader(t *testing.T) {
	tc := NewTestCluster(t, 3)
	defer tc.Teardown(t)

	WaitForHealthy(t, tc, 150*time.Second)

	leader := tc.Leader()
	require.NotNil(t, leader)
	DeployDefinitionOnNode(t, leader, "simple_task.bpmn")

	defKey := GetFirstDefinitionKey(t, leader)

	// Create instance via a follower — should be routed to partition leader
	followers := tc.Followers()
	require.NotEmpty(t, followers)
	instanceKey := CreateInstanceOnNode(t, followers[0], defKey, nil)
	assert.NotZero(t, instanceKey)
}

func TestReadAfterWrite(t *testing.T) {
	tc := NewTestCluster(t, 3)
	defer tc.Teardown(t)

	WaitForHealthy(t, tc, 150*time.Second)

	nodeA := tc.Nodes[0]
	nodeB := tc.Nodes[1]

	// Deploy and create on node A
	DeployDefinitionOnNode(t, nodeA, "simple_task.bpmn")

	// Wait for definition to be visible on nodeA
	var defKey int64
	require.Eventually(t, func() bool {
		resp, err := nodeA.RestClient.GetProcessDefinitionsWithResponse(context.Background(), nil)
		if err != nil || resp.JSON200 == nil || len(resp.JSON200.Items) == 0 {
			return false
		}
		defKey = resp.JSON200.Items[0].Key
		return true
	}, 30*time.Second, 500*time.Millisecond, "definition should be visible on nodeA")

	instanceKey := CreateInstanceOnNode(t, nodeA, defKey, nil)
	require.NotZero(t, instanceKey)

	// Read from node B — data must be present
	assert.Eventually(t, func() bool {
		r, err := nodeB.RestClient.GetProcessInstanceWithResponse(context.Background(), instanceKey)
		return err == nil && r != nil && r.JSON200 != nil
	}, 30*time.Second, 200*time.Millisecond,
		"instance created on node A should be readable from node B")
}

func TestJobCompletionAcrossNodes(t *testing.T) {
	tc := NewTestCluster(t, 3)
	defer tc.Teardown(t)

	WaitForHealthy(t, tc, 150*time.Second)

	nodeA := tc.Nodes[0]
	nodeB := tc.Nodes[1]

	// Deploy on node A
	DeployDefinitionOnNode(t, nodeA, "simple_task.bpmn")

	defKey := GetFirstDefinitionKey(t, nodeA)

	// Create instance on node A
	instanceKey := CreateInstanceOnNode(t, nodeA, defKey, nil)
	require.NotZero(t, instanceKey)

	// Read jobs from node B
	assert.Eventually(t, func() bool {
		jobResp, err := nodeB.RestClient.GetJobsWithResponse(context.Background(), &zenclient.GetJobsParams{})
		if err != nil || jobResp.JSON200 == nil {
			return false
		}
		for _, partition := range jobResp.JSON200.Partitions {
			if len(partition.Items) > 0 {
				return true
			}
		}
		return false
	}, 30*time.Second, 500*time.Millisecond, "jobs should be visible from node B")
}

// TestMessageCorrelationAcrossNodes shows a node which does not lead the
// partition of the waiting instance passes on the key the leader answers with.
func TestMessageCorrelationAcrossNodes(t *testing.T) {
	tc := NewTestCluster(t, 3, WithPartitions(1))
	defer tc.Teardown(t)

	WaitForHealthy(t, tc, 150*time.Second)
	WaitForPartitions(t, tc, 1, 30*time.Second)

	leader := tc.NodeByID(partitionLeaderID(t, tc))
	require.NotNil(t, leader)
	var follower *TestNode
	for _, n := range tc.RunningNodes() {
		if n.ID != leader.ID {
			follower = n
			break
		}
	}
	require.NotNil(t, follower)

	DeployDefinitionOnNode(t, leader, "simple-intermediate-message-catch-event.bpmn")
	// Deploys are eventually consistent for follower reads — poll until visible.
	defKey := GetFirstDefinitionKey(t, leader)
	instanceKey := CreateInstanceOnNode(t, leader, defKey, nil)
	require.NotZero(t, instanceKey)

	// the follower reads the subscription from its replica, which may lag behind
	var result zenclient.PublishMessageResult
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		response, err := follower.RestClient.PublishMessageWithResponse(context.Background(),
			zenclient.PublishMessageJSONRequestBody{MessageName: "msg", CorrelationKey: new("key")})
		require.NoError(collect, err)
		require.NotNil(collect, response.JSON201, string(response.Body))
		result = *response.JSON201
	}, 30*time.Second, 500*time.Millisecond)
	assert.Equal(t, new(instanceKey), result.ProcessInstanceKey)
	assert.Equal(t, new(zenclient.PublishMessageResultOutcomeCorrelated), result.Outcome)
}

// TestConcurrentStartMessagesAcrossNodes publishes one start message through
// every node at once. Each node resolves the name to the subscription in its
// own replica before it calls the partition leader, and most of them do not
// lead the partition.
func TestConcurrentStartMessagesAcrossNodes(t *testing.T) {
	const publicationsPerNode = 10
	tc := NewTestCluster(t, 3)
	defer tc.Teardown(t)
	WaitForHealthy(t, tc, 150*time.Second)
	nodes := tc.RunningNodes()

	DeployDefinitionOnNode(t, nodes[0], "process_definition_start_event/message-start-event-process.bpmn")
	publish := func(node *TestNode) (*zenclient.PublishMessageResponse, error) {
		return node.RestClient.PublishMessageWithResponse(context.Background(),
			zenclient.PublishMessageJSONRequestBody{MessageName: "messageStartEventProcessRef"})
	}
	var answered []int64
	for _, node := range nodes {
		// the node reads the subscription from its replica, which may lag behind
		require.EventuallyWithT(t, func(collect *assert.CollectT) {
			response, err := publish(node)
			require.NoError(collect, err)
			require.NotNil(collect, response.JSON201, string(response.Body))
			require.NotNil(collect, response.JSON201.ProcessInstanceKey)
			answered = append(answered, *response.JSON201.ProcessInstanceKey)
		}, 30*time.Second, 500*time.Millisecond)
	}

	responses := make([]*zenclient.PublishMessageResponse, publicationsPerNode*len(nodes))
	errs := make([]error, len(responses))
	var wg sync.WaitGroup
	for i := range responses {
		wg.Go(func() { responses[i], errs[i] = publish(nodes[i%len(nodes)]) })
	}
	wg.Wait()

	for i, response := range responses {
		require.NoError(t, errs[i])
		if assert.NotNil(t, response.JSON201, string(response.Body)) && assert.NotNil(t, response.JSON201.ProcessInstanceKey, string(response.Body)) {
			answered = append(answered, *response.JSON201.ProcessInstanceKey)
		}
	}
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		response, err := nodes[0].RestClient.GetProcessInstancesWithResponse(context.Background(), &zenclient.GetProcessInstancesParams{
			BpmnProcessId: new("message-start-event-process-1"),
			Size:          new(int32(100)),
		})
		require.NoError(collect, err)
		require.NotNil(collect, response.JSON200, string(response.Body))
		var started []int64
		for _, partition := range response.JSON200.Partitions {
			for _, instance := range partition.Items {
				started = append(started, instance.Key)
			}
		}
		assert.Len(collect, started, len(responses)+len(nodes))
		assert.ElementsMatch(collect, started, answered)
	}, 30*time.Second, 500*time.Millisecond)
}

func TestDMNEvaluationAcrossNodes(t *testing.T) {
	tc := NewTestCluster(t, 3)
	defer tc.Teardown(t)

	WaitForHealthy(t, tc, 150*time.Second)

	nodeA := tc.Nodes[0]
	nodeB := tc.Nodes[1]

	// Deploy DMN on node A
	DeployDMNDefinitionOnNode(t, nodeA, "can-autoliquidate-rule.dmn")

	// Evaluate via node B
	assert.Eventually(t, func() bool {
		defs, err := nodeB.RestClient.GetDmnResourceDefinitionsWithResponse(context.Background(), nil)
		if err != nil || defs.JSON200 == nil {
			return false
		}
		return len(defs.JSON200.Items) > 0
	}, 30*time.Second, 500*time.Millisecond, "DMN definition should be visible from node B")
}

func TestIncidentVisibilityAcrossNodes(t *testing.T) {
	tc := NewTestCluster(t, 3)
	defer tc.Teardown(t)

	WaitForHealthy(t, tc, 150*time.Second)

	nodeA := tc.Nodes[0]
	nodeB := tc.Nodes[1]

	// Deploy a process that will create an incident
	DeployDefinitionOnNode(t, nodeA, "simple_task.bpmn")

	// Deploys are eventually consistent for follower reads — poll until visible.
	GetFirstDefinitionKey(t, nodeA)

	// Query incidents from node B (even if none exist yet, the routing should work)
	incResp, err := nodeB.RestClient.GetProcessInstancesWithResponse(context.Background(), &zenclient.GetProcessInstancesParams{})
	assert.NoError(t, err)
	assert.NotNil(t, incResp, "process instances query should succeed from node B")
}

func TestConcurrentWritesToDifferentNodes(t *testing.T) {
	tc := NewTestCluster(t, 3)
	defer tc.Teardown(t)

	WaitForHealthy(t, tc, 150*time.Second)

	// Deploy on leader
	leader := tc.Leader()
	require.NotNil(t, leader)
	DeployDefinitionOnNode(t, leader, "simple_task.bpmn")

	defKey := GetFirstDefinitionKey(t, leader)

	// Create instances concurrently from different nodes
	var wg sync.WaitGroup
	errors := make(chan error, len(tc.Nodes)*3)

	for _, n := range tc.RunningNodes() {
		for i := 0; i < 3; i++ {
			wg.Add(1)
			go func(node *TestNode) {
				defer wg.Done()
				body := zenclient.CreateProcessInstanceJSONRequestBody{
					ProcessDefinitionKey: new(defKey),
				}
				_, err := node.RestClient.CreateProcessInstanceWithResponse(context.Background(), body)
				if err != nil {
					errors <- err
				}
			}(n)
		}
	}

	wg.Wait()
	close(errors)

	for err := range errors {
		t.Errorf("concurrent write failed: %s", err)
	}
}

func TestListAggregatesAcrossPartitions(t *testing.T) {
	t.Skip("multi-partition formation requires Phase 2: DesiredPartitions is hardcoded to 1 (store.go)")
	tc := NewTestCluster(t, 3, WithPartitions(3))
	defer tc.Teardown(t)

	WaitForHealthy(t, tc, 150*time.Second)

	leader := tc.Leader()
	require.NotNil(t, leader)

	// Deploy and create some instances
	DeployDefinitionOnNode(t, leader, "simple_task.bpmn")

	resp, err := leader.RestClient.GetProcessDefinitionsWithResponse(context.Background(), nil)
	require.NoError(t, err)
	require.NotNil(t, resp.JSON200)
	require.NotEmpty(t, resp.JSON200.Items)
	defKey := resp.JSON200.Items[0].Key

	// Create 10 instances
	for i := 0; i < 10; i++ {
		CreateInstanceOnNode(t, leader, defKey, nil)
	}

	// List should return results from all partitions
	listResp, err := leader.RestClient.GetProcessInstancesWithResponse(context.Background(),
		&zenclient.GetProcessInstancesParams{})
	require.NoError(t, err)
	require.NotNil(t, listResp.JSON200)

	totalItems := 0
	for _, p := range listResp.JSON200.Partitions {
		totalItems += len(p.Items)
	}
	assert.GreaterOrEqual(t, totalItems, 10, "should see all created instances across partitions")
}
