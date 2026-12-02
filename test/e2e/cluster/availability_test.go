//go:build cluster_e2e

package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRequestsWhileTheClusterStartsAnswer503 asks every node of a starting
// cluster until it serves the partition, and expects 503 until then.
func TestRequestsWhileTheClusterStartsAnswer503(t *testing.T) {
	tc := NewTestCluster(t, 3)
	defer tc.Teardown(t)

	var probes []probe
	for _, n := range tc.Nodes {
		probes = append(probes, startupProbes(n)...)
	}
	answers := newAnswerLog()
	require.Eventually(t, func() bool {
		return answers.record(probes)
	}, 150*time.Second, 20*time.Millisecond, "every node must serve the partition")

	t.Logf("answers: %v", answers.counts)
	answers.assertOnlyServedOr503(t)
}

// TestRequestsDuringPartitionLeaderFailoverAnswer503 cuts the leader of the
// partition off, then kills it, and sends reads and mutations to a surviving
// node until all of them are served again. It expects 503 until then. While
// the leader is cut off, every request which needs it has to be answered so;
// once it is killed, a successor may serve before the next request.
func TestRequestsDuringPartitionLeaderFailoverAnswer503(t *testing.T) {
	tc := NewTestCluster(t, 3)
	defer tc.Teardown(t)
	WaitForHealthy(t, tc, 150*time.Second)
	WaitForPartitions(t, tc, 1, 30*time.Second)

	leader := tc.Leader()
	require.NotNil(t, leader)
	DeployDefinitionOnNode(t, leader, "simple_task.bpmn")
	definitionKey := GetFirstDefinitionKey(t, leader)
	instanceKey := CreateInstanceOnNode(t, leader, definitionKey, nil)
	jobKey := activeJobOf(t, leader, instanceKey)

	partitionLeader := partitionLeaderID(t, tc)
	var survivor *TestNode
	for _, n := range tc.RunningNodes() {
		if n.ID != partitionLeader {
			survivor = n
			break
		}
	}
	require.NotNil(t, survivor)
	probes := failoverProbes(survivor, definitionKey, instanceKey, jobKey)
	answers := newAnswerLog()

	// KillNode cuts the leader off and stops it at once, and a node which
	// stops hands the lead of its partition over first: the successor may
	// serve before any request met the partition without a leader. So the
	// requests are sent once between the two. Cut off, the leader keeps the
	// lead, as its proxy refuses the connections to it but not its own to the
	// others, and the survivor goes on sending it what needs the leader
	tc.NodeByID(partitionLeader).Proxy.Blackhole()
	answers.record(probes)
	status, err := getStatus(survivor)
	require.NoError(t, err)
	require.Equal(t, partitionLeader, status.Partitions["1"].LeaderID,
		"the survivor must still take the node which was cut off for the leader, to have sent it the requests")
	for _, name := range probesOfTheLeader {
		assert.Positive(t, answers.unavailable[name], "%q needs the leader, which cannot be reached", name)
	}
	t.Logf("while the leader was cut off, node %s answered %v", survivor.ID, answers.counts)

	tc.KillNode(t, partitionLeader)

	require.Eventually(t, func() bool {
		// the survivor may serve requests until it learns of the failure, so
		// being served counts once another node is known to lead the partition
		status, err := getStatus(survivor)
		newLeader := err == nil && status.Partitions["1"].LeaderID != "" && status.Partitions["1"].LeaderID != partitionLeader
		return answers.record(probes) && newLeader
	}, 120*time.Second, 50*time.Millisecond, "every request must be served once the partition has a new leader")

	t.Logf("in all, node %s answered %v", survivor.ID, answers.counts)
	answers.assertOnlyServedOr503(t)
}

// probe is a request and the status which says it was served.
type probe struct {
	name   string
	served int
	send   func(ctx context.Context) (status int, body []byte, err error)
}

// startupProbes are reads and a mutation a cluster without any data serves.
func startupProbes(n *TestNode) []probe {
	return []probe{
		{n.ID + " list process definitions", http.StatusOK, func(ctx context.Context) (int, []byte, error) {
			return answerOf(n.RestClient.GetProcessDefinitions(ctx, nil))
		}},
		{n.ID + " list jobs", http.StatusOK, func(ctx context.Context) (int, []byte, error) {
			return answerOf(n.RestClient.GetJobs(ctx, nil))
		}},
		{n.ID + " read unknown process instance", http.StatusNotFound, func(ctx context.Context) (int, []byte, error) {
			return answerOf(n.RestClient.GetProcessInstance(ctx, unknownKeyInPartitionOne))
		}},
		{n.ID + " complete unknown job", http.StatusNotFound, func(ctx context.Context) (int, []byte, error) {
			return answerOf(n.RestClient.CompleteJob(ctx, unknownKeyInPartitionOne, zenclient.CompleteJobJSONRequestBody{}))
		}},
		{n.ID + " publish unknown message", http.StatusNotFound, func(ctx context.Context) (int, []byte, error) {
			return answerOf(n.RestClient.PublishMessage(ctx, zenclient.PublishMessageJSONRequestBody{MessageName: "unknown"}))
		}},
	}
}

// failoverProbes are reads and mutations of existing entities. The mutations
// are idempotent or add an entity nothing counts, so they can be repeated.
func failoverProbes(n *TestNode, definitionKey, instanceKey, jobKey int64) []probe {
	return []probe{
		{"list jobs", http.StatusOK, func(ctx context.Context) (int, []byte, error) {
			return answerOf(n.RestClient.GetJobs(ctx, nil))
		}},
		{"read process instance", http.StatusOK, func(ctx context.Context) (int, []byte, error) {
			return answerOf(n.RestClient.GetProcessInstance(ctx, instanceKey))
		}},
		{"create process instance", http.StatusCreated, func(ctx context.Context) (int, []byte, error) {
			return answerOf(n.RestClient.CreateProcessInstance(ctx, zenclient.CreateProcessInstanceJSONRequestBody{ProcessDefinitionKey: &definitionKey}))
		}},
		{"assign job", http.StatusNoContent, func(ctx context.Context) (int, []byte, error) {
			return answerOf(n.RestClient.AssignJob(ctx, jobKey, zenclient.AssignJobJSONRequestBody{Assignee: "jane"}))
		}},
		{"resolve unknown incident", http.StatusNotFound, func(ctx context.Context) (int, []byte, error) {
			return answerOf(n.RestClient.ResolveIncident(ctx, unknownKeyInPartitionOne, zenclient.ResolveIncidentJSONRequestBody{}))
		}},
		{"publish unknown message", http.StatusNotFound, func(ctx context.Context) (int, []byte, error) {
			return answerOf(n.RestClient.PublishMessage(ctx, zenclient.PublishMessageJSONRequestBody{MessageName: "unknown"}))
		}},
	}
}

// probesOfTheLeader name the failoverProbes only the leader of the partition
// can answer. A follower or the node asked answers the others.
var probesOfTheLeader = []string{"create process instance", "assign job", "resolve unknown incident"}

// unknownKeyInPartitionOne is a key of partition 1 which names nothing.
const unknownKeyInPartitionOne int64 = 1<<12 | 7

// answerLog counts the answers to probes, by answer and the 503 of the API by
// probe, and keeps the latest body of each answer which was neither the
// expected one nor that 503.
type answerLog struct {
	counts      map[string]int
	unavailable map[string]int
	unexpected  map[string]string
}

func newAnswerLog() *answerLog {
	return &answerLog{counts: map[string]int{}, unavailable: map[string]int{}, unexpected: map[string]string{}}
}

// record sends every probe once and reports whether all of them were served.
func (l *answerLog) record(probes []probe) bool {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	allServed := true
	for _, p := range probes {
		status, body, err := p.send(ctx)
		answer := fmt.Sprintf("%s: %d", p.name, status)
		if err != nil {
			answer = p.name + ": " + err.Error()
		}
		l.counts[answer]++
		allServed = allServed && err == nil && status == p.served
		switch {
		case err != nil:
			l.unexpected[answer] = string(body)
		case status == p.served:
		case status == http.StatusServiceUnavailable && isUnavailableError(body):
			l.unavailable[p.name]++
		default:
			l.unexpected[answer] = string(body)
		}
	}
	return allServed
}

// isUnavailableError reports whether body is the error a 503 of the API
// carries.
func isUnavailableError(body []byte) bool {
	var apiError zenclient.Error
	return json.Unmarshal(body, &apiError) == nil && apiError.Code == "UNAVAILABLE"
}

func (l *answerLog) assertOnlyServedOr503(t *testing.T) {
	t.Helper()
	assert.Empty(t, l.unexpected, "a partition which is unavailable for the moment is answered with 503 and nothing else")
}

func answerOf(response *http.Response, err error) (status int, body []byte, _ error) {
	if err != nil {
		return 0, nil, err
	}
	body, readErr := io.ReadAll(response.Body)
	return response.StatusCode, body, errors.Join(readErr, response.Body.Close())
}
