package cluster_test

import (
	"bytes"
	"context"
	"encoding/json"
	"maps"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/pbinitiative/zenbpm/internal/buildinfo"
	"github.com/pbinitiative/zenbpm/internal/cluster"
	"github.com/pbinitiative/zenbpm/internal/cluster/client"
	"github.com/pbinitiative/zenbpm/internal/cluster/command/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/controller"
	"github.com/pbinitiative/zenbpm/internal/cluster/jobmanager"
	"github.com/pbinitiative/zenbpm/internal/cluster/network"
	"github.com/pbinitiative/zenbpm/internal/cluster/server"
	"github.com/pbinitiative/zenbpm/internal/cluster/state"
	"github.com/pbinitiative/zenbpm/internal/cluster/store"
	"github.com/pbinitiative/zenbpm/internal/config"
	"github.com/pbinitiative/zenbpm/internal/otel"
	"github.com/pbinitiative/zenbpm/internal/rest"
	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/pbinitiative/zenbpm/pkg/zenflake"
	"github.com/rqlite/rqlite/v10/tcp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	servingNode = "serving-node"
	partitionID = uint32(1)
)

// TestEveryOperationAnswers503WhileThePartitionIsUnavailable sends every
// operation of the business API to a node whose partition cannot serve at the
// moment, for each of the reasons a start or a leader change brings about, and
// expects the same answer from all of them.
func TestEveryOperationAnswers503WhileThePartitionIsUnavailable(t *testing.T) {
	cluster.ShortenDeployRetries(t)
	for name, makeUnavailable := range map[string]func(*testing.T, *testNode){
		"the node knows no partition yet": func(*testing.T, *testNode) {},
		"the partition has no leader": func(t *testing.T, n *testNode) {
			n.bootstrap(t)
			n.setServingNode(t, closedAddress(t), proto.Role_ROLE_TYPE_LEADER)
			n.setServingNode(t, closedAddress(t), proto.Role_ROLE_TYPE_UNKNOWN)
		},
		"the node serving the partition cannot be reached": func(t *testing.T, n *testNode) {
			n.bootstrap(t)
			n.setServingNode(t, closedAddress(t), proto.Role_ROLE_TYPE_LEADER)
		},
		"the node taken for the leader does not serve the partition": func(t *testing.T, n *testNode) {
			n.bootstrap(t)
			n.setServingNode(t, n.startClusterServer(t), proto.Role_ROLE_TYPE_LEADER)
		},
	} {
		t.Run(name, func(t *testing.T) {
			node := newTestNode(t)
			makeUnavailable(t, node)
			baseURL := node.startRestServer(t)

			for _, op := range businessOperations(t) {
				t.Run(op.id, func(t *testing.T) {
					status, body := op.send(t, baseURL)

					assert.Equal(t, http.StatusServiceUnavailable, status, "%s %s answered %s", op.method, op.path, body)
					var answer public.Error
					require.NoError(t, json.Unmarshal(body, &answer), "body %s", body)
					assert.Equal(t, "UNAVAILABLE", answer.Code)
					assert.NotEmpty(t, answer.Message)
				})
			}
		})
	}
}

// TestAnAbsentPartitionStaysNotFoundWhileItsClusterHasNoLeader shows a key
// which can never name anything is told apart from one whose partition is
// unavailable for the moment.
func TestAnAbsentPartitionStaysNotFoundWhileItsClusterHasNoLeader(t *testing.T) {
	node := newTestNode(t)
	node.bootstrap(t)
	node.setServingNode(t, closedAddress(t), proto.Role_ROLE_TYPE_LEADER)
	node.setServingNode(t, closedAddress(t), proto.Role_ROLE_TYPE_UNKNOWN)
	baseURL := node.startRestServer(t)
	keyOfPartitionZero := operation{method: http.MethodGet, path: "/v1/jobs/1"}

	status, body := keyOfPartitionZero.send(t, baseURL)

	assert.Equal(t, http.StatusNotFound, status, "answered %s", body)
}

// TestABadRequestStaysOneWhileThePartitionIsUnavailable shows a request no
// retry can make right is not answered with the status to retry.
func TestABadRequestStaysOneWhileThePartitionIsUnavailable(t *testing.T) {
	baseURL := newTestNode(t).startRestServer(t)
	for name, op := range map[string]operation{
		"a key which is none":   {method: http.MethodGet, path: "/v1/process-definitions/0"},
		"a malformed model":     {method: http.MethodPost, path: "/v1/process-definitions", contentType: "application/octet-stream", body: []byte("no model")},
		"a malformed decision":  {method: http.MethodPost, path: "/v1/dmn-resource-definitions", contentType: "application/octet-stream", body: []byte("no model")},
		"a missing job retries": {method: http.MethodPost, path: "/v1/jobs/4096/retries", contentType: "application/json", body: []byte("{}")},
	} {
		t.Run(name, func(t *testing.T) {
			status, body := op.send(t, baseURL)

			assert.Equal(t, http.StatusBadRequest, status, "answered %s", body)
		})
	}
}

// setupMetrics sets up the process-wide metrics the REST server records into.
var setupMetrics = sync.OnceValues(func() (*otel.Otel, error) {
	return otel.SetupOtel(config.Tracing{Name: "node-unavailable-test"})
})

// testNode is a node whose main cluster raft and controller run, but which
// hosts no partition itself.
type testNode struct {
	node       *cluster.ZenNode
	store      *store.Store
	controller *controller.Controller
	client     *client.ClientManager
	mux        *tcp.Mux
}

func newTestNode(t *testing.T) *testNode {
	t.Helper()
	mux, muxLn, err := network.NewNodeMux("127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, muxLn.Close()) })
	conf := config.Cluster{
		NodeId:            "asked-node",
		DesiredPartitions: 1,
		Raft:              config.ClusterRaft{Dir: t.TempDir(), BootstrapExpect: 1},
	}

	layer := tcp.NewLayer(network.NewZenBpmRaftListener(mux), network.NewZenBpmRaftDialer())
	nodeStore := store.New(layer, nil, store.DefaultConfig(conf))
	require.NoError(t, nodeStore.Open())
	t.Cleanup(func() { require.NoError(t, nodeStore.Close(true)) })

	clients := client.NewClientManager(nodeStore)
	t.Cleanup(func() { require.NoError(t, clients.Close()) })

	// the controller sees a cluster which never assigns it a partition
	nodeController, err := controller.NewController(mux, conf)
	require.NoError(t, err)
	require.NoError(t, nodeController.Start(emptyClusterStore{Store: nodeStore}, clients))
	t.Cleanup(func() { require.NoError(t, nodeController.Stop()) })

	return &testNode{
		node:       cluster.NewTestNode(t, nodeStore, nodeController, clients),
		store:      nodeStore,
		controller: nodeController,
		client:     clients,
		mux:        mux,
	}
}

// bootstrap makes the node the leader of a main cluster of its own.
func (n *testNode) bootstrap(t *testing.T) {
	t.Helper()
	require.NoError(t, n.store.Bootstrap(&state.Node{Id: n.store.ID(), Addr: n.store.Addr()}))
	_, err := n.store.WaitForLeader(10 * time.Second)
	require.NoError(t, err)
	require.Eventually(t, n.store.IsLeader, 10*time.Second, 10*time.Millisecond)
}

// setServingNode records in the cluster state the node which serves the
// partition, its address and the role it has in the partition.
func (n *testNode) setServingNode(t *testing.T, addr string, role proto.Role) {
	t.Helper()
	require.NoError(t, n.store.WriteNodeChange(&proto.NodeChange{
		NodeId:   new(servingNode),
		Addr:     &addr,
		Suffrage: proto.RaftSuffrage_RAFT_SUFFRAGE_VOTER.Enum(),
		State:    proto.NodeState_NODE_STATE_STARTED.Enum(),
		Role:     proto.Role_ROLE_TYPE_FOLLOWER.Enum(),
	}))
	require.NoError(t, n.store.WritePartitionChange(&proto.NodePartitionChange{
		NodeId:      new(servingNode),
		PartitionId: new(partitionID),
		State:       proto.NodePartitionState_NODE_PARTITION_STATE_INITIALIZED.Enum(),
		Role:        role.Enum(),
	}))
}

// startClusterServer serves the cluster RPCs of the node, which hosts no
// partition, and returns their address.
func (n *testNode) startClusterServer(t *testing.T) string {
	t.Helper()
	jobManager := jobmanager.New(t.Context(), n.store, n.client, n.node, n.node)
	clusterServer := server.New(network.NewZenBpmClusterListener(n.mux), n.store, n.controller, jobManager, n.client)
	require.NoError(t, clusterServer.Open())
	t.Cleanup(func() { require.NoError(t, clusterServer.Close()) })
	return n.store.Addr()
}

// startRestServer serves the public REST API of the node and returns its URL.
func (n *testNode) startRestServer(t *testing.T) string {
	t.Helper()
	_, err := setupMetrics()
	require.NoError(t, err)
	conf := config.Config{HttpServer: config.HttpServer{Addr: "127.0.0.1:0", MaxRequestBodyBytes: 1 << 20}}
	restServer := rest.NewServer(n.node, conf, buildinfo.Info{})
	listener := restServer.Start()
	require.NotNil(t, listener)
	t.Cleanup(func() { restServer.Stop(context.Background()) })
	return "http://" + listener.Addr().String()
}

// emptyClusterStore is the store of a node, whose cluster state stays empty.
type emptyClusterStore struct{ *store.Store }

func (emptyClusterStore) ClusterState() state.Cluster { return state.Cluster{} }

// operation is a request of the business API.
type operation struct {
	id          string
	method      string
	path        string
	contentType string
	body        []byte
}

func (op operation) send(t *testing.T, baseURL string) (int, []byte) {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), op.method, baseURL+op.path, bytes.NewReader(op.body))
	require.NoError(t, err)
	if op.contentType != "" {
		request.Header.Set("Content-Type", op.contentType)
	}
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer func() { require.NoError(t, response.Body.Close()) }()
	var body bytes.Buffer
	_, err = body.ReadFrom(response.Body)
	require.NoError(t, err)
	return response.StatusCode, body.Bytes()
}

// businessOperations are the requests the examples of the OpenAPI spec make,
// their keys being of the partition, one for every operation but those which
// address a node instead of a partition.
func businessOperations(t *testing.T) []operation {
	t.Helper()
	spec, err := public.GetSpec()
	require.NoError(t, err)
	var operations []operation
	for path, item := range spec.Paths.Map() {
		if strings.HasPrefix(path, "/tests/") {
			continue
		}
		for method, specified := range item.Operations() {
			require.NotNil(t, specified.Responses.Status(http.StatusServiceUnavailable), "%s does not document its 503", specified.OperationID)
			op := operation{id: specified.OperationID, method: method, path: "/v1" + path}
			for _, parameter := range specified.Parameters {
				if parameter.Value.In == openapi3.ParameterInPath {
					op.path = strings.ReplaceAll(op.path, "{"+parameter.Value.Name+"}", pathExample(t, parameter.Value))
				}
			}
			if specified.RequestBody != nil {
				op.contentType, op.body = exampleBody(t, specified.OperationID, specified.RequestBody.Value)
			}
			operations = append(operations, op)
		}
	}
	require.NotEmpty(t, operations)
	return operations
}

func pathExample(t *testing.T, parameter *openapi3.Parameter) string {
	t.Helper()
	if parameter.Schema.Value.Type.Is(openapi3.TypeInteger) {
		return strconv.FormatInt(keyInPartition(), 10)
	}
	return "example"
}

// exampleKey matches the entity keys the examples of the spec use.
var exampleKey = regexp.MustCompile(`\b45035996273\d{5}\b`)

func exampleBody(t *testing.T, operationID string, body *openapi3.RequestBody) (string, []byte) {
	t.Helper()
	// the operation ids are those of the spec the generated server embeds,
	// which start with a capital whatever openapi/api.yaml spells
	models := map[string]string{
		"CreateProcessDefinition":     "../../pkg/bpmn/test-cases/simple_task.bpmn",
		"CreateDmnResourceDefinition": "../../pkg/dmn/test-data/bulk-evaluation-test/can-autoliquidate-rule.dmn",
	}
	// the operations whose body the spec gives no example of
	examples := map[string]any{
		"CreateProcessInstance":          map[string]any{"processDefinitionKey": keyInPartition()},
		"ModifyProcessInstance":          map[string]any{"processInstanceKey": keyInPartition()},
		"StartProcessInstanceOnElements": map[string]any{"processDefinitionKey": keyInPartition(), "startingElementIds": []string{"task"}},
	}
	for contentType, media := range body.Content {
		if model, ok := models[operationID]; ok {
			content, err := os.ReadFile(model)
			require.NoError(t, err)
			return contentType, content
		}
		example := examples[operationID]
		if example == nil {
			example = media.Example
		}
		// of several named examples the first by name, so that every run
		// sends the same body
		if names := slices.Sorted(maps.Keys(media.Examples)); len(names) > 0 {
			example = media.Examples[names[0]].Value.Value
		}
		if example == nil {
			example = map[string]any{}
		}
		content, err := json.Marshal(example)
		require.NoError(t, err)
		return contentType, exampleKey.ReplaceAll(content, []byte(strconv.FormatInt(keyInPartition(), 10)))
	}
	t.Fatalf("%s documents no content of its body", operationID)
	return "", nil
}

// keyInPartition is a key of the partition, in the layout of the keys the
// engine generates.
func keyInPartition() int64 {
	return int64(partitionID)<<zenflake.StepBits | 7
}

// closedAddress is an address nothing listens on.
func closedAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, listener.Close())
	return listener.Addr().String()
}
