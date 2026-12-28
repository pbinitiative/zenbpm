package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/bwmarrin/snowflake"
	"github.com/hashicorp/go-hclog"
	"github.com/pbinitiative/zenbpm/internal/cluster/client"
	"github.com/pbinitiative/zenbpm/internal/cluster/controller"
	"github.com/pbinitiative/zenbpm/internal/cluster/store"
	"github.com/stretchr/testify/require"
)

// NewTestNode assembles a node of parts which were not started as a cluster,
// so that the node stays in the state the parts are in.
func NewTestNode(t *testing.T, store *store.Store, controller *controller.Controller, client *client.ClientManager) *ZenNode {
	t.Helper()
	idGen, err := snowflake.NewNode(0)
	require.NoError(t, err)
	return &ZenNode{
		ctx:        context.Background(),
		store:      store,
		controller: controller,
		client:     client,
		logger:     hclog.NewNullLogger(),
		idGen:      idGen,
	}
}

// SetTestMode is what cluster.engine.testMode does to a started node.
func SetTestMode(node *ZenNode) {
	node.testMode = true
}

// ShortenDeployRetries makes deployments of the test give up soon.
func ShortenDeployRetries(t *testing.T) {
	t.Helper()
	window, interval := deployRetryFor, deployRetryInterval
	deployRetryFor, deployRetryInterval = 100*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { deployRetryFor, deployRetryInterval = window, interval })
}
