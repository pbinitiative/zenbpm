package client

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/pbinitiative/zenbpm/internal/cluster/network"
	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"go.opentelemetry.io/otel"
	otelpropagation "go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	oteltracing "google.golang.org/grpc/experimental/opentelemetry"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/stats/opentelemetry"
)

type clientData struct {
	conn *grpc.ClientConn
	c    proto.ZenServiceClient
}

type ClientManager struct {
	// mu is a mutext for protecting activeClients
	mu            sync.RWMutex
	activeClients map[string]clientData

	store ClientStore
}

// ClientStore is the part of the cluster store a ClientManager routes by.
type ClientStore interface {
	LeaderWithID() (string, string)
	PartitionLeaderWithID(partition uint32) (string, string)
	// PartitionAbsent reports whether the cluster does not have the partition
	// and is not going to form it (see state.Cluster.PartitionAbsent).
	PartitionAbsent(partition uint32) bool
}

func NewClientManager(store ClientStore) *ClientManager {
	return &ClientManager{
		activeClients: map[string]clientData{},
		store:         store,
		mu:            sync.RWMutex{},
	}
}

func (c *ClientManager) Close() error {
	var joinErr error
	for _, cd := range c.activeClients {
		err := cd.conn.Close()
		if err != nil {
			joinErr = errors.Join(joinErr, fmt.Errorf("failed to close client %s: %w", cd.conn.Target(), err))
		}
	}
	return joinErr
}

func (c *ClientManager) ClusterLeader() (proto.ZenServiceClient, error) {
	leaderAddr, _ := c.store.LeaderWithID()
	var err error
	if leaderAddr == "" {
		return nil, fmt.Errorf("failed to get leader address for cluster client: no leader available")
	}
	c.mu.RLock()
	client, ok := c.activeClients[leaderAddr]
	c.mu.RUnlock()
	if !ok {
		return c.newClient(leaderAddr)
	}
	return client.c, err
}

func (c *ClientManager) PartitionLeader(partition uint32) (proto.ZenServiceClient, error) {
	client, _, err := c.PartitionLeaderWithID(partition)
	return client, err
}

// PartitionLeaderWithID returns a client for the leader of the partition and
// the leader's node id. A partition without a known leader is an error, which
// wraps zenerr.ErrPartitionAbsent when the cluster does not have the partition
// and is not going to form it; otherwise the partition has no leader at the
// moment, which is zenerr.Unavailable.
func (c *ClientManager) PartitionLeaderWithID(partition uint32) (proto.ZenServiceClient, string, error) {
	leaderAddr, nodeId := c.store.PartitionLeaderWithID(partition)
	var err error
	if leaderAddr == "" {
		if c.store.PartitionAbsent(partition) {
			return nil, "", fmt.Errorf("failed to get leader address for cluster client: %w: partition %d", zenerr.ErrPartitionAbsent, partition)
		}
		return nil, "", zenerr.Unavailable(fmt.Errorf("failed to get leader address for cluster client: partition %d has no leader available", partition))
	}
	c.mu.RLock()
	client, ok := c.activeClients[leaderAddr]
	c.mu.RUnlock()
	if !ok {
		client, err := c.newClient(leaderAddr)
		return client, nodeId, err
	}
	return client.c, nodeId, err
}

func (c *ClientManager) For(targetAddr string) (proto.ZenServiceClient, error) {
	c.mu.RLock()
	client, ok := c.activeClients[targetAddr]
	c.mu.RUnlock()
	if !ok {
		return c.newClient(targetAddr)
	}
	return client.c, nil
}

func (c *ClientManager) newClient(nodeAddr string) (proto.ZenServiceClient, error) {
	dialer := network.NewZenBpmClusterDialer()

	textMapPropagator := otelpropagation.TraceContext{}
	otelOpts := opentelemetry.DialOption(opentelemetry.Options{
		MetricsOptions: opentelemetry.MetricsOptions{MeterProvider: otel.GetMeterProvider()},
		TraceOptions:   oteltracing.TraceOptions{TracerProvider: otel.GetTracerProvider(), TextMapPropagator: textMapPropagator},
	})

	grpcClient, err := grpc.NewClient(nodeAddr,
		grpc.WithContextDialer(func(ctx context.Context, s string) (net.Conn, error) {
			return dialer.DialGRPC(s)
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                10 * time.Second,
			Timeout:             2 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		otelOpts,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create new GRPC client: %w", err)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.activeClients[nodeAddr] = clientData{
		conn: grpcClient,
		c:    proto.NewZenServiceClient(grpcClient),
	}
	return c.activeClients[nodeAddr].c, nil
}
