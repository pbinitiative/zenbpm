package controller

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	bpmnruntime "github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/script"
	"github.com/pbinitiative/zenbpm/pkg/script/feel"
	"github.com/pbinitiative/zenbpm/pkg/script/js"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/pbinitiative/zenbpm/internal/cluster/client"
	"github.com/pbinitiative/zenbpm/internal/cluster/command/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/partition"
	"github.com/pbinitiative/zenbpm/internal/cluster/state"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/internal/config"
	"github.com/pbinitiative/zenbpm/internal/errortracking"
	"github.com/pbinitiative/zenbpm/internal/safego"
	"github.com/pbinitiative/zenbpm/internal/sql"
	"github.com/pbinitiative/zenbpm/pkg/bpmn"
	rstore "github.com/rqlite/rqlite/v10/store"
	"github.com/rqlite/rqlite/v10/tcp"
)

type Controller struct {
	// partitions contains a map of partition nodes on this zen node
	// one zen node will be always working with maximum of one partition node per partition
	partitions   map[uint32]*partition.ZenPartitionNode
	partitionsMu sync.RWMutex
	// quiesced records, per locally hosted partition, the restore token for
	// which the engine has been stopped completely (guarded by partitionsMu)
	quiesced map[uint32]partition.RestoreToken
	// maintenanceMu serializes entering and leaving restore maintenance.
	// Cluster state change notifications run concurrently, and the decision
	// whether the cluster is gated is re-read under this mutex, so an older
	// notification can never undo the fence a newer one installed.
	maintenanceMu     sync.Mutex
	store             ControlledStore
	client            *client.ClientManager
	Config            config.Cluster
	persistenceConfig config.Persistence
	// jobRetryLimits are handed to every engine the controller creates.
	jobRetryLimits          bpmn.JobRetryLimits
	cdcConfig               config.CDC
	mux                     *tcp.Mux
	logger                  hclog.Logger
	clusterChangesMu        sync.RWMutex
	handleClusterChanges    bool
	clusterStateChangeHooks []func(context.Context)
	shutdownCh              chan struct{}
	shutdownOnce            sync.Once
	backgroundWg            sync.WaitGroup
	partitionOps            sync.Map
	retryMu                 sync.Mutex
	retryStopped            bool
	retryScheduled          map[uint32]bool
	retryAttempts           map[uint32]uint
	// announceRetryScheduled and announceAttempts pace the retries of a
	// failed protocol version announcement (see scheduleProtocolVersionRetry)
	announceRetryScheduled bool
	announceAttempts       uint
	initializationFailures map[uint32]uint
	initializationCauses   map[uint32]error // what the latest failed initialization of a partition failed with, guarded by retryMu
	givenUpReported        map[uint32]bool  // partitions whose ERROR was reported to error tracking, guarded by retryMu
	lifecycleCtx           context.Context
	lifecycleCancel        context.CancelFunc
	// registrationMu guards the tracking of this node's own entry in the
	// cluster state (see observeRegistration)
	registrationMu sync.Mutex
	// everRegistered is set once the node was listed in the cluster state
	everRegistered bool
	// unregisteredSince is when the current absence from the cluster state
	// was first observed, zero while the node is listed
	unregisteredSince time.Time
	// registrationReported is set once the current absence was logged as a
	// warning or an error
	registrationReported bool
	// registrationGracePeriod is how long a starting node may stay unlisted
	// before the absence is reported (see registrationGracePeriod())
	registrationGracePeriod time.Duration
	// registrationNow and registrationAfter measure the grace period
	// (time.Now and time.After, replaced in tests)
	registrationNow   func() time.Time
	registrationAfter func(time.Duration) <-chan time.Time
}

const (
	defaultRetryDelay         = 5 * time.Second
	maxRetryDelay             = 15 * time.Minute
	maxInitializationAttempts = 8
	// registrationMargin is the time the cluster leader gets to record a
	// node that joined, on top of what the startup of the node waits for
	registrationMargin = 30 * time.Second
)

// registrationGracePeriod bounds the expected wait of a starting node for its
// entry in the cluster state by what its startup itself waits for: the longest
// the configured raft join (every attempt calling each join address) and the
// bootstrap of a new cluster can take, then the wait for the raft log to be
// applied, plus registrationMargin for the leader to record the node. The wait
// for the log matters most to a node restarting with existing raft state,
// which neither joins nor bootstraps: an entry of its own that is in the log
// and not in a snapshot shows only once the cluster has a leader again, as
// after a cold restart of the whole cluster.
func registrationGracePeriod(raftConf config.ClusterRaft) time.Duration {
	joining := raftConf.JoinBudget() + raftConf.BootstrapExpectTimeout
	return joining + config.StartupApplyTimeout + registrationMargin
}

// Option configures a Controller.
type Option func(*Controller)

// WithJobRetryLimits sets the retry limits of the engines the controller creates.
func WithJobRetryLimits(limits bpmn.JobRetryLimits) Option {
	return func(c *Controller) {
		c.jobRetryLimits = limits
	}
}

func NewController(mux *tcp.Mux, conf config.Cluster, opts ...Option) (*Controller, error) {
	if conf.PartitionRetryDelay <= 0 {
		conf.PartitionRetryDelay = defaultRetryDelay
	}
	lifecycleCtx, lifecycleCancel := context.WithCancel(context.Background())
	c := Controller{
		Config:                  conf,
		mux:                     mux,
		partitions:              make(map[uint32]*partition.ZenPartitionNode),
		quiesced:                make(map[uint32]partition.RestoreToken),
		logger:                  hclog.Default().Named("zen-controller"),
		partitionsMu:            sync.RWMutex{},
		clusterStateChangeHooks: []func(context.Context){},
		shutdownCh:              make(chan struct{}),
		retryScheduled:          make(map[uint32]bool),
		retryAttempts:           make(map[uint32]uint),
		initializationFailures:  make(map[uint32]uint),
		initializationCauses:    make(map[uint32]error),
		givenUpReported:         make(map[uint32]bool),
		lifecycleCtx:            lifecycleCtx,
		lifecycleCancel:         lifecycleCancel,
		jobRetryLimits:          bpmn.DefaultJobRetryLimits(),
		registrationGracePeriod: registrationGracePeriod(conf.Raft),
		registrationNow:         time.Now,
		registrationAfter:       time.After,
	}
	for _, opt := range opts {
		opt(&c)
	}
	return &c, nil
}

type ControlledStore interface {
	ID() string
	Addr() string
	IsLeader() bool
	Role() proto.Role
	ClusterState() state.Cluster
	WritePartitionChange(change *proto.NodePartitionChange) error
}

// Start will start a controller instance on a given store
func (c *Controller) Start(s ControlledStore, clientMgr *client.ClientManager) error {
	c.store = s
	c.client = clientMgr
	persistenceConfig := c.Config.Persistence

	if c.Config.Persistence.RqLite == nil {
		defaultConfig := partition.GetRqLiteDefaultConfig(c.store.ID(), c.store.Addr(), c.store.ID(), c.Config.Raft.JoinAddresses, c.Config.Raft.BootstrapExpect)
		persistenceConfig.RqLite = &defaultConfig
	}
	if err := c.Config.ValidateCDC(); err != nil {
		return fmt.Errorf("failed to start controller, CDC output validation failed: %w", err)
	}
	cdcConfig := config.CDC{}
	if c.Config.CDC.Enabled {
		cdcConfig = c.Config.CDC
	}
	err := persistenceConfig.RqLite.Validate()
	if err != nil {
		return fmt.Errorf("failed to start controller, rqLite config validation failed: %w", err)
	}
	if cdcConfig.Output != "" && persistenceConfig.RqLite.RaftNonVoter {
		return errors.New("failed to start controller, rqLite config validation failed: CDC cannot be enabled on non-voting nodes")
	}
	c.persistenceConfig = persistenceConfig
	c.cdcConfig = cdcConfig
	c.clusterChangesMu.Lock()
	c.handleClusterChanges = true
	c.clusterChangesMu.Unlock()
	// TODO: start engines for assigned partitions
	c.ClusterStateChangeNotification(c.lifecycleCtx)
	return nil
}

// ClusterStateChangeNotification is called in a goroutine from FSM when changes are applied to the state
func (c *Controller) ClusterStateChangeNotification(ctx context.Context) {
	// Synchronize notifications with Stop so shutdown can wait for in-flight
	// notifications and prevent a later one from starting another partition.
	c.clusterChangesMu.RLock()
	defer c.clusterChangesMu.RUnlock()

	if !c.handleClusterChanges {
		return
	}
	c.logger.Debug("Received cluster state change notification")
	if c.store.IsLeader() {
		c.performLeaderOperations(ctx)
	}
	c.performMemberOperations(ctx)
	for _, hook := range c.clusterStateChangeHooks {
		hook(ctx)
	}
}

func (c *Controller) AddClusterStateChangeHook(f func(context.Context)) {
	c.clusterStateChangeHooks = append(c.clusterStateChangeHooks, f)
}

func (c *Controller) performLeaderOperations(ctx context.Context) {
	if ctx.Err() != nil {
		c.logger.Debug("Skipping leader operation checks due to expired context")
		return
	}
	c.logger.Debug("Performing leader operations")
	cs := c.store.ClusterState()

	// verify that the partition count in the cluster is same as desired one.
	// if its not the leader starts to create partitions one by one (each new partition needs to report its leader into the state)
	currentPartitionCount := len(cs.Partitions)
	if int(cs.Config.DesiredPartitions) > currentPartitionCount {
		c.assignNewPartition(ctx, currentPartitionCount+1)
	}
	// check if there is node with no partitions and if there is assign it to partition with least nodes // TODO
	cs = c.store.ClusterState()
	for _, node := range cs.Nodes {
		if len(node.Partitions) == 0 {
			c.assignPartition(ctx, 1, node.Id)
		}
	}
	// TODO:
	// if node is leader he needs to:
	//  - verify that the partitions are spread across the cluster in the desired manner (we dont have spread logic yet)
}

// announceProtocolVersion tells the cluster leader which protocol version this
// binary implements when the cluster state does not record it yet: after the
// node joined or came back (a shutdown clears the recorded version), and after
// the state was replaced by a snapshot taken by a binary that did not know the
// field. The leader commits commands of a protocol version only once every
// member announced it (see state.CurrentProtocolVersion). A failed
// announcement is retried on the next cluster state change; until it lands,
// such commands are refused, not lost.
func (c *Controller) announceProtocolVersion(currentNode state.Node) {
	if currentNode.ProtocolVersion >= state.CurrentProtocolVersion || c.lifecycleCtx.Err() != nil {
		return
	}
	if currentNode.State == state.NodeStateShutdown {
		// the cluster holds this node for gone (its heartbeat failed); an
		// announcement would be dropped until the leader records it as
		// started again, which is a state change of its own
		return
	}
	if err := c.sendProtocolVersion(); err != nil {
		c.logger.Warn("Failed to announce the protocol version to the cluster leader; retrying", "protocolVersion", state.CurrentProtocolVersion, "err", err)
		c.scheduleProtocolVersionRetry()
		return
	}
	c.retryMu.Lock()
	c.announceAttempts = 0
	c.retryMu.Unlock()
	c.logger.Info("Announced the protocol version to the cluster leader", "protocolVersion", state.CurrentProtocolVersion)
}

func (c *Controller) sendProtocolVersion() error {
	leaderClient, err := c.client.ClusterLeader()
	if err != nil {
		return fmt.Errorf("failed to get cluster leader client: %w", err)
	}
	ctxClient, cancel := context.WithTimeout(c.lifecycleCtx, 5*time.Second)
	defer cancel()
	_, err = leaderClient.NodeCommand(ctxClient, &proto.Command{
		Type: proto.Command_TYPE_NODE_CHANGE.Enum(),
		Request: &proto.Command_NodeChange{NodeChange: &proto.NodeChange{
			NodeId: new(c.store.ID()), ProtocolVersion: new(state.CurrentProtocolVersion),
		}},
	})
	return err
}

// scheduleProtocolVersionRetry re-runs the cluster state handling, and with it
// the announcement, after a backoff: a failed announcement must not wait for
// an unrelated state change, which an idle cluster may never produce, since
// the leader refuses commands of the announced version until it lands. One
// retry is pending at a time; it is dropped when the controller stops.
func (c *Controller) scheduleProtocolVersionRetry() {
	c.retryMu.Lock()
	if c.retryStopped || c.lifecycleCtx.Err() != nil || c.announceRetryScheduled {
		c.retryMu.Unlock()
		return
	}
	c.announceRetryScheduled = true
	c.announceAttempts++
	delay := c.Config.PartitionRetryDelay
	for i := uint(1); i < c.announceAttempts && delay < maxRetryDelay; i++ {
		delay = min(delay*2, maxRetryDelay)
	}
	c.backgroundWg.Add(1)
	c.retryMu.Unlock()

	safego.Go("protocol-version-announcement-retry", c.logger, func() {
		defer c.backgroundWg.Done()
		retryTimer := time.NewTimer(delay)
		defer retryTimer.Stop()
		select {
		case <-retryTimer.C:
		case <-c.shutdownCh:
			return
		}
		c.retryMu.Lock()
		c.announceRetryScheduled = false
		c.retryMu.Unlock()
		c.ClusterStateChangeNotification(c.lifecycleCtx)
	})
}

// assignPartition will send a message to store that indicates that a node should start the joining process into a partition cluster
func (c *Controller) assignPartition(ctx context.Context, partitionId uint32, nodeId string) {
	if ctx.Err() != nil {
		c.logger.Debug("Skipping assigning of a partition due to expired context")
		return
	}
	c.logger.Info(fmt.Sprintf("Assigning partition %d to %s", partitionId, nodeId))
	err := c.store.WritePartitionChange(&proto.NodePartitionChange{
		NodeId:      new(nodeId),
		PartitionId: new(partitionId),
		State:       proto.NodePartitionState_NODE_PARTITION_STATE_JOINING.Enum(),
		Role:        proto.Role_ROLE_TYPE_UNKNOWN.Enum(),
	})
	if err != nil {
		c.logger.Error(fmt.Sprintf("failed to assignPartition: %s", err))
	}
	if c.logger.IsDebug() {
		c.logger.Debug(fmt.Sprintf("Assigned partition %d to %s", partitionId, nodeId))
	}
}

// assignNewPartition will send a message to store that indicates that a node should start the joining process into a partition cluster
func (c *Controller) assignNewPartition(ctx context.Context, newPartitionId int) {
	cs := c.store.ClusterState()
	c.logger.Debug(fmt.Sprintf("%+v", cs))
	partitionCandidate, err := cs.GetLeastStressedNode()
	if err != nil {
		// we have empty nodes
		return
	}

	// check if partition is not in the process of being created on one of the nodes
	if cs.AnyNodeHasPartition(newPartitionId) {
		c.logger.Debug(fmt.Sprintf("Partition %d already assigned skipping assignment.", newPartitionId))
		return
	}

	if ctx.Err() != nil {
		c.logger.Debug("Skipping assigning of a new partition due to expired context")
		return
	}
	c.assignPartition(ctx, uint32(newPartitionId), partitionCandidate.Id)
}

func (c *Controller) performMemberOperations(ctx context.Context) {
	if ctx.Err() != nil {
		c.logger.Debug("Skipping member operation checks due to expired context")
		return
	}
	c.syncRestoreMaintenance()
	currentNode, registered := c.checkRegistration()
	if !registered {
		return
	}
	c.announceProtocolVersion(currentNode)
	for partitionId, partition := range currentNode.Partitions {
		partitionOp := c.partitionOperationMutex(partitionId)
		partitionOp.Lock()
		c.logger.Debug(fmt.Sprintf("Handling partition %d state %s", partitionId, partition.State))
		// Unlocks are deferred inside closures: handlers run from safego
		// goroutines that recover panics, so a plain Unlock after the call
		// would be skipped on panic and leave the mutex locked forever.
		switch partition.State {
		case state.NodePartitionStateError:
			c.handlePartitionStateError(partitionId)
		case state.NodePartitionStateJoining:
			c.handlePartitionStateJoining(ctx, partitionId)
		case state.NodePartitionStateInitializing:
			c.partitionsMu.RLock()
			_, running := c.partitions[partitionId]
			c.partitionsMu.RUnlock()
			if running {
				c.handlePartitionStateInitializing(partitionId)
			} else {
				// partition node is not running locally (node restart or a failed
				// start), the join has to be performed again
				c.handlePartitionStateJoining(ctx, partitionId)
			}
		case state.NodePartitionStateInitialized:
			c.handlePartitionStateInitialized(ctx, partitionId)
		case state.NodePartitionStateLeaving:
			c.handlePartitionStateLeaving(ctx, partitionId)
		default:
			c.logger.Error("encountered unexpected partition state, skipping partition",
				"partitionId", partitionId, "state", partition.State)
		}
		partitionOp.Unlock()
	}
	// TODO:
	// regardless of the leader/follower status node needs to:
	//  - check its state in partitions to:
	//    - see if it has newly assigned partition that it needs to join
	//    - see if it has lost some assigned partition that it needs to leave
	//  - check if it is leader of any partition that does not have engine running yet and start it
	//  - check if it lost its leadership of any partition and needs to stop the engine (this should be preceded by previous error logs from the engine not being able to store changes)
}

// checkRegistration looks this node up in the cluster state and tracks the
// result (see observeRegistration). Notifications run concurrently, so the
// state is read under registrationMu: whichever check observes last has read
// a cluster state at least as new as any earlier one, and a stale snapshot
// without the node can never be taken for a loss of the registration a newer
// snapshot already showed.
func (c *Controller) checkRegistration() (state.Node, bool) {
	c.registrationMu.Lock()
	defer c.registrationMu.Unlock()
	node, err := c.store.ClusterState().GetNode(c.store.ID())
	c.observeRegistration(err == nil)
	return node, err == nil
}

// observeRegistration tracks whether this node is listed in the cluster state
// and logs an absence at the level it deserves. A node that has not been
// listed yet is still registering: the cluster leader records it once it
// joined the cluster, and the controller sees cluster state changes before
// that, so the absence is expected and only reported (as a warning) if it
// outlasts registrationGracePeriod. The FSM never removes a node, so a node
// missing after it was listed means the cluster state was replaced without
// it, which is reported as an error right away. Each absence is reported
// once; a node listed again after a reported absence says so.
// The caller must hold registrationMu.
func (c *Controller) observeRegistration(registered bool) {
	nodeID := c.store.ID()
	if registered {
		if c.registrationReported {
			c.logger.Info("Node is registered in the cluster state", "nodeId", nodeID)
		}
		c.everRegistered = true
		c.unregisteredSince = time.Time{}
		c.registrationReported = false
		return
	}
	now := c.registrationNow()
	if c.unregisteredSince.IsZero() {
		c.unregisteredSince = now
		if c.everRegistered {
			c.registrationReported = true
			c.logger.Error("Node is no longer registered in the cluster state; partition operations are suspended until it is listed again", "nodeId", nodeID)
			return
		}
		// an idle cluster may not change its state again, so the absence is
		// checked once more when the grace period ends
		c.scheduleRegistrationCheck()
	}
	waited := now.Sub(c.unregisteredSince)
	if !c.registrationReported && waited >= c.registrationGracePeriod {
		c.registrationReported = true
		c.logger.Warn("Node is still not registered in the cluster state; partition operations wait for its registration", "nodeId", nodeID, "waited", waited.Round(time.Second))
		return
	}
	c.logger.Debug("Node is not registered in the cluster state; skipping member operations", "nodeId", nodeID, "waited", waited.Round(time.Millisecond))
}

// scheduleRegistrationCheck re-checks the registration of this node once the
// grace period of a starting node ended, so that a registration that never
// lands is reported even when no further cluster state change arrives.
func (c *Controller) scheduleRegistrationCheck() {
	c.retryMu.Lock()
	if c.retryStopped || c.lifecycleCtx.Err() != nil {
		c.retryMu.Unlock()
		return
	}
	c.backgroundWg.Add(1)
	c.retryMu.Unlock()
	graceEnd := c.registrationAfter(c.registrationGracePeriod)
	safego.Go("node-registration-check", c.logger, func() {
		defer c.backgroundWg.Done()
		select {
		case <-graceEnd:
		case <-c.shutdownCh:
			return
		}
		c.checkRegistration()
	})
}

// syncRestoreMaintenance brings the locally hosted partitions in line with the
// restore gate: maintenance is entered while a restore holds the cluster and
// left once it does not. Maintenance stops engines and fences writes, but
// partition stores keep being opened and rejoined by the state handlers: a
// node restarted mid-restore must come back with its partitions fenced, not
// without them.
//
// Notifications are dispatched concurrently and an older one may run after a
// newer one. The gate is therefore re-read under maintenanceMu, right before
// the transition: whichever notification transitions last has read a cluster
// state at least as new as any earlier transition did, so the partitions
// always end up matching the newest state observed.
func (c *Controller) syncRestoreMaintenance() {
	c.maintenanceMu.Lock()
	defer c.maintenanceMu.Unlock()
	cs := c.store.ClusterState()
	if cs.RestoreInProgress() {
		c.enterRestoreMaintenance(cs.Restore)
	} else {
		c.leaveRestoreMaintenance(cs.Restore)
	}
}

// enterRestoreMaintenance puts every locally hosted partition into maintenance
// mode for the given restore operation: the partition database only accepts
// writes carrying the operation's token (entering the fence waits for admitted
// writes to finish) and the execution engine is stopped. The partition is
// recorded as quiesced only after Stop returned, so a maintenance barrier
// never acknowledges a partition whose engine is still shutting down.
// Re-entering with a newer operation replaces the fence token, which fences
// out the previous coordinator. Lifecycle handling of the same partition is
// serialized through its operation mutex.
func (c *Controller) enterRestoreMaintenance(op state.RestoreOperation) {
	token := partition.RestoreToken{OperationID: op.ID, Epoch: op.Epoch}
	for id, pn := range c.GetPartitions() {
		c.quiescePartition(id, pn, token)
	}
}

func (c *Controller) quiescePartition(id uint32, pn *partition.ZenPartitionNode, token partition.RestoreToken) {
	partitionOp := c.partitionOperationMutex(id)
	partitionOp.Lock()
	defer partitionOp.Unlock()
	c.quiescePartitionLocked(id, pn, token)
}

// quiescePartitionLocked is quiescePartition for callers that already hold the
// partition's operation mutex (the partition state handlers).
func (c *Controller) quiescePartitionLocked(id uint32, pn *partition.ZenPartitionNode, token partition.RestoreToken) {
	c.partitionsMu.RLock()
	alreadyQuiesced := c.quiesced[id] == token
	c.partitionsMu.RUnlock()
	if alreadyQuiesced {
		return
	}
	pn.DB.EnterRestoreFence(token)
	c.partitionsMu.Lock()
	engine := pn.Engine
	pn.Engine = nil
	c.partitionsMu.Unlock()
	if engine != nil {
		engine.Stop()
		c.logger.Info("Stopped engine while cluster restore is in progress", "partitionId", id, "restore", token.String())
	}
	c.partitionsMu.Lock()
	c.quiesced[id] = token
	c.partitionsMu.Unlock()
}

// leaveRestoreMaintenance lifts the write fence of every locally hosted
// partition; engines are restarted by the regular partition state handling.
// Like entering, it is ordered against the partition state handlers (which
// fence a partition they open while the gate holds) through the partition's
// operation mutex.
func (c *Controller) leaveRestoreMaintenance(restore state.RestoreOperation) {
	generation := partition.RestoreToken{OperationID: restore.ID, Epoch: restore.Epoch}
	for id, pn := range c.GetPartitions() {
		c.unfencePartition(id, pn, generation)
	}
}

func (c *Controller) unfencePartition(id uint32, pn *partition.ZenPartitionNode, generation partition.RestoreToken) {
	partitionOp := c.partitionOperationMutex(id)
	partitionOp.Lock()
	defer partitionOp.Unlock()
	// Keep the generation and the decision to lift the gate in the same snapshot.
	pn.DB.LeaveRestoreFence(generation)
	c.partitionsMu.Lock()
	delete(c.quiesced, id)
	c.partitionsMu.Unlock()
}

// restoreGate returns the restore token when the cluster is currently gated.
func (c *Controller) restoreGate() (partition.RestoreToken, bool) {
	cs := c.store.ClusterState()
	if !cs.RestoreInProgress() {
		return partition.RestoreToken{}, false
	}
	return partition.RestoreToken{OperationID: cs.Restore.ID, Epoch: cs.Restore.Epoch}, true
}

// PartitionMaintenanceStatus reports the maintenance state of a locally hosted
// partition for the given restore token.
func (c *Controller) PartitionMaintenanceStatus(ctx context.Context, partitionID uint32, token partition.RestoreToken) partition.MaintenanceStatus {
	c.partitionsMu.RLock()
	pn, ok := c.partitions[partitionID]
	var engineRunning, quiesced bool
	if ok {
		engineRunning = pn.Engine != nil
		quiesced = c.quiesced[partitionID] == token
	}
	c.partitionsMu.RUnlock()
	if !ok {
		return partition.MaintenanceStatus{}
	}
	fence, fenced := pn.DB.RestoreFence()
	return partition.MaintenanceStatus{
		Hosted:        true,
		Leader:        pn.IsLeader(ctx),
		EngineRunning: engineRunning,
		Quiesced:      quiesced,
		Fenced:        fenced && fence == token,
		Initialized:   localPartitionInitialized(c.store.ClusterState(), c.store.ID(), partitionID),
	}
}

func (c *Controller) handlePartitionStateJoining(ctx context.Context, partitionID uint32) {
	if ctx.Err() != nil {
		c.logger.Debug("Skipping handlePartitionStateJoining due to expired context")
		return
	}
	// check if partition is already assigned and skip
	if node, err := c.store.ClusterState().GetNode(c.store.ID()); err == nil {
		if partition, ok := node.Partitions[partitionID]; ok {
			// if we dont have running partition node we need to initialize it again
			c.partitionsMu.RLock()
			_, runningOk := c.partitions[partitionID]
			c.partitionsMu.RUnlock()
			if runningOk && (partition.State == state.NodePartitionStateInitializing ||
				partition.State == state.NodePartitionStateInitialized) {
				return
			}
		}
	}
	// change the state
	if err := c.reportPartitionState(partitionID, proto.NodePartitionState_NODE_PARTITION_STATE_INITIALIZING, proto.Role_ROLE_TYPE_UNKNOWN); err != nil {
		c.logger.Warn(fmt.Sprintf("Failed to change partition %d node state to INITIALIZING: %s", partitionID, err))
		c.schedulePartitionRetry(partitionID, "partition-initializing-state-retry")
		return
	}
	// The partition node may already be running while local state still reads
	// JOINING: the INITIALIZING write is applied on the cluster leader first and
	// only later replicated into this node's FSM (the write above re-sends it in
	// case it was lost). Never start a second instance — the duplicate mux
	// listener registration panics mid-handler, which used to leak a locked
	// partitionsMu and deadlock all partition handling on this node.
	c.partitionsMu.RLock()
	_, alreadyRunning := c.partitions[partitionID]
	c.partitionsMu.RUnlock()
	if alreadyRunning {
		return
	}
	partitionConf := c.persistenceConfig
	rqLiteConf := *partitionConf.RqLite
	partitionConf.RqLite = &rqLiteConf
	partitionConf.RqLite.NodeID = fmt.Sprintf("zen-%s-partition-%d", c.store.ID(), partitionID)
	partitionConf.RqLite.DataPath = filepath.Join(c.Config.Raft.Dir, fmt.Sprintf("partition-%d", partitionID))
	partitionNode, err := partition.StartZenPartitionNode(c.lifecycleCtx, c.mux, partitionConf, c.cdcConfig, c.client, partitionID, partition.PartitionChangesCallbacks{
		AddNewNode: func(s raft.Server) error {
			return c.partitionAddNewNode(s, partitionID)
		},
		ShutdownNode: func(s raft.ServerID) error {
			return c.partitionShutdownNode(s, partitionID)
		},
		LeaderChange: func(s raft.ServerID) error {
			return c.partitionLeaderChange(s, partitionID)
		},
		RemoveNode: func(id string) error {
			return c.partitionRemoveNode(id, partitionID)
		},
		ResumeNode: func(id string) error {
			return c.partitionResumeNode(id, partitionID)
		},
	},
		c.store.ClusterState,
	)
	if err != nil {
		c.logger.Error(fmt.Sprintf("Failed to start partition %d node: %s", partitionID, err))
		c.schedulePartitionRetry(partitionID, "partition-join-retry")
		return
	}
	c.partitionsMu.Lock()
	c.partitions[partitionID] = partitionNode
	c.partitionsMu.Unlock()
	if token, gated := c.restoreGate(); gated {
		// opened while a restore holds the cluster: fenced from the start
		c.quiescePartitionLocked(partitionID, partitionNode, token)
	}

	c.handlePartitionStateInitializing(partitionID)
}

func (c *Controller) handlePartitionStateInitializing(partitionID uint32) {
	if c.lifecycleCtx.Err() != nil {
		return
	}
	c.partitionsMu.RLock()
	partitionNode, ok := c.partitions[partitionID]
	c.partitionsMu.RUnlock()
	if !ok {
		c.schedulePartitionRetry(partitionID, "partition-join-retry")
		return
	}
	_, err := c.waitForPartitionLeader(c.lifecycleCtx, partitionNode, time.Minute)
	if errors.Is(err, rstore.ErrWaitForLeaderTimeout) {
		c.logger.Info(fmt.Sprintf("Timeout waiting for leader of partition %d.", partitionID))
		c.schedulePartitionRetry(partitionID, "partition-leader-retry")
		return
	}
	if err != nil {
		c.logger.Debug(fmt.Sprintf("Stopped waiting for leader of partition %d: %s", partitionID, err))
		return
	}
	if c.lifecycleCtx.Err() != nil {
		c.logger.Debug(fmt.Sprintf("Skipping handlePartitionStateInitializing due to expired context: %s", c.lifecycleCtx.Err()))
		return
	}

	isLeader := partitionNode.IsLeader(c.lifecycleCtx)
	if token, gated := c.restoreGate(); gated {
		// While a restore holds the cluster the partition store is open and
		// fenced, but no engine may run. The state is still reported so the
		// restore coordinator can find the partition leader.
		c.quiescePartitionLocked(partitionID, partitionNode, token)
		role := proto.Role_ROLE_TYPE_FOLLOWER
		if isLeader {
			role = proto.Role_ROLE_TYPE_LEADER
		}
		if err := c.reportPartitionState(partitionID, proto.NodePartitionState_NODE_PARTITION_STATE_INITIALIZED, role); err != nil {
			c.logger.Warn(fmt.Sprintf("Failed to update state of the fenced partition to INITIALIZED %d: %s", partitionID, err))
			c.schedulePartitionRetry(partitionID, "partition-initialized-state-retry")
		}
		return
	}
	if partitionNode.FeelRuntime == nil && isLeader {
		c.partitionsMu.Lock()
		partitionNode.FeelRuntime = feel.NewFeelinRuntime(c.Config.Script.Feel.MaxVmPoolSize, c.Config.Script.Feel.MinVmPoolSize)
		c.partitionsMu.Unlock()
	}

	if partitionNode.JsRuntime == nil && isLeader {
		c.partitionsMu.Lock()
		partitionNode.JsRuntime = js.NewJsRuntime(c.Config.Script.Js.MaxVmPoolSize, c.Config.Script.Js.MinVmPoolSize)
		c.partitionsMu.Unlock()
	}

	if isLeader && partitionNode.Engine == nil {
		if err := c.startPartitionEngine(c.lifecycleCtx, partitionID, partitionNode); err != nil {
			c.logger.Error(fmt.Sprintf("Failed to initialize engine for partition %d, keeping partition in state %s", partitionID, state.NodePartitionStateInitializing), "err", err)
			c.recordInitializationFailure(partitionID, proto.Role_ROLE_TYPE_LEADER, err)
			return
		}
	}
	if currentIsLeader := partitionNode.IsLeader(c.lifecycleCtx); currentIsLeader != isLeader {
		if !currentIsLeader {
			c.partitionsMu.Lock()
			engine := partitionNode.Engine
			partitionNode.Engine = nil
			c.partitionsMu.Unlock()
			if engine != nil {
				engine.Stop()
			}
		}
		c.schedulePartitionRetry(partitionID, "partition-role-change-retry")
		return
	}
	if !isLeader && !partitionLeaderInitialized(c.store.ClusterState(), partitionID) {
		c.schedulePartitionPoll(partitionID, "partition-leader-initialization-poll")
		return
	}
	if !isLeader {
		ready, schemaErr := partitionNode.DB.SchemaReady(c.lifecycleCtx)
		if schemaErr != nil || !ready {
			c.logger.Debug("Follower schema is not ready", "partitionId", partitionID, "err", schemaErr)
			c.schedulePartitionPoll(partitionID, "partition-follower-schema-poll")
			return
		}
	}
	role := proto.Role_ROLE_TYPE_FOLLOWER
	if isLeader {
		role = proto.Role_ROLE_TYPE_LEADER
	}
	if err := c.reportPartitionState(partitionID, proto.NodePartitionState_NODE_PARTITION_STATE_INITIALIZED, role); err != nil {
		c.logger.Warn(fmt.Sprintf("Failed to update state of the partition to INITIALIZED %d: %s", partitionID, err))
		c.schedulePartitionRetry(partitionID, "partition-initialized-state-retry")
		return
	}
	c.resetPartitionRetry(partitionID)
}

func (c *Controller) handlePartitionStateError(partitionID uint32) {
	c.retryMu.Lock()
	failures := c.initializationFailures[partitionID]
	c.retryMu.Unlock()
	if failures >= maxInitializationAttempts {
		// this process gave the partition up, which is reported where the
		// state is found recorded as well: the write of the state may have
		// been committed and only its acknowledgement lost
		c.reportGivenUp(partitionID)
		return
	}
	if failures > 0 {
		// the state was read before this process began to initialize the
		// partition again, which it is still doing
		return
	}
	if err := c.reportPartitionState(partitionID, proto.NodePartitionState_NODE_PARTITION_STATE_INITIALIZING, proto.Role_ROLE_TYPE_UNKNOWN); err != nil {
		c.logger.Warn("Failed to retry errored partition after restart", "partitionId", partitionID, "err", err)
		c.schedulePartitionRetry(partitionID, "partition-error-recovery-retry")
	}
}

func (c *Controller) handlePartitionStateInitialized(ctx context.Context, partitionID uint32) {
	c.partitionsMu.RLock()
	partitionNode, ok := c.partitions[partitionID]
	c.partitionsMu.RUnlock()
	if !ok {
		// we restarted the node and it needs to re-initialize its partition state
		c.handlePartitionStateJoining(ctx, partitionID)
		return
	}
	if _, gated := c.restoreGate(); gated {
		// engines stay stopped until the restore lifts the gate
		return
	}
	isLeader := partitionNode.IsLeader(ctx)
	if !isLeader && partitionNode.Engine != nil {
		c.partitionsMu.Lock()
		engine := partitionNode.Engine
		partitionNode.Engine = nil
		c.partitionsMu.Unlock()
		engine.Stop()
		c.logger.Info("Stopped engine after partition leadership loss", "partitionId", partitionID)
		return
	}
	if isLeader && partitionNode.Engine == nil {
		if err := c.reportPartitionState(partitionID, proto.NodePartitionState_NODE_PARTITION_STATE_INITIALIZING, proto.Role_ROLE_TYPE_LEADER); err != nil {
			c.logger.Warn("Failed to reinitialize newly elected partition leader", "partitionId", partitionID, "err", err)
			c.schedulePartitionRetry(partitionID, "partition-leader-engine-retry")
		}
	}
}

// startPartitionEngine runs the database schema migrations and starts the BPMN
// engine for the partition. The partition must not be reported as INITIALIZED
// (and the node must not report readiness) until this completes successfully.
func (c *Controller) startPartitionEngine(ctx context.Context, partitionID uint32, partitionNode *partition.ZenPartitionNode) error {
	engine, err := c.createEngine(ctx, partitionNode.DB, partitionNode.FeelRuntime, partitionNode.JsRuntime)
	if err != nil {
		return fmt.Errorf("failed to create engine for partition %d: %w", partitionID, err)
	}
	if err := engine.Start(ctx); err != nil {
		engine.Stop()
		return fmt.Errorf("failed to start engine for partition %d: %w", partitionID, err)
	}
	c.partitionsMu.Lock()
	partitionNode.Engine = engine
	c.partitionsMu.Unlock()
	c.logger.Info(fmt.Sprintf("Started engine for partition %d", partitionID))
	return nil
}

func partitionLeaderInitialized(clusterState state.Cluster, partitionID uint32) bool {
	return clusterState.PartitionLeaderInitialized(partitionID)
}

func (c *Controller) schedulePartitionRetry(partitionID uint32, name string) {
	c.schedulePartitionRetryAfter(partitionID, name, true)
}

// schedulePartitionPoll retries a healthy wait condition at a fixed cadence.
// Waiting for the leader to initialize or for replicated schema state to arrive
// must not push a follower into the exponential failure backoff.
func (c *Controller) schedulePartitionPoll(partitionID uint32, name string) {
	c.schedulePartitionRetryAfter(partitionID, name, false)
}

func (c *Controller) schedulePartitionRetryAfter(partitionID uint32, name string, backoff bool) {
	c.retryMu.Lock()
	if c.retryStopped || c.lifecycleCtx.Err() != nil || c.retryScheduled[partitionID] {
		c.retryMu.Unlock()
		return
	}
	c.retryScheduled[partitionID] = true
	delay := c.Config.PartitionRetryDelay
	if backoff {
		c.retryAttempts[partitionID]++
		attempt := c.retryAttempts[partitionID]
		for i := uint(1); i < attempt && delay < maxRetryDelay; i++ {
			delay *= 2
			if delay > maxRetryDelay {
				delay = maxRetryDelay
			}
		}
	} else {
		delete(c.retryAttempts, partitionID)
	}
	c.backgroundWg.Add(1)
	c.retryMu.Unlock()

	safego.Go(name, c.logger, func() {
		defer c.backgroundWg.Done()
		retryTimer := time.NewTimer(delay)
		defer retryTimer.Stop()
		select {
		case <-retryTimer.C:
		case <-c.shutdownCh:
			return
		}
		c.retryMu.Lock()
		c.retryScheduled[partitionID] = false
		c.retryMu.Unlock()
		c.ClusterStateChangeNotification(c.lifecycleCtx)
	})
}

func (c *Controller) resetPartitionRetry(partitionID uint32) {
	c.retryMu.Lock()
	delete(c.retryAttempts, partitionID)
	delete(c.initializationFailures, partitionID)
	delete(c.initializationCauses, partitionID)
	delete(c.givenUpReported, partitionID)
	c.retryMu.Unlock()
}

// recordInitializationFailure counts a failed initialization of the partition,
// cause being what failed, and retries it. After maxInitializationAttempts the
// partition is given up as ERROR until the node is restarted. Requests which
// need it are answered as unavailable all the while, a condition the API calls
// a passing one and does not report, so that this one does not pass by itself
// is reported (see reportGivenUp): only when the state is recorded, as a
// partition whose ERROR could not be recorded is initialized again and may yet
// succeed.
func (c *Controller) recordInitializationFailure(partitionID uint32, role proto.Role, cause error) {
	c.retryMu.Lock()
	c.initializationFailures[partitionID]++
	failures := c.initializationFailures[partitionID]
	c.initializationCauses[partitionID] = cause
	c.retryMu.Unlock()
	if failures < maxInitializationAttempts {
		c.schedulePartitionRetry(partitionID, "partition-initializing-retry")
		return
	}
	if err := c.reportPartitionState(partitionID, proto.NodePartitionState_NODE_PARTITION_STATE_ERROR, role); err != nil {
		// the state may be recorded all the same: the pass which then finds
		// it reports the partition (see handlePartitionStateError)
		c.logger.Warn("Failed to mark persistently broken partition as ERROR", "partitionId", partitionID, "err", err)
		c.schedulePartitionRetry(partitionID, "partition-error-state-retry")
		return
	}
	c.reportGivenUp(partitionID)
}

// reportGivenUp reports to error tracking, once, that this process gave the
// partition up as ERROR. It is called when the state is known to be recorded:
// when its write is acknowledged, and when a pass finds it after this process
// wrote it, as a write can be committed without its acknowledgement arriving.
func (c *Controller) reportGivenUp(partitionID uint32) {
	c.retryMu.Lock()
	reported := c.givenUpReported[partitionID]
	c.givenUpReported[partitionID] = true
	failures := c.initializationFailures[partitionID]
	cause := c.initializationCauses[partitionID]
	c.retryMu.Unlock()
	if reported {
		return
	}
	errortracking.CaptureUnexpected(c.lifecycleCtx, "", fmt.Errorf(
		"partition %d failed to initialize %d times and stays in state ERROR until the node is restarted: %w", partitionID, failures, cause))
}

func (c *Controller) partitionOperationMutex(partitionID uint32) *sync.Mutex {
	mutex, _ := c.partitionOps.LoadOrStore(partitionID, &sync.Mutex{})
	return mutex.(*sync.Mutex)
}

func (c *Controller) reportPartitionState(partitionID uint32, partitionState proto.NodePartitionState, role proto.Role) error {
	leaderClient, err := c.client.ClusterLeader()
	if err != nil {
		return fmt.Errorf("failed to get cluster leader client: %w", err)
	}
	ctxClient, cancel := context.WithTimeout(c.lifecycleCtx, 5*time.Second)
	defer cancel()
	_, err = leaderClient.NodeCommand(ctxClient, &proto.Command{
		Type: proto.Command_TYPE_NODE_PARTITION_CHANGE.Enum(),
		Request: &proto.Command_NodePartitionChange{NodePartitionChange: &proto.NodePartitionChange{
			NodeId: new(c.store.ID()), PartitionId: new(partitionID), State: partitionState.Enum(), Role: role.Enum(),
		}},
	})
	if err != nil {
		return fmt.Errorf("failed to report partition state: %w", err)
	}
	return nil
}

func (c *Controller) waitForPartitionLeader(ctx context.Context, partitionNode *partition.ZenPartitionNode, timeout time.Duration) (string, error) {
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return "", rstore.ErrWaitForLeaderTimeout
		}
		wait := min(remaining, time.Second)
		leaderID, err := partitionNode.WaitForLeader(wait)
		if err == nil {
			return leaderID, nil
		}
		if !errors.Is(err, rstore.ErrWaitForLeaderTimeout) {
			return "", err
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-c.lifecycleCtx.Done():
			return "", c.lifecycleCtx.Err()
		default:
		}
	}
}

func (c *Controller) createEngine(ctx context.Context, db *partition.DB, feelRuntime script.FeelRuntime, jsRuntime script.JsRuntime) (*bpmn.Engine, error) {
	err := db.RunMigrations(ctx)
	if err != nil {
		c.logger.Error("Failed to execute migrations", "err", err)
		return nil, err
	}

	// The recovery filter runs once per eligible definition during engine
	// start. ClusterState deep-copies the replicated state on every call, so
	// take one snapshot at first use: cheaper, and every definition in the
	// pass is routed against the same partition set.
	clusterState := sync.OnceValue(c.store.ClusterState)
	// definitions deleted while another node led the partition are still in
	// the copies this node cached while it led before
	db.ForgetCachedProcessDefinitions()
	c.logger.Info(fmt.Sprintf("Engine created for partition %d", db.Partition))
	return new(bpmn.NewEngine(
		bpmn.EngineWithStorageAndFeel(db, feelRuntime),
		bpmn.EngineWithJs(jsRuntime),
		bpmn.EngineWithMaxProcessInstanceNestingDepth(c.Config.Engine.MaxProcessInstanceNestingDepth),
		bpmn.EngineWithMaxProcessInstanceFlowNodeCount(c.Config.Engine.MaxProcessInstanceFlowNodeCount),
		bpmn.EngineWithReconciliation(
			time.Duration(c.Config.Engine.ReconciliationIntervalSeconds)*time.Second,
			time.Duration(c.Config.Engine.ReconciliationGracePeriodSeconds)*time.Second,
			c.Config.Engine.ReconciliationBatchSize,
			!c.Config.Engine.ReconciliationScanDisabled,
		),
		bpmn.EngineWithJobRetryLimits(c.jobRetryLimits),
		bpmn.EngineWithTestMode(c.Config.Engine.TestMode),
		bpmn.EngineWithDefinitionSubscriptionRecoveryFilter(func(definition bpmnruntime.ProcessDefinition) bool {
			return db.Partition == clusterState().DefinitionSubscriptionPartition(definition.BpmnProcessId)
		}),
	)), nil
}

// JobRetryLimits turns the jobs section of the configuration into the retry
// limits of an engine. Fields left at their zero value, as in a configuration
// built in code, take their defaults, the way the job manager's limits do.
func JobRetryLimits(jobs config.Jobs) (bpmn.JobRetryLimits, error) {
	jobs = jobs.WithDefaults()
	if err := jobs.Validate(); err != nil {
		return bpmn.JobRetryLimits{}, err
	}
	defaultBackoff, err := jobs.DefaultRetryBackoffPolicy()
	if err != nil {
		return bpmn.JobRetryLimits{}, err
	}
	maxBackoff, err := jobs.MaxRetryBackoffDuration()
	if err != nil {
		return bpmn.JobRetryLimits{}, err
	}
	return bpmn.JobRetryLimits{
		DefaultRetries:      jobs.DefaultRetries,
		MaxRetries:          jobs.MaxRetries,
		DefaultRetryBackoff: defaultBackoff,
		MaxRetryBackoff:     maxBackoff,
	}, nil
}

func (c *Controller) handlePartitionStateLeaving(ctx context.Context, partitionId uint32) {
	c.partitionsMu.Lock()
	toLeave, ok := c.partitions[partitionId]
	if ok {
		delete(c.partitions, partitionId)
	}
	c.partitionsMu.Unlock()
	if !ok {
		c.logger.Warn(fmt.Sprintf("Failed to find partition to leave: %d", partitionId))
		return
	}
	if err := toLeave.Stop(); err != nil {
		c.logger.Warn(fmt.Sprintf("Failed to stop partition %d: %s", partitionId, err))
	}
	// TODO: verify that partition leader removes the node from the state after it gets removed from the cluster
}

func parsePartitionServerID(serverID raft.ServerID) (nodeID string, partitionID uint32, err error) {
	s := string(serverID)
	const prefix = "zen-"
	const sep = "-partition-"

	if !strings.HasPrefix(s, prefix) {
		return "", 0, fmt.Errorf("invalid partition server ID %q: missing %q prefix", s, prefix)
	}

	sepIdx := strings.LastIndex(s, sep)
	if sepIdx < 0 {
		return "", 0, fmt.Errorf("invalid partition server ID %q: missing %q separator", s, sep)
	}

	nodeID = s[len(prefix):sepIdx]
	if nodeID == "" {
		return "", 0, fmt.Errorf("invalid partition server ID %q: empty node ID", s)
	}

	partNum, err := strconv.ParseUint(s[sepIdx+len(sep):], 10, 32)
	if err != nil {
		return "", 0, fmt.Errorf("invalid partition server ID %q: %w", s, err)
	}

	return nodeID, uint32(partNum), nil
}

func (c *Controller) partitionResumeNode(id string, partitionId uint32) error {
	nodeId, _, err := parsePartitionServerID(raft.ServerID(id))
	if err != nil {
		c.logger.Warn(fmt.Sprintf("partition %d: resume-node observation had unparseable server ID %q: %s", partitionId, id, err))
		return nil
	}
	c.logger.Info(fmt.Sprintf("Partition %d: node %s resumed", partitionId, nodeId))
	// TODO(phase 4): re-mark node partition as active after heartbeat resumed.
	return nil
}

func (c *Controller) partitionRemoveNode(id string, partitionId uint32) error {
	nodeId, _, err := parsePartitionServerID(raft.ServerID(id))
	if err != nil {
		c.logger.Warn(fmt.Sprintf("partition %d: remove-node observation had unparseable server ID %q: %s", partitionId, id, err))
		return nil
	}
	c.logger.Info(fmt.Sprintf("Partition %d: node %s removed (reap timeout)", partitionId, nodeId))
	// TODO(phase 4): write NodePartitionChange{State=LEAVING} to base cluster leader.
	return nil
}

func (c *Controller) partitionLeaderChange(s raft.ServerID, partitionId uint32) error {
	// Raft emits a leader observation with an empty ID when the partition
	// becomes leaderless. There is nothing to resolve or report in that case.
	if s == "" {
		c.logger.Debug("Partition is currently leaderless", "partitionId", partitionId)
		return nil
	}
	var nodeID string
	for id := range c.store.ClusterState().Nodes {
		if fmt.Sprintf("zen-%s-partition-%d", id, partitionId) == string(s) {
			nodeID = id
			break
		}
	}
	if nodeID == "" {
		return fmt.Errorf("failed to resolve partition node %q in cluster state", s)
	}
	if nodeID != c.store.ID() {
		return nil
	}
	err := c.reportPartitionState(partitionId, proto.NodePartitionState_NODE_PARTITION_STATE_INITIALIZING, proto.Role_ROLE_TYPE_LEADER)
	if err != nil {
		c.schedulePartitionRetry(partitionId, "partition-leader-change-retry")
		return fmt.Errorf("failed to publish new leader of partition %d: %w", partitionId, err)
	}
	return nil
}

func (c *Controller) partitionShutdownNode(s raft.ServerID, partitionId uint32) error {
	nodeId, _, err := parsePartitionServerID(s)
	if err != nil {
		c.logger.Warn(fmt.Sprintf("partition %d: shutdown-node observation had unparseable server ID %q: %s", partitionId, s, err))
		return nil
	}
	c.logger.Info(fmt.Sprintf("Partition %d: node %s shutdown detected", partitionId, nodeId))
	// TODO(phase 4): mark partition slot as unavailable, trigger reassignment if quorum affected.
	return nil
}

func (c *Controller) partitionAddNewNode(s raft.Server, partitionId uint32) error {
	nodeId, _, err := parsePartitionServerID(s.ID)
	if err != nil {
		// Log and continue — the observer goroutine discards errors and there's no upstream retry path.
		c.logger.Warn(fmt.Sprintf("partition %d: add-node observation had unparseable server ID %q: %s", partitionId, s.ID, err))
		return nil
	}
	c.logger.Info(fmt.Sprintf("Partition %d: node %s joined", partitionId, nodeId))
	// TODO(phase 4): propagate NodePartitionChange{State=JOINING} to base cluster leader.
	return nil
}

// GetPartitions returns a snapshot of partition nodes hosted on this zen node.
func (c *Controller) GetPartitions() map[uint32]*partition.ZenPartitionNode {
	c.partitionsMu.RLock()
	defer c.partitionsMu.RUnlock()
	out := make(map[uint32]*partition.ZenPartitionNode, len(c.partitions))
	for id, p := range c.partitions {
		out[id] = p
	}
	return out
}

func (c *Controller) Stop() error {
	c.lifecycleCancel()
	c.shutdownOnce.Do(func() {
		close(c.shutdownCh)
	})
	// The store keeps dispatching cluster state change notifications until it is
	// closed. Wait for any in-flight notification and prevent subsequent ones
	// from starting another partition after the map has been drained.
	c.clusterChangesMu.Lock()
	c.handleClusterChanges = false

	// Take the partitions out of the map under the lock and stop them outside of
	// both controller locks. The handlers can no longer find them and partition
	// Stop is idempotent.
	c.partitionsMu.Lock()
	partitions := make([]*partition.ZenPartitionNode, 0, len(c.partitions))
	for partitionID, partitionNode := range c.partitions {
		partitions = append(partitions, partitionNode)
		delete(c.partitions, partitionID)
	}
	c.partitionsMu.Unlock()
	c.clusterChangesMu.Unlock()

	// Retry registration checks retryStopped and increments the WaitGroup while
	// holding retryMu. Setting the flag under the same mutex ensures no Add can
	// race with Wait, including retries requested by partition observers.
	c.retryMu.Lock()
	c.retryStopped = true
	c.retryMu.Unlock()
	c.backgroundWg.Wait()

	var joinErr error
	for _, partitionNode := range partitions {
		err := partitionNode.Stop()
		if err != nil {
			joinErr = errors.Join(joinErr, fmt.Errorf("failed to stop partition %d: %w", partitionNode.PartitionId, err))
		}
	}
	return joinErr
}

// NotifyShutdown notifies the cluster leader / store that the node is shutting down
func (c *Controller) NotifyShutdown() error {
	// TODO: call zen cluster api on a leader to notify about node shutdown
	return nil
}

func (c *Controller) IsPartitionLeader(ctx context.Context, partition uint32) bool {
	c.partitionsMu.RLock()
	defer c.partitionsMu.RUnlock()
	p, ok := c.partitions[partition]
	if !ok {
		return false
	}
	return p.IsLeader(ctx)
}

func (c *Controller) IsAnyPartitionLeader(ctx context.Context) bool {
	c.partitionsMu.RLock()
	defer c.partitionsMu.RUnlock()
	for _, partitionNode := range c.partitions {
		if partitionNode.IsLeader(ctx) {
			return true
		}
	}
	return false
}

func (c *Controller) PartitionEngine(ctx context.Context, partition uint32) *bpmn.Engine {
	c.partitionsMu.RLock()
	defer c.partitionsMu.RUnlock()
	partitionNode, ok := c.partitions[partition]
	if !ok || !partitionNode.IsLeader(ctx) || !localPartitionInitialized(c.store.ClusterState(), c.store.ID(), partition) {
		return nil
	}
	return partitionNode.Engine
}

func (c *Controller) Engines(ctx context.Context) map[uint32]*bpmn.Engine {
	c.partitionsMu.RLock()
	defer c.partitionsMu.RUnlock()
	res := make(map[uint32]*bpmn.Engine, 0)
	clusterState := c.store.ClusterState()
	for partition, partitionNode := range c.partitions {
		if partitionNode.Engine != nil && partitionNode.IsLeader(ctx) && localPartitionInitialized(clusterState, c.store.ID(), partition) {
			res[partition] = partitionNode.Engine
		}
	}
	return res
}

func (c *Controller) AllPartitionLeaderDBs(ctx context.Context) []*partition.DB {
	c.partitionsMu.RLock()
	defer c.partitionsMu.RUnlock()
	clusterState := c.store.ClusterState()
	leaderQueries := make([]*partition.DB, 0)
	for partitionID, partitionNode := range c.partitions {
		if !partitionNode.IsLeader(ctx) || !localPartitionInitialized(clusterState, c.store.ID(), partitionID) {
			continue
		}
		leaderQueries = append(leaderQueries, partitionNode.DB)
	}
	return leaderQueries
}

// PartitionQueries returns the queries of the partition, nil unless this node
// hosts it and completed its initialization.
func (c *Controller) PartitionQueries(ctx context.Context, partitionId uint32) *sql.Queries {
	partitionNode := c.InitializedPartition(ctx, partitionId)
	if partitionNode == nil {
		return nil
	}
	return partitionNode.DB.Queries
}

// InitializedPartition returns the partition, nil unless this node hosts it
// and completed its initialization. Before that its database may lack the
// schema or data, so that what it answers means nothing.
func (c *Controller) InitializedPartition(_ context.Context, partitionId uint32) *partition.ZenPartitionNode {
	c.partitionsMu.RLock()
	defer c.partitionsMu.RUnlock()
	partitionNode, ok := c.partitions[partitionId]
	if !ok || !localPartitionInitialized(c.store.ClusterState(), c.store.ID(), partitionId) {
		return nil
	}
	return partitionNode
}

func (c *Controller) GetPartition(ctx context.Context, partitionId uint32) *partition.ZenPartitionNode {
	c.partitionsMu.RLock()
	defer c.partitionsMu.RUnlock()
	partitionNode := c.partitions[partitionId]
	return partitionNode
}

// GetReadOnlyDB returns a database object preferably on partition where node is a follower
// mostly used for resources spread across all partitions. A node which
// initialized none of its partitions yet is zenerr.Unavailable.
func (c *Controller) GetReadOnlyDB(ctx context.Context) (*partition.DB, error) {
	c.partitionsMu.RLock()
	defer c.partitionsMu.RUnlock()
	clusterState := c.store.ClusterState()
	for partitionID, node := range c.partitions {
		if localPartitionInitialized(clusterState, c.store.ID(), partitionID) && !node.IsLeader(ctx) {
			return node.DB, nil
		}
	}
	for partitionID, node := range c.partitions {
		if localPartitionInitialized(clusterState, c.store.ID(), partitionID) {
			return node.DB, nil
		}
	}
	return nil, zenerr.Unavailable(fmt.Errorf("no partition available to get read only database"))
}

func localPartitionInitialized(clusterState state.Cluster, nodeID string, partitionID uint32) bool {
	node, err := clusterState.GetNode(nodeID)
	if err != nil {
		return false
	}
	partitionState, ok := node.Partitions[partitionID]
	return ok && partitionState.State == state.NodePartitionStateInitialized
}
