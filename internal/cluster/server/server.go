// Package server implements the cluster-facing Zen BPM service.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net"
	"net/http"
	_ "net/http/pprof"
	"strings"
	"time"

	"github.com/pbinitiative/zenbpm/internal/appcontext"
	"github.com/pbinitiative/zenbpm/internal/cluster/backup"
	"github.com/pbinitiative/zenbpm/internal/cluster/client"
	protoc "github.com/pbinitiative/zenbpm/internal/cluster/command/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/jobmanager"
	"github.com/pbinitiative/zenbpm/internal/cluster/partition"
	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/state"
	"github.com/pbinitiative/zenbpm/internal/cluster/types"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	grpcrecovery "github.com/pbinitiative/zenbpm/internal/grpc/interceptor/recovery"
	"github.com/pbinitiative/zenbpm/internal/log"
	"github.com/pbinitiative/zenbpm/internal/safego"
	"github.com/pbinitiative/zenbpm/internal/sql"
	"github.com/pbinitiative/zenbpm/pkg/bpmn"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	pkgdmn "github.com/pbinitiative/zenbpm/pkg/dmn"
	"github.com/pbinitiative/zenbpm/pkg/dmn/model/dmn"
	"github.com/pbinitiative/zenbpm/pkg/ptr"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/validation"
	"github.com/pbinitiative/zenbpm/pkg/zenflake"
	"go.opentelemetry.io/otel"
	otelpropagation "go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	oteltracing "google.golang.org/grpc/experimental/opentelemetry"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/stats/opentelemetry"
	"google.golang.org/grpc/status"
)

// Server provides information about the node and cluster.
type Server struct {
	proto.UnimplementedZenServiceServer
	ln         net.Listener // Incoming connections to the service
	addr       net.Addr     // Address on which this service is listening
	store      StoreService
	controller ControllerService
	jobManager *jobmanager.JobManager
	client     *client.ClientManager
	cpuProfile CpuProfile
	// restoreTimeouts bounds restores driven through the ClusterRestore RPC
	restoreTimeouts backup.RestoreTimeouts
	// restoreLimits bounds restore inputs received by this node
	restoreLimits backup.RestoreLimits
	// restoreSpoolDir is where backups and restores spool partition images;
	// empty selects the operating system's temporary directory
	restoreSpoolDir string
}

type CpuProfile struct {
	Running bool
	Server  *http.Server
}

type StoreService interface {
	NodeID() string
	Notify(nr *proto.NotifyRequest) error
	Join(jr *proto.JoinRequest) error
	WriteNodeChange(change *protoc.NodeChange) error
	ClusterState() state.Cluster
	WritePartitionChange(change *protoc.NodePartitionChange) error
	WriteRestoreChange(ctx context.Context, change *protoc.RestoreOperationChange) (state.RestoreOperation, error)
	WriteProcessDefinitionAllocation(ctx context.Context, allocation *protoc.ProcessDefinitionAllocation) (state.ProcessDefinitionAllocation, bool, error)
}

type ControllerService interface {
	PartitionEngine(ctx context.Context, partitionId uint32) *bpmn.Engine
	Engines(ctx context.Context) map[uint32]*bpmn.Engine
	PartitionQueries(ctx context.Context, partitionId uint32) *sql.Queries
	GetPartition(ctx context.Context, partitionId uint32) *partition.ZenPartitionNode
	PartitionMaintenanceStatus(ctx context.Context, partitionId uint32, token partition.RestoreToken) partition.MaintenanceStatus
}

// ServerOption configures optional server behaviour.
type ServerOption func(*Server)

// WithRestoreTimeouts bounds the phases of a restore driven through the
// ClusterRestore RPC.
func WithRestoreTimeouts(timeouts backup.RestoreTimeouts) ServerOption {
	return func(s *Server) {
		s.restoreTimeouts = timeouts
	}
}

// WithRestoreLimits bounds the size of restore inputs this node accepts.
func WithRestoreLimits(limits backup.RestoreLimits) ServerOption {
	return func(s *Server) {
		s.restoreLimits = limits
	}
}

// WithRestoreSpoolDir sets the disk-backed directory backups and restores
// spool partition images in.
func WithRestoreSpoolDir(dir string) ServerOption {
	return func(s *Server) {
		s.restoreSpoolDir = dir
	}
}

// New returns a new instance of the zen cluster server
func New(ln net.Listener, store StoreService, controller ControllerService, jobManager *jobmanager.JobManager, clientMgr *client.ClientManager, opts ...ServerOption) *Server {
	s := &Server{
		ln:         ln,
		addr:       ln.Addr(),
		store:      store,
		controller: controller,
		jobManager: jobManager,
		client:     clientMgr,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

var _ proto.ZenServiceServer = &Server{}

// Open opens the Server.
func (s *Server) Open() error {
	textMapPropagator := otelpropagation.TraceContext{}
	so := opentelemetry.ServerOption(opentelemetry.Options{
		MetricsOptions: opentelemetry.MetricsOptions{MeterProvider: otel.GetMeterProvider()},
		TraceOptions:   oteltracing.TraceOptions{TracerProvider: otel.GetTracerProvider(), TextMapPropagator: textMapPropagator},
	})

	srv := grpc.NewServer(
		so,
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{
			MinTime:             5 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.ChainUnaryInterceptor(grpcrecovery.UnaryServerInterceptor()),
		grpc.ChainStreamInterceptor(grpcrecovery.StreamServerInterceptor()),
	)
	proto.RegisterZenServiceServer(srv, s)
	go func() {
		if err := srv.Serve(s.ln); err != nil && !isExpectedServeError(err) {
			log.Error("zen cluster service stopped serving: %s", err)
		}
	}()
	log.Info("zen cluster service listening on %s", s.addr)
	return nil
}

func isExpectedServeError(err error) bool {
	return errors.Is(err, net.ErrClosed) ||
		errors.Is(err, grpc.ErrServerStopped) ||
		err.Error() == "network connection closed"
}

// Close closes the Server.
func (s *Server) Close() error {
	return s.ln.Close()
}

func (s *Server) Notify(ctx context.Context, req *proto.NotifyRequest) (*proto.NotifyResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	err := s.store.Notify(req)
	if err != nil {
		return nil, fmt.Errorf("failed to notify store: %w", err)
	}
	return &proto.NotifyResponse{}, nil
}

func (s *Server) Join(ctx context.Context, req *proto.JoinRequest) (*proto.JoinResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	err := s.store.Join(req)
	if err != nil {
		return nil, fmt.Errorf("failed to notify store: %w", err)
	}
	return nil, nil
}

func (s *Server) NodeCommand(ctx context.Context, req *protoc.Command) (*proto.NodeCommandResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	switch req.GetType() {
	case protoc.Command_TYPE_NODE_CHANGE:
		err := s.store.WriteNodeChange(req.GetNodeChange())
		if err != nil {
			return nil, fmt.Errorf("failed to write node change to store: %w", err)
		}
		return &proto.NodeCommandResponse{
			Type: protoc.Command_TYPE_NODE_CHANGE.Enum(),
			Response: &proto.NodeCommandResponse_NodeChange{
				NodeChange: &proto.ClusterNodeChangeResponse{},
			},
		}, nil
	case protoc.Command_TYPE_NODE_PARTITION_CHANGE:
		err := s.store.WritePartitionChange(req.GetNodePartitionChange())
		if err != nil {
			return nil, fmt.Errorf("failed to write node change to store: %w", err)
		}
		return &proto.NodeCommandResponse{
			Type: protoc.Command_TYPE_NODE_PARTITION_CHANGE.Enum(),
			Response: &proto.NodeCommandResponse_NodePartitionChange{
				NodePartitionChange: &proto.ClusterNodePartitionChangeResponse{},
			},
		}, nil
	case protoc.Command_TYPE_NOOP:
		fallthrough
	case protoc.Command_TYPE_UNKNOWN:
		fallthrough
	default:
		return nil, fmt.Errorf("unexpected command type: %v", req.GetType())
	}
}

func (s *Server) ConfigurationUpdate(_ context.Context, _ *proto.ConfigurationUpdateRequest) (*proto.ConfigurationUpdateResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "ConfigurationUpdate is not implemented")
}

func (s *Server) AssignPartition(_ context.Context, _ *proto.AssignPartitionRequest) (*proto.AssignPartitionResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "AssignPartition is not implemented")
}
func (s *Server) UnassignPartition(_ context.Context, _ *proto.UnassignPartitionRequest) (*proto.UnassignPartitionResponse, error) {
	return nil, status.Errorf(codes.Unimplemented, "UnassignPartition is not implemented")
}
func (s *Server) PartitionNodeLeaderChange(ctx context.Context, req *proto.PartitionNodeLeaderChangeRequest) (*proto.PartitionNodeLeaderChangeResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	// A single partition change with the LEADER role is applied atomically by
	// the FSM: it records the new leader and demotes the previous one in the
	// same apply, so no reader ever observes a partition without a leader or
	// with two of them.
	err := s.store.WritePartitionChange(&protoc.NodePartitionChange{
		NodeId:      new(req.GetId()),
		PartitionId: new(req.GetPartition()),
		State:       protoc.NodePartitionState_NODE_PARTITION_STATE_INITIALIZED.Enum(),
		Role:        protoc.Role_ROLE_TYPE_LEADER.Enum(),
	})
	if err != nil {
		return nil, fmt.Errorf("failed to promote new partition leader %s: %w", req.GetId(), err)
	}

	return &proto.PartitionNodeLeaderChangeResponse{}, nil
}

func (s *Server) AddPartitionNode(ctx context.Context, req *proto.AddPartitionNodeRequest) (*proto.AddPartitionNodeResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	log.Info("AddPartitionNode RPC received (phase 1 no-op): node=%s partition=%d", req.GetId(), req.GetPartition())
	// TODO(phase 4): write NodePartitionChange{State=JOINING} via s.store.WritePartitionChange.
	return &proto.AddPartitionNodeResponse{}, nil
}

func (s *Server) RemovePartitionNode(ctx context.Context, req *proto.RemovePartitionNodeRequest) (*proto.RemovePartitionNodeResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	log.Info("RemovePartitionNode RPC received (phase 1 no-op): node=%s partition=%d", req.GetId(), req.GetPartition())
	// TODO(phase 4): write NodePartitionChange{State=LEAVING} via s.store.WritePartitionChange.
	return &proto.RemovePartitionNodeResponse{}, nil
}

func (s *Server) ResumePartitionNode(ctx context.Context, req *proto.ResumePartitionNodeRequest) (*proto.ResumePartitionNodeResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	log.Info("ResumePartitionNode RPC received (phase 1 no-op): node=%s partition=%d", req.GetId(), req.GetPartition())
	// TODO(phase 4): re-mark partition slot as active via s.store.WritePartitionChange.
	return &proto.ResumePartitionNodeResponse{}, nil
}

func (s *Server) ShutdownPartitionNode(ctx context.Context, req *proto.ShutdownPartitionNodeRequest) (*proto.ShutdownPartitionNodeResponse, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	log.Info("ShutdownPartitionNode RPC received (phase 1 no-op): node=%s partition=%d", req.GetId(), req.GetPartition())
	// TODO(phase 4.2): mark partitions as LEAVING, wait for handoff.
	return &proto.ShutdownPartitionNodeResponse{}, nil
}

func (s *Server) CompleteJob(ctx context.Context, req *proto.CompleteJobRequest) (*proto.CompleteJobResponse, error) {
	vars := map[string]any{}
	err := json.Unmarshal(req.Variables, &vars)
	if err != nil {
		zerr := zenerr.TechnicalError(fmt.Errorf("failed to unmarshal job input variables: %w", err))
		return &proto.CompleteJobResponse{Error: zerr.ToProtoError()}, nil
	}
	err = s.jobManager.CompleteJob(ctx, jobmanager.ClientID(req.GetClientId()), req.GetKey(), vars)
	if err != nil {
		return &proto.CompleteJobResponse{Error: jobRequestError(req.GetKey(), "complete", err).ToProtoError()}, nil
	}
	return &proto.CompleteJobResponse{}, nil
}

// ExtendJobLock moves the lock deadline of a job distributed by this leader.
// A refusal is reported both as a conflict error and as a typed refusal, so
// the caller can act on it without parsing the message. Only the leader of
// the job's partition holds its locks and the current copy of its jobs, so a
// node which does not lead the partition answers nothing about the lock: the
// caller's view of the leader is stale, a routing failure to retry against
// the current leader, not a defect.
func (s *Server) ExtendJobLock(ctx context.Context, req *proto.ExtendJobLockRequest) (*proto.ExtendJobLockResponse, error) {
	if !s.leadsPartitionOf(req.GetKey()) {
		zerr := zenerr.Unavailable(fmt.Errorf("cannot extend lock of job %d: this node does not lead its partition", req.GetKey()))
		return &proto.ExtendJobLockResponse{Error: zerr.ToProtoError(), Refusal: proto.LockRefusal_LOCK_REFUSAL_NONE.Enum()}, nil
	}
	lockUntil, err := s.jobManager.ExtendJobLock(ctx, jobmanager.ClientID(req.GetClientId()), req.GetKey(),
		jobmanager.DurationFromMillis(req.GetLockDurationMs()), req.DeliveryToken)
	if err != nil {
		refusal := proto.LockRefusal_LOCK_REFUSAL_NONE
		var zerr *zenerr.ZenError
		switch {
		case errors.Is(err, jobmanager.NodeIsNotALeader):
			zerr = zenerr.Unavailable(fmt.Errorf("cannot extend lock of job %d: this node does not lead its partition", req.GetKey()))
		case errors.Is(err, jobmanager.ErrLockNotHeld):
			refusal = proto.LockRefusal_LOCK_REFUSAL_NOT_HELD
			if s.jobIsUnknown(ctx, req.GetKey()) {
				zerr = zenerr.NotFound(fmt.Errorf("job %d not found", req.GetKey()))
			} else {
				zerr = zenerr.Conflict(fmt.Errorf("lock of job %d is not held: it lapsed, the job was completed or failed, or it was never delivered", req.GetKey()))
			}
		case errors.Is(err, jobmanager.ErrLockHeldByOtherClient):
			refusal = proto.LockRefusal_LOCK_REFUSAL_HELD_BY_OTHER_CLIENT
			zerr = zenerr.Conflict(fmt.Errorf("lock of job %d is held by another client", req.GetKey()))
		default:
			zerr = partition.Failure(fmt.Errorf("failed to extend lock of job %d: %w", req.GetKey(), err))
		}
		return &proto.ExtendJobLockResponse{Error: zerr.ToProtoError(), Refusal: refusal.Enum()}, nil
	}
	return &proto.ExtendJobLockResponse{LockUntil: new(lockUntil.UnixMilli())}, nil
}

// leadsPartitionOf reports whether the cluster state names this node the
// leader of the partition the key belongs to.
func (s *Server) leadsPartitionOf(jobKey int64) bool {
	_, leaderID := s.store.ClusterState().ActivePartitionLeader(zenflake.GetPartitionId(jobKey))
	return leaderID != "" && leaderID == s.store.NodeID()
}

// jobIsUnknown reports whether the partition this node leads has no job with
// the key. The leader's own database decides, a follower's copy may lag
// behind it and miss a job created a moment ago; the caller made sure this
// node leads the partition. A lookup which fails for another reason, or a
// partition without queries, is not an unknown job.
func (s *Server) jobIsUnknown(ctx context.Context, jobKey int64) bool {
	queries := s.controller.PartitionQueries(ctx, zenflake.GetPartitionId(jobKey))
	if queries == nil {
		return false
	}
	_, err := queries.FindJobByJobKey(ctx, jobKey)
	return isErrNotFound(err)
}

func (s *Server) FailJob(ctx context.Context, req *proto.FailJobRequest) (*proto.FailJobResponse, error) {
	vars := map[string]any{}
	err := json.Unmarshal(req.Variables, &vars)
	if err != nil {
		zerr := zenerr.TechnicalError(fmt.Errorf("failed to unmarshal job input variables: %w", err))
		return &proto.FailJobResponse{Error: zerr.ToProtoError()}, nil
	}

	err = s.jobManager.FailJob(ctx, jobmanager.ClientID(req.GetClientId()), req.GetKey(), req.GetMessage(), req.ErrorCode, vars,
		req.Retries, jobmanager.RetryBackoffFromMillis(req.RetryBackoffMs), req.DeliveryToken)
	if err != nil {
		return &proto.FailJobResponse{Error: jobRequestError(req.GetKey(), "fail", err).ToProtoError()}, nil
	}

	return &proto.FailJobResponse{}, nil
}

func (s *Server) CreateInstance(ctx context.Context, req *proto.CreateInstanceRequest) (*proto.CreateInstanceResponse, error) {
	engine := s.GetRandomEngine(ctx)
	if engine == nil {
		err := zenerr.Unavailable(fmt.Errorf("no engine available on this node"))
		return &proto.CreateInstanceResponse{Error: err.ToProtoError()}, nil
	}
	vars := map[string]any{}
	err := json.Unmarshal(req.Variables, &vars)
	if err != nil {
		err := zenerr.TechnicalError(fmt.Errorf("failed to unmarshal process variables: %w", err))
		return &proto.CreateInstanceResponse{Error: err.ToProtoError()}, nil
	}
	if req.HistoryTTL != nil {
		ctx = appcontext.WithHistoryTTL(ctx, types.TTL(*req.HistoryTTL))
	}

	if req.BusinessKey != nil {
		ctx = appcontext.WithBusinessKey(ctx, ptr.Deref(req.BusinessKey, ""))
	}
	var instance runtime.ProcessInstance
	switch startBy := req.StartBy.(type) {
	case *proto.CreateInstanceRequest_DefinitionKey:
		instance, err = engine.CreateInstanceByKey(ctx, startBy.DefinitionKey, vars)
	case *proto.CreateInstanceRequest_LatestProcessId:
		instance, err = engine.CreateInstanceById(ctx, startBy.LatestProcessId, vars)
	}

	if errors.Is(err, bpmn.ErrProcessDefinitionArchived) {
		zerr := zenerr.Conflict(fmt.Errorf("failed to create process instance: %w", err))
		return &proto.CreateInstanceResponse{Error: zerr.ToProtoError()}, nil
	}
	if err != nil && instance == nil {
		var zerr *zenerr.ZenError
		if isErrNotFound(err) {
			zerr = zenerr.NotFound(fmt.Errorf("process definition %d not found: %w", req.GetDefinitionKey(), err))
		} else {
			zerr = partition.Failure(fmt.Errorf("failed to create process instance: %w", err))
		}
		return &proto.CreateInstanceResponse{Error: zerr.ToProtoError()}, nil
	}
	variables, err := json.Marshal(instance.ProcessInstance().VariableHolder.LocalVariables())
	if err != nil {
		err := zenerr.TechnicalError(fmt.Errorf("failed to marshal process instance result: %w", err))
		return &proto.CreateInstanceResponse{Error: err.ToProtoError()}, nil
	}

	activeTokens, err := engine.GetActiveTokensForProcessInstance(ctx, instance.ProcessInstance().Key)
	if err != nil {
		err := partition.Failure(fmt.Errorf("failed to get active tokens for process instance %d: %w", instance.ProcessInstance().Key, err))
		return &proto.CreateInstanceResponse{Error: err.ToProtoError()}, nil
	}
	responseTokens := make([]*proto.ExecutionToken, 0, len(activeTokens))
	for _, token := range activeTokens {
		responseTokens = append(responseTokens, &proto.ExecutionToken{
			Key:                &token.Key,
			ElementInstanceKey: &token.ElementInstanceKey,
			ElementId:          &token.ElementId,
			ProcessInstanceKey: &token.ProcessInstanceKey,
			CreatedAt:          new(token.CreatedAt.UnixMilli()),
			State:              new(int64(token.State)),
		})
	}

	return &proto.CreateInstanceResponse{
		Process: &proto.ProcessInstance{
			Key:               &instance.ProcessInstance().Key,
			ProcessId:         &instance.ProcessInstance().Definition.BpmnProcessId,
			Variables:         variables,
			State:             new(int64(instance.ProcessInstance().State)),
			CreatedAt:         new(instance.ProcessInstance().CreatedAt.UnixMilli()),
			DefinitionKey:     &instance.ProcessInstance().Definition.Key,
			ParentInstanceKey: nil,
			BusinessKey:       instance.ProcessInstance().BusinessKey,
			Type:              new(int64(instance.Type())),
			Version:           new(int64(instance.ProcessInstance().Definition.Version)),
			VersionTag:        &instance.ProcessInstance().Definition.VersionTag,
		},
		ExecutionTokens: responseTokens,
	}, nil
}

func (s *Server) StartProcessInstanceOnElements(ctx context.Context, req *proto.StartInstanceOnElementIdsRequest) (*proto.StartInstanceOnElementIdsResponse, error) {
	engine := s.GetRandomEngine(ctx)
	if engine == nil {
		err := zenerr.Unavailable(fmt.Errorf("no engine available on this node"))
		return &proto.StartInstanceOnElementIdsResponse{Error: err.ToProtoError()}, nil
	}
	vars := map[string]any{}
	err := json.Unmarshal(req.Variables, &vars)
	if err != nil {
		err := zenerr.TechnicalError(fmt.Errorf("failed to unmarshal process variables: %w", err))
		return &proto.StartInstanceOnElementIdsResponse{Error: err.ToProtoError()}, nil
	}

	instance, err := engine.CreateInstanceWithStartingElements(ctx, req.GetDefinitionKey(), req.StartingElementIds, vars, nil)
	if err != nil {
		var zerr *zenerr.ZenError
		switch {
		case isErrNotFound(err):
			zerr = zenerr.NotFound(fmt.Errorf("process definition %d not found: %w", req.GetDefinitionKey(), err))
		case errors.Is(err, bpmn.ErrProcessDefinitionArchived):
			zerr = zenerr.Conflict(fmt.Errorf("failed to create process instance on elements from process definition %d: %w", req.GetDefinitionKey(), err))
		default:
			zerr = partition.Failure(fmt.Errorf("failed to create process instance on elements from process definition %d: %w", req.GetDefinitionKey(), err))
		}
		return &proto.StartInstanceOnElementIdsResponse{Error: zerr.ToProtoError()}, nil
	}

	variables, err := json.Marshal(instance.ProcessInstance().VariableHolder.LocalVariables())
	if err != nil {
		err := zenerr.TechnicalError(fmt.Errorf("failed to marshal process instance result: %w", err))
		return &proto.StartInstanceOnElementIdsResponse{Error: err.ToProtoError()}, nil
	}

	return &proto.StartInstanceOnElementIdsResponse{
		Process: &proto.ProcessInstance{
			Key:               &instance.ProcessInstance().Key,
			ProcessId:         &instance.ProcessInstance().Definition.BpmnProcessId,
			Variables:         variables,
			State:             new(int64(instance.ProcessInstance().State)),
			CreatedAt:         new(instance.ProcessInstance().CreatedAt.UnixMilli()),
			DefinitionKey:     &instance.ProcessInstance().Definition.Key,
			ParentInstanceKey: nil,
			Type:              new(int64(instance.Type())),
			Version:           new(int64(instance.ProcessInstance().Definition.Version)),
			VersionTag:        &instance.ProcessInstance().Definition.VersionTag,
		},
	}, nil
}

func (s *Server) ModifyProcessInstance(ctx context.Context, req *proto.ModifyProcessInstanceRequest) (*proto.ModifyProcessInstanceResponse, error) {
	partitionId := zenflake.GetPartitionId(*req.ProcessInstanceKey)
	engine := s.controller.PartitionEngine(ctx, partitionId)
	if engine == nil {
		err := zenerr.Unavailable(fmt.Errorf("engine with partition %d was not found", partitionId))
		return &proto.ModifyProcessInstanceResponse{Error: err.ToProtoError()}, nil
	}
	vars := map[string]any{}
	err := json.Unmarshal(req.Variables, &vars)
	if err != nil {
		err := zenerr.TechnicalError(fmt.Errorf("failed to unmarshal process variables: %w", err))
		return &proto.ModifyProcessInstanceResponse{Error: err.ToProtoError()}, nil
	}
	var instance runtime.ProcessInstance
	instance, tokens, err := engine.ModifyInstance(ctx, *req.ProcessInstanceKey, req.ElementInstanceIdsToTerminate, req.ElementIdsToStartInstance, vars)
	if err != nil {
		var zerr *zenerr.ZenError
		if isErrNotFound(err) {
			zerr = zenerr.NotFound(fmt.Errorf("process instance %d not found: %w", *req.ProcessInstanceKey, err))
		} else {
			zerr = partition.Failure(fmt.Errorf("failed to modify process instance %d: %w", *req.ProcessInstanceKey, err))
		}
		return &proto.ModifyProcessInstanceResponse{Error: zerr.ToProtoError()}, nil
	}
	variables, err := json.Marshal(instance.ProcessInstance().VariableHolder.LocalVariables())
	if err != nil {
		err := zenerr.TechnicalError(fmt.Errorf("failed to marshal process instance result: %w", err))
		return &proto.ModifyProcessInstanceResponse{Error: err.ToProtoError()}, nil
	}

	respTokens := make([]*proto.ExecutionToken, 0, len(tokens))
	for _, token := range tokens {
		respTokens = append(respTokens, &proto.ExecutionToken{
			Key:                &token.Key,
			ElementInstanceKey: &token.ElementInstanceKey,
			ElementId:          &token.ElementId,
			ProcessInstanceKey: &token.ProcessInstanceKey,
			CreatedAt:          new(token.CreatedAt.UnixMilli()),
			State:              new(int64(token.State)),
		})
	}

	return &proto.ModifyProcessInstanceResponse{
		Process: &proto.ProcessInstance{
			Key:               &instance.ProcessInstance().Key,
			ProcessId:         &instance.ProcessInstance().Definition.BpmnProcessId,
			Variables:         variables,
			State:             new(int64(instance.ProcessInstance().State)),
			CreatedAt:         new(instance.ProcessInstance().CreatedAt.UnixMilli()),
			DefinitionKey:     &instance.ProcessInstance().Definition.Key,
			ParentInstanceKey: instance.GetParentProcessInstanceKey(),
			Type:              new(int64(instance.Type())),
			Version:           new(int64(instance.ProcessInstance().Definition.Version)),
			VersionTag:        &instance.ProcessInstance().Definition.VersionTag,
		},
		ExecutionTokens: respTokens,
	}, nil
}

func (s *Server) DeleteProcessInstanceVariable(ctx context.Context, req *proto.DeleteProcessInstanceVariableRequest) (*proto.DeleteProcessInstanceVariableResponse, error) {
	partitionId := zenflake.GetPartitionId(*req.ProcessInstanceKey)
	engine := s.controller.PartitionEngine(ctx, partitionId)
	if engine == nil {
		err := zenerr.Unavailable(fmt.Errorf("engine with partition %d was not found", partitionId))
		return &proto.DeleteProcessInstanceVariableResponse{Error: err.ToProtoError()}, nil
	}
	instance, err := engine.DeleteInstanceVariable(ctx, *req.ProcessInstanceKey, req.GetVariable())
	if err != nil {
		var zerr *zenerr.ZenError
		if isErrNotFound(err) {
			zerr = zenerr.NotFound(fmt.Errorf("process instance %d not found: %w", *req.ProcessInstanceKey, err))
		} else {
			zerr = partition.Failure(fmt.Errorf("failed to delete process instance variable: %w", err))
		}
		return &proto.DeleteProcessInstanceVariableResponse{Error: zerr.ToProtoError()}, nil
	}
	variables, err := json.Marshal(instance.ProcessInstance().VariableHolder.LocalVariables())
	if err != nil {
		err := zenerr.TechnicalError(fmt.Errorf("failed to marshal process instance result: %w", err))
		return &proto.DeleteProcessInstanceVariableResponse{Error: err.ToProtoError()}, nil
	}

	return &proto.DeleteProcessInstanceVariableResponse{
		Process: &proto.ProcessInstance{
			Key:               &instance.ProcessInstance().Key,
			ProcessId:         &instance.ProcessInstance().Definition.BpmnProcessId,
			Variables:         variables,
			State:             new(int64(instance.ProcessInstance().State)),
			CreatedAt:         new(instance.ProcessInstance().CreatedAt.UnixMilli()),
			DefinitionKey:     &instance.ProcessInstance().Definition.Key,
			ParentInstanceKey: instance.GetParentProcessInstanceKey(),
			BusinessKey:       nil,
			Type:              new(int64(instance.Type())),
			Version:           new(int64(instance.ProcessInstance().Definition.Version)),
			VersionTag:        &instance.ProcessInstance().Definition.VersionTag,
		},
	}, nil
}

func (s *Server) CancelProcessInstance(ctx context.Context, req *proto.CancelProcessInstanceRequest) (*proto.CancelProcessInstanceResponse, error) {
	partitionId := zenflake.GetPartitionId(*req.ProcessInstanceKey)
	engine := s.controller.PartitionEngine(ctx, partitionId)
	if engine == nil {
		err := zenerr.Unavailable(fmt.Errorf("engine with partition %d was not found", partitionId))
		return &proto.CancelProcessInstanceResponse{Error: err.ToProtoError()}, nil
	}
	err := engine.CancelInstanceByKey(ctx, *req.ProcessInstanceKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if isErrNotFound(err) {
			zerr = zenerr.NotFound(fmt.Errorf("process instance %d not found: %w", *req.ProcessInstanceKey, err))
		} else if errors.Is(err, bpmn.InvalidStateError) {
			zerr = zenerr.Conflict(err)
		} else {
			zerr = partition.Failure(fmt.Errorf("failed to cancel process instance %d: %w", *req.ProcessInstanceKey, err))
		}
		return &proto.CancelProcessInstanceResponse{Error: zerr.ToProtoError()}, nil
	}
	return &proto.CancelProcessInstanceResponse{}, nil
}

func (s *Server) EvaluateDecision(ctx context.Context, req *proto.EvaluateDecisionRequest) (*proto.EvaluatedDRDResult, error) {
	engine := s.GetRandomEngine(ctx)
	if engine == nil {
		zerr := zenerr.Unavailable(fmt.Errorf("no engine available on this node"))
		return &proto.EvaluatedDRDResult{Error: zerr.ToProtoError()}, nil
	}
	vars := map[string]any{}
	err := json.Unmarshal(req.Variables, &vars)
	if err != nil {
		zerr := zenerr.TechnicalError(fmt.Errorf("failed to unmarshal decision variables: %w", err))
		return &proto.EvaluatedDRDResult{Error: zerr.ToProtoError()}, nil
	}

	result, err := engine.GetDmnEngine().FindAndEvaluateDRD(
		ctx,
		req.GetBindingType(),
		req.GetDecisionId(),
		req.GetVersionTag(),
		vars,
	)
	if err != nil {
		var zerr *zenerr.ZenError
		var notFoundErr *pkgdmn.DecisionNotFoundError
		if errors.As(err, &notFoundErr) || isErrNotFound(err) {
			zerr = zenerr.NotFound(fmt.Errorf("decision definition %s not found: %w", req.GetDecisionId(), err))
		} else {
			zerr = partition.Failure(fmt.Errorf("failed to evaluate decision: %w", err))
		}
		return &proto.EvaluatedDRDResult{Error: zerr.ToProtoError()}, nil
	}

	decisionOutput, err := json.Marshal(result.DecisionOutput)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal evaluated decision output: %w", err)
	}

	evaluatedDecisions := make([]*proto.EvaluatedDecisionResult, 0, len(result.EvaluatedDecisions))
	for _, evaluatedDecision := range result.EvaluatedDecisions {

		matchedRules := make([]*proto.EvaluatedRule, 0, len(evaluatedDecision.MatchedRules))
		for _, matchedRule := range evaluatedDecision.MatchedRules {

			evaluatedOutputs := make([]*proto.EvaluatedOutput, 0, len(matchedRule.EvaluatedOutputs))
			for _, evaluatedOutput := range matchedRule.EvaluatedOutputs {
				resultEvaluatedOutput := proto.EvaluatedOutput{
					OutputId:    &evaluatedOutput.OutputId,
					OutputName:  &evaluatedOutput.OutputName,
					OutputValue: nil,
				}

				outputValue := make(map[string]interface{})
				outputValue[evaluatedOutput.OutputJsonName] = evaluatedOutput.OutputValue
				resultEvaluatedOutput.OutputValue, err = json.Marshal(outputValue)
				if err != nil {
					return nil, fmt.Errorf("failed to marshal evaluatedOutput.OutputValue: %w", err)
				}
				evaluatedOutputs = append(evaluatedOutputs, &resultEvaluatedOutput)
			}

			resultMatchedRule := proto.EvaluatedRule{
				RuleId:           &matchedRule.RuleId,
				RuleIndex:        new(int32(matchedRule.RuleIndex)), // #nosec G115 -- alwais small integer
				EvaluatedOutputs: evaluatedOutputs,
			}

			matchedRules = append(matchedRules, &resultMatchedRule)
		}

		evaluatedDecisionOutput, err := json.Marshal(evaluatedDecision.DecisionOutput)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal decision output: %w", err)
		}

		evaluatedInputs := make([]*proto.EvaluatedInput, 0, len(evaluatedDecision.EvaluatedInputs))
		for _, evaluatedInput := range evaluatedDecision.EvaluatedInputs {
			marshaledInputValue, err := json.Marshal(evaluatedInput.InputValue)
			if err != nil {
				return nil, fmt.Errorf("failed to marshal evaluated input %s : %w", evaluatedInput.InputValue, err)
			}

			resultEvaluatedInput := proto.EvaluatedInput{
				InputId:         &evaluatedInput.InputId,
				InputName:       &evaluatedInput.InputName,
				InputExpression: &evaluatedInput.InputExpression,
				InputValue:      marshaledInputValue,
			}
			evaluatedInputs = append(evaluatedInputs, &resultEvaluatedInput)
		}

		evaluatedDecisions = append(evaluatedDecisions, &proto.EvaluatedDecisionResult{
			DecisionId:                   &evaluatedDecision.DecisionId,
			DecisionName:                 &evaluatedDecision.DecisionName,
			DecisionType:                 &evaluatedDecision.DecisionType,
			DmnResourceDefinitionVersion: &evaluatedDecision.DecisionDefinitionVersion,
			DmnResourceDefinitionKey:     &evaluatedDecision.DecisionDefinitionKey,
			DmnResourceDefinitionId:      &evaluatedDecision.DmnResourceDefinitionId,
			MatchedRules:                 matchedRules,
			DecisionOutput:               evaluatedDecisionOutput,
			EvaluatedInputs:              evaluatedInputs,
		})
	}

	return &proto.EvaluatedDRDResult{
		Error:               nil,
		EvaluatedDecisions:  evaluatedDecisions,
		DecisionOutput:      decisionOutput,
		DecisionInstanceKey: &result.DecisionInstanceKey,
	}, nil
}

func (s *Server) DeployDmnResourceDefinition(ctx context.Context, req *proto.DeployDmnResourceDefinitionRequest) (*proto.DeployDmnResourceDefinitionResponse, error) {
	var err error

	bpmnEngines := s.controller.Engines(ctx)

	if len(bpmnEngines) == 0 {
		err := zenerr.Unavailable(fmt.Errorf("no engines available on this node"))
		return &proto.DeployDmnResourceDefinitionResponse{Error: err.ToProtoError()}, nil
	}

	var definition *dmn.TDefinitions
	for _, bpmnEngine := range bpmnEngines {
		if definition == nil {
			definition, err = bpmnEngine.GetDmnEngine().ParseDmnFromBytes("", req.Data)
			if err != nil {
				return &proto.DeployDmnResourceDefinitionResponse{
					Error: zenerr.BadRequest(fmt.Errorf("failed to parse request data: %w", err)).ToProtoError(),
				}, nil
			}
		}
		_, _, err = bpmnEngine.GetDmnEngine().SaveDmnResourceDefinition(ctx, definition, req.GetData(), req.GetKey())
		if err != nil {
			var validationErr *validation.Error
			if errors.As(err, &validationErr) {
				return &proto.DeployDmnResourceDefinitionResponse{
					Error: zenerr.BadRequest(fmt.Errorf("failed to deploy dmn resource definition: %w", err)).ToProtoError(),
				}, nil
			}
			return &proto.DeployDmnResourceDefinitionResponse{
				Error: deployError(fmt.Errorf("failed to deploy dmn resource definition: %w", err)).ToProtoError(),
			}, nil
		}
	}
	return &proto.DeployDmnResourceDefinitionResponse{}, nil
}

// AllocateProcessDefinition decides the cluster-wide (key, version) of a BPMN
// deployment through the main raft log, or confirms that an allocation
// reached every partition. Only the cluster leader can commit it; any other
// node, and a leader whose apply outcome is unknown, answers UNAVAILABLE so
// the caller re-resolves the leader and retries. A refused allocation (a
// version tag already in use) is a bad request, nothing was written.
func (s *Server) AllocateProcessDefinition(ctx context.Context, req *proto.AllocateProcessDefinitionRequest) (*proto.AllocateProcessDefinitionResponse, error) {
	allocation, existing, err := s.store.WriteProcessDefinitionAllocation(ctx, req.GetAllocation())
	if err != nil {
		var rejected *state.ProcessDefinitionAllocationRejectedError
		var member *state.MemberProtocolVersionError
		var restoreRejected *state.RestoreRejectedError
		var zerr *zenerr.ZenError
		switch {
		case errors.As(err, &rejected):
			zerr = zenerr.BadRequest(err)
		case errors.As(err, &restoreRejected):
			// a restore gates the cluster, or replaced the partitions since
			// the deployment observed them: not the request's fault, and a
			// later deployment succeeds
			zerr = zenerr.ClusterError(err)
		case errors.As(err, &member) && member.Unannounced():
			// a member that is still starting announces its version shortly:
			// worth a retry; one running an older binary never does, and the
			// retry window ends with this message
			zerr = zenerr.Unavailable(err)
		case errors.As(err, &member):
			zerr = zenerr.ClusterError(err)
		case errors.Is(err, zenerr.ErrNotLeader), errors.Is(err, zenerr.ErrApplyUncertain):
			// a follower cannot commit, and a leader that lost leadership mid-apply
			// does not know whether it did: both are retried against the current
			// leader, which is safe because the allocation is idempotent
			zerr = zenerr.Unavailable(fmt.Errorf("process definition allocation is not confirmed by the cluster leader: %w", err))
		default:
			zerr = zenerr.ClusterError(fmt.Errorf("failed to allocate process definition: %w", err))
		}
		return &proto.AllocateProcessDefinitionResponse{Error: zerr.ToProtoError()}, nil
	}
	return &proto.AllocateProcessDefinitionResponse{
		Key:            new(allocation.Key),
		Version:        new(allocation.Version),
		AlreadyExisted: new(existing),
	}, nil
}

// GetProcessDefinitionVersions lists the versions of a process (of every
// process without a process id) a partition this node leads holds. A
// partition this node does not lead answers UNAVAILABLE so that the caller
// re-resolves the leader: only the leader's database is known to include
// every deployment the partition acknowledged.
func (s *Server) GetProcessDefinitionVersions(ctx context.Context, req *proto.GetProcessDefinitionVersionsRequest) (*proto.GetProcessDefinitionVersionsResponse, error) {
	partitionNode := s.controller.GetPartition(ctx, req.GetPartitionId())
	if partitionNode == nil || !partitionNode.IsLeader(ctx) {
		return nil, status.Errorf(codes.Unavailable, "partition %d is not led by this node", req.GetPartitionId())
	}
	versions, err := partitionNode.DB.ListProcessDefinitionVersions(ctx, partition.ProcessDefinitionVersionsQuery{
		ProcessID:           req.GetProcessId(),
		DefinitionKey:       req.GetDefinitionKey(),
		LatestData:          req.GetIncludeLatestData(),
		LatestAndTaggedOnly: req.GetLatestAndTaggedOnly(),
	})
	if err != nil {
		// the read is linearizable: it is refused where this node lost the
		// lead or has not caught up, which the caller resolves by asking the
		// current leader again. The cause (which may quote the query) stays
		// in the log.
		log.Warn("failed to list process definition versions of partition %d: %s", req.GetPartitionId(), err)
		if partition.IsUnavailable(err) {
			return nil, status.Errorf(codes.Unavailable, "partition %d cannot answer a linearizable read on this node", req.GetPartitionId())
		}
		if s.controller.PartitionQueries(ctx, req.GetPartitionId()) == nil {
			// a leader which has not completed its initialization may still
			// lack the schema: the read fails until it has, which passes
			return nil, status.Errorf(codes.Unavailable, "partition %d is not initialized on this node yet", req.GetPartitionId())
		}
		return nil, status.Errorf(codes.Internal, "failed to list process definition versions of partition %d", req.GetPartitionId())
	}
	resp := &proto.GetProcessDefinitionVersionsResponse{Versions: make([]*proto.ProcessDefinitionVersion, 0, len(versions))}
	for _, version := range versions {
		resp.Versions = append(resp.Versions, &proto.ProcessDefinitionVersion{
			ProcessId:  new(version.ProcessID),
			Key:        new(version.Key),
			Version:    new(version.Version),
			Checksum:   version.Checksum,
			VersionTag: new(version.VersionTag),
			Data:       version.Data,
			ArchivedAt: archivedAtUnixMilli(version.ArchivedAt),
		})
	}
	return resp, nil
}

// DeployProcessDefinition stores a BPMN definition on the partition the
// request addresses, which this node must lead (without a partition id, a
// sender that predates the field, on every partition this node leads). With
// a version the definition is stored under exactly the (key, version) the
// cluster allocated; without one (a sender that predates cluster-wide
// allocation) the partition assigns the version itself.
func (s *Server) DeployProcessDefinition(ctx context.Context, req *proto.DeployProcessDefinitionRequest) (*proto.DeployProcessDefinitionResponse, error) {
	if req.GetVersion() < 0 {
		return &proto.DeployProcessDefinitionResponse{
			Error: zenerr.BadRequest(fmt.Errorf("process definition version must not be negative, got %d", req.GetVersion())).ToProtoError(),
		}, nil
	}
	engines := s.controller.Engines(ctx)
	if id := req.GetPartitionId(); id != 0 {
		// a leadership change since the deployer resolved the leader is a
		// transient condition it retries against the current leader
		engine, led := engines[id]
		if !led {
			return &proto.DeployProcessDefinitionResponse{
				Error: zenerr.Unavailable(fmt.Errorf("partition %d is not led by this node", id)).ToProtoError(),
			}, nil
		}
		engines = map[uint32]*bpmn.Engine{id: engine}
	}
	if len(engines) == 0 {
		return &proto.DeployProcessDefinitionResponse{
			Error: zenerr.Unavailable(fmt.Errorf("no engine available on this node")).ToProtoError(),
		}, nil
	}
	register := req.GetRegisterProcessDefinitionSubscriptions()
	for id, engine := range engines {
		pn := s.controller.GetPartition(ctx, id)
		if pn == nil || pn.DB == nil {
			return &proto.DeployProcessDefinitionResponse{
				Error: zenerr.Unavailable(fmt.Errorf("partition unavailable on this node")).ToProtoError(),
			}, nil
		}
		generation := partition.RestoreToken{OperationID: req.GetRestoreOperationId(), Epoch: req.GetRestoreEpoch()}
		if req.GetVersion() == 0 {
			// a sender that predates cluster-wide allocation observed nothing
			// and carries no generation: it deploys under the current one
			generation = pn.DB.DeploymentGeneration()
		}
		err := pn.DB.RunDeployment(ctx, generation, func() error {
			if req.GetVersion() > 0 && register {
				// the previous version keeps its subscriptions unless those of
				// this one are registered
				if _, err := engine.DeployProcessDefinitionWithSubscriptions(ctx, req.GetData(), req.GetKey(), req.GetVersion(), resolvedStartTimers(req)...); err != nil {
					return fmt.Errorf("deploy process definition with its subscriptions: %w", err)
				}
				return nil
			}
			var err error
			if req.GetVersion() > 0 {
				_, err = engine.DeployProcessDefinition(ctx, req.GetData(), req.GetKey(), req.GetVersion())
			} else {
				_, err = engine.LoadFromBytes(ctx, req.GetData(), req.GetKey())
			}
			if err != nil {
				return fmt.Errorf("store process definition: %w", err)
			}
			if register {
				if err := engine.RegisterProcessDefinitionSubscriptions(ctx, req.GetKey()); err != nil {
					return fmt.Errorf("register process definition subscriptions: %w", err)
				}
			}
			return nil
		})
		if err != nil {
			return &proto.DeployProcessDefinitionResponse{
				Error: deployError(fmt.Errorf("failed to deploy process definition: %w", err)).ToProtoError(),
			}, nil
		}
		register = false
	}
	return &proto.DeployProcessDefinitionResponse{}, nil
}

// DeleteProcessDefinition deletes a BPMN definition none of whose instances is
// left on the partition the request addresses, which this node must lead (see
// bpmn.Engine.DeleteProcessDefinition). With check_only it tells whether the
// definition could be deleted, and deletes nothing. A partition this node does
// not lead is unavailable, which the caller retries against the current leader.
func (s *Server) DeleteProcessDefinition(ctx context.Context, req *proto.DeleteProcessDefinitionRequest) (*proto.DeleteProcessDefinitionResponse, error) {
	target := definitionTarget{
		partitionID: req.GetPartitionId(),
		key:         req.GetKey(),
		generation:  partition.RestoreToken{OperationID: req.GetRestoreOperationId(), Epoch: req.GetRestoreEpoch()},
	}
	err := s.runOnLedDefinitionPartition(ctx, target, func(engine *bpmn.Engine, db *partition.DB, definition runtime.ProcessDefinition, ownsSubscriptions bool) error {
		if !req.GetCheckOnly() {
			return engine.DeleteProcessDefinition(ctx, definition.Key, ownsSubscriptions)
		}
		hasInstances, err := db.Queries.HasProcessInstancesOfDefinition(ctx, definition.Key)
		if err != nil {
			return fmt.Errorf("failed to find process instances of process definition %d: %w", definition.Key, err)
		}
		if hasInstances != 0 {
			return fmt.Errorf("process definition %d (%s) is not deleted: %w", definition.Key, definition.BpmnProcessId, bpmn.ErrProcessDefinitionInUse)
		}
		return nil
	})
	if err != nil {
		return &proto.DeleteProcessDefinitionResponse{Error: err.ToProtoError()}, nil
	}
	return &proto.DeleteProcessDefinitionResponse{}, nil
}

// ArchiveProcessDefinition archives a BPMN definition and cancels its
// instances on the partition the request addresses, which this node must lead
// (see bpmn.Engine.ArchiveProcessDefinition); with mark_only it only marks the
// definition archived (bpmn.Engine.MarkProcessDefinitionArchived). A partition
// this node does not lead is unavailable, which the caller retries against
// the current leader.
func (s *Server) ArchiveProcessDefinition(ctx context.Context, req *proto.ArchiveProcessDefinitionRequest) (*proto.ArchiveProcessDefinitionResponse, error) {
	var keptAt *int64
	target := definitionTarget{
		partitionID: req.GetPartitionId(),
		key:         req.GetKey(),
		generation:  partition.RestoreToken{OperationID: req.GetRestoreOperationId(), Epoch: req.GetRestoreEpoch()},
	}
	err := s.runOnLedDefinitionPartition(ctx, target, func(engine *bpmn.Engine, db *partition.DB, definition runtime.ProcessDefinition, ownsSubscriptions bool) error {
		archivedAt := time.UnixMilli(req.GetArchivedAt())
		if req.GetMarkOnly() {
			kept, err := engine.MarkProcessDefinitionArchived(ctx, definition.Key, archivedAt)
			if err != nil {
				return err
			}
			keptAt = new(kept.UnixMilli())
			return nil
		}
		if err := engine.ArchiveProcessDefinition(ctx, definition.Key, archivedAt, ownsSubscriptions); err != nil {
			return err
		}
		archived, err := db.FindProcessDefinitionByKey(ctx, definition.Key)
		if err != nil {
			return fmt.Errorf("failed to read the archival of process definition %d: %w", definition.Key, err)
		}
		keptAt = archivedAtUnixMilli(archived.ArchivedAt)
		return nil
	})
	if err != nil {
		return &proto.ArchiveProcessDefinitionResponse{Error: err.ToProtoError()}, nil
	}
	return &proto.ArchiveProcessDefinitionResponse{ArchivedAt: keptAt}, nil
}

// archivedAtUnixMilli is the archival of a process definition as the cluster
// API carries it: unset while the definition is not archived.
func archivedAtUnixMilli(archivedAt *time.Time) *int64 {
	if archivedAt == nil {
		return nil
	}
	return new(archivedAt.UnixMilli())
}

// definitionTarget is the definition a change addresses: the key on the
// partition, as the cluster read it in the restore generation.
type definitionTarget struct {
	partitionID uint32
	key         int64
	generation  partition.RestoreToken
}

// runOnLedDefinitionPartition runs change on the definition the target
// addresses, on its partition, which this node must lead, ordered against a
// restore like a deployment: a partition which a restore replaced since the
// generation of the target refuses the change as unavailable, and the cluster
// reads the definition again when the request is sent again.
// ownsSubscriptions tells whether the partition owns the definition-level
// subscriptions of the process of the definition.
func (s *Server) runOnLedDefinitionPartition(
	ctx context.Context,
	target definitionTarget,
	change func(engine *bpmn.Engine, db *partition.DB, definition runtime.ProcessDefinition, ownsSubscriptions bool) error,
) *zenerr.ZenError {
	engine, led := s.controller.Engines(ctx)[target.partitionID]
	partitionNode := s.controller.GetPartition(ctx, target.partitionID)
	if !led || partitionNode == nil || partitionNode.DB == nil {
		return zenerr.Unavailable(fmt.Errorf("partition %d is not led by this node", target.partitionID))
	}
	// the definition is read once the partition admitted the generation: a
	// partition which a restore replaced is not read for a change it refuses
	var lookupErr error
	err := partitionNode.DB.RunDeployment(ctx, target.generation, func() error {
		definition, err := partitionNode.DB.FindProcessDefinitionByKey(ctx, target.key)
		if err != nil {
			lookupErr = err
			return err
		}
		ownsSubscriptions := s.store.ClusterState().DefinitionSubscriptionPartition(definition.BpmnProcessId) == target.partitionID
		return change(engine, partitionNode.DB, definition, ownsSubscriptions)
	})
	if err == nil {
		return nil
	}
	if lookupErr != nil {
		return processDefinitionChangeError(lookupErr)
	}
	return changedDefinitionError(err, func() error {
		_, findErr := partitionNode.DB.FindProcessDefinitionByKey(ctx, target.key)
		return findErr
	})
}

// changedDefinitionError classifies a failed change of a definition which was
// found before the change. The caller takes a definition which is not found
// for a partition with nothing to change, so a change which did not find
// something is not found only where findDefinition confirms that the
// definition is gone, deleted meanwhile. Otherwise the change failed, also
// where the lookup cannot tell.
func changedDefinitionError(err error, findDefinition func() error) *zenerr.ZenError {
	if !isErrNotFound(err) {
		return processDefinitionChangeError(err)
	}
	findErr := findDefinition()
	if isErrNotFound(findErr) {
		return zenerr.NotFound(err)
	}
	return partition.Failure(errors.Join(err, findErr))
}

// processDefinitionChangeError classifies a failed deletion or archival of a
// definition. A restore which fences the partition, or replaced it since the
// change was admitted, passes: the change is unavailable until it is done.
func processDefinitionChangeError(err error) *zenerr.ZenError {
	switch {
	case isErrNotFound(err):
		return zenerr.NotFound(err)
	case errors.Is(err, bpmn.ErrProcessDefinitionInUse):
		return zenerr.Conflict(err)
	case errors.Is(err, partition.ErrPartitionFenced), errors.Is(err, partition.ErrDeploymentGenerationChanged):
		return zenerr.Unavailable(err)
	default:
		return partition.Failure(err)
	}
}

// resolvedStartTimers reads what the timer expressions of the start events
// evaluated to on the node which checked the deployment.
func resolvedStartTimers(req *proto.DeployProcessDefinitionRequest) []bpmn.ResolvedStartTimer {
	resolved := make([]bpmn.ResolvedStartTimer, 0, len(req.GetResolvedStartTimers()))
	for _, startTimer := range req.GetResolvedStartTimers() {
		timer := bpmn.ResolvedStartTimer{ElementId: startTimer.GetElementId(), Cycle: startTimer.GetCycle()}
		if startTimer.DueAtMillis != nil {
			timer.DueAt = new(time.UnixMilli(startTimer.GetDueAtMillis()))
		}
		resolved = append(resolved, timer)
	}
	return resolved
}

// deployError classifies a deploy failure: a deployment that observed the
// partitions before a restore replaced them, or that the cluster allocated
// before it deleted the process (bpmn.ErrProcessDefinitionDeleted), is a
// conflict the deployer resolves by observing and allocating again; any other
// failure is one of the partition. The caller may retry an unavailable
// partition against its current leader: a deploy is idempotent on its key,
// also one which was applied after all.
func deployError(err error) *zenerr.ZenError {
	if errors.Is(err, partition.ErrDeploymentGenerationChanged) || errors.Is(err, bpmn.ErrProcessDefinitionDeleted) {
		return zenerr.Conflict(err)
	}
	return partition.Failure(err)
}

// partitionRPCFailure is partition.Failure for an RPC which answers a failure
// as a transport error.
func partitionRPCFailure(err error) error {
	if partition.IsUnavailable(err) {
		return status.Error(codes.Unavailable, err.Error())
	}
	return err
}

func (s *Server) GetProcessInstance(ctx context.Context, req *proto.GetProcessInstanceRequest) (*proto.GetProcessInstanceResponse, error) {
	instanceKey := req.GetProcessInstanceKey()
	partitionId := zenflake.GetPartitionId(instanceKey)

	queries := s.controller.PartitionQueries(ctx, partitionId)
	if queries == nil {
		err := zenerr.Unavailable(fmt.Errorf("queries for partition %d was not found", partitionId))
		return &proto.GetProcessInstanceResponse{Error: err.ToProtoError()}, nil
	}
	instance, err := queries.GetProcessInstance(ctx, instanceKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if isErrNotFound(err) {
			zerr = zenerr.NotFound(fmt.Errorf("process instance %d not found: %w", instanceKey, err))
		} else {
			zerr = partition.Failure(fmt.Errorf("failed to get process instance %d: %w", instanceKey, err))
		}
		return &proto.GetProcessInstanceResponse{Error: zerr.ToProtoError()}, nil
	}

	definition, err := queries.FindProcessDefinitionByKey(ctx, instance.ProcessDefinitionKey)
	if err != nil {
		zerr := partition.Failure(fmt.Errorf("failed to find process definition %d for instance %d: %w", instance.ProcessDefinitionKey, instanceKey, err))
		return &proto.GetProcessInstanceResponse{Error: zerr.ToProtoError()}, nil
	}

	var parentInstanceKey *int64
	if instance.ParentProcessExecutionToken.Valid {
		parentTokens, err := queries.GetTokens(ctx, []int64{instance.ParentProcessExecutionToken.Int64})
		if err != nil {
			zerr := partition.Failure(fmt.Errorf("failed to find parent execution token %d for instance %d: %w", instance.ParentProcessExecutionToken.Int64, instanceKey, err))
			return &proto.GetProcessInstanceResponse{Error: zerr.ToProtoError()}, nil
		}
		if len(parentTokens) > 0 {
			parentInstanceKey = new(parentTokens[0].ProcessInstanceKey)
		}
	}

	activeStates := []int64{int64(runtime.TokenStateWaiting), int64(runtime.TokenStateRunning), int64(runtime.TokenStateFailed)}
	tokens, err := queries.GetTokensForProcessInstance(ctx, sql.GetTokensForProcessInstanceParams{
		ProcessInstanceKey: instanceKey,
		States:             activeStates,
	})
	if err != nil {
		err := partition.FailureOf(err, fmt.Errorf("failed to find process instance execution tokens for instance %d", instanceKey))
		return &proto.GetProcessInstanceResponse{Error: err.ToProtoError()}, nil
	}
	respTokens := make([]*proto.ExecutionToken, 0, len(tokens))
	for _, token := range tokens {
		respTokens = append(respTokens, &proto.ExecutionToken{
			Key:                &token.Key,
			ElementInstanceKey: &token.ElementInstanceKey,
			ElementId:          &token.ElementID,
			ProcessInstanceKey: &token.ProcessInstanceKey,
			CreatedAt:          &token.CreatedAt,
			State:              &token.State,
		})
	}

	var businessKey *string
	if instance.BusinessKey.Valid {
		businessKey = new(instance.BusinessKey.String)
	}

	return &proto.GetProcessInstanceResponse{
		Processes: &proto.ProcessInstance{
			Key:               &instance.Key,
			ProcessId:         &definition.BpmnProcessID,
			Variables:         []byte(instance.Variables),
			State:             &instance.State,
			CreatedAt:         &instance.CreatedAt,
			DefinitionKey:     &instance.ProcessDefinitionKey,
			ParentInstanceKey: parentInstanceKey,
			BusinessKey:       businessKey,
			Type:              &instance.ProcessType,
			Version:           new(int64(definition.Version)),
			VersionTag:        &definition.VersionTag,
		},
		ExecutionTokens: respTokens,
	}, nil
}

func (s *Server) GetDecisionInstance(ctx context.Context, req *proto.GetDecisionInstanceRequest) (*proto.GetDecisionInstanceResponse, error) {
	partitionId := zenflake.GetPartitionId(req.GetDecisionInstanceKey())
	queries := s.controller.PartitionQueries(ctx, partitionId)
	if queries == nil {
		zerr := zenerr.Unavailable(fmt.Errorf("queries for partition %d was not found", partitionId))
		return &proto.GetDecisionInstanceResponse{Error: zerr.ToProtoError()}, nil
	}

	decisionInstance, err := queries.FindDecisionInstanceByKey(ctx, req.GetDecisionInstanceKey())
	if err != nil {
		var zerr *zenerr.ZenError
		if isErrNotFound(err) {
			zerr = zenerr.NotFound(fmt.Errorf("decision instance %d not found", req.GetDecisionInstanceKey()))
		} else {
			zerr = partition.Failure(fmt.Errorf("failed to find decision instance %d: %w", req.GetDecisionInstanceKey(), err))
		}
		return &proto.GetDecisionInstanceResponse{Error: zerr.ToProtoError()}, nil
	}

	var processInstanceKey *int64
	if decisionInstance.ProcessInstanceKey.Valid {
		processInstanceKey = &decisionInstance.ProcessInstanceKey.Int64
	}
	var flowElementInstanceKey *int64
	if decisionInstance.FlowElementInstanceKey.Valid {
		flowElementInstanceKey = &decisionInstance.FlowElementInstanceKey.Int64
	}
	return &proto.GetDecisionInstanceResponse{
		DecisionInstance: &proto.DecisionInstance{
			Key:                      &decisionInstance.Key,
			DmnResourceDefinitionKey: &decisionInstance.DmnResourceDefinitionKey,
			ProcessInstanceKey:       processInstanceKey,
			FlowElementInstanceKey:   flowElementInstanceKey,
			EvaluatedAt:              &decisionInstance.CreatedAt,
			EvaluatedDecisions:       &decisionInstance.EvaluatedDecisions,
			DecisionOutput:           &decisionInstance.OutputVariables,
		},
	}, nil
}

func (s *Server) GetDecisionInstances(ctx context.Context, req *proto.GetDecisionInstancesRequest) (*proto.GetDecisionInstancesResponse, error) {
	resp := make([]*proto.PartitionedDecisionInstances, 0, len(req.Partitions))
	for _, partitionId := range req.Partitions {
		queries := s.controller.PartitionQueries(ctx, partitionId)
		if queries == nil {
			zerr := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
			return &proto.GetDecisionInstancesResponse{Error: zerr.ToProtoError()}, nil
		}
		instances, err := queries.FindDecisionInstancesPage(ctx, sql.FindDecisionInstancesPageParams{
			DmnResourceDefinitionKey: sql.ToNullInt64(req.DmnResourceDefinitionKey),
			DmnResourceDefinitionID:  sql.ToNullString(req.DmnResourceDefinitionId),
			ProcessInstanceKey:       sql.ToNullInt64(req.ProcessInstanceKey),
			EvaluatedFrom:            sql.ToNullInt64(req.EvaluatedFrom),
			EvaluatedTo:              sql.ToNullInt64(req.EvaluatedTo),
			SortByOrder:              sql.ToNullString(req.SortByOrder),
			Offset:                   int64(req.GetSize()) * int64(req.GetPage()-1),
			Size:                     int64(req.GetSize()),
		})
		if err != nil {
			zerr := partition.Failure(fmt.Errorf("failed to find decision instances for request %v: %w", req, err))
			return &proto.GetDecisionInstancesResponse{Error: zerr.ToProtoError()}, nil
		}
		totalCount := int32(0)
		if len(instances) > 0 {
			totalCount = int32(instances[0].TotalCount)
		}
		decisionInstances := make([]*proto.DecisionInstance, len(instances))
		for i, di := range instances {
			var processInstanceKey *int64
			if di.ProcessInstanceKey.Valid {
				processInstanceKey = &di.ProcessInstanceKey.Int64
			}
			var flowElementInstanceKey *int64
			if di.FlowElementInstanceKey.Valid {
				flowElementInstanceKey = &di.FlowElementInstanceKey.Int64
			}
			decisionInstances[i] = &proto.DecisionInstance{
				Key:                      &di.Key,
				DmnResourceDefinitionKey: &di.DmnResourceDefinitionKey,
				ProcessInstanceKey:       processInstanceKey,
				EvaluatedAt:              &di.CreatedAt,
				FlowElementInstanceKey:   flowElementInstanceKey,
			}
		}
		resp = append(resp, &proto.PartitionedDecisionInstances{
			PartitionId:       &partitionId,
			DecisionInstances: decisionInstances,
			TotalCount:        new(totalCount),
		})
	}
	return &proto.GetDecisionInstancesResponse{
		Partitions: resp,
	}, nil
}

// GetProcessInstanceJobs returns a paginated set of jobs belonging to the requested process instance.
func (s *Server) GetProcessInstanceJobs(ctx context.Context, req *proto.GetProcessInstanceJobsRequest) (*proto.GetProcessInstanceJobsResponse, error) {
	partitionId := zenflake.GetPartitionId(req.GetProcessInstanceKey())
	queries := s.controller.PartitionQueries(ctx, partitionId)
	if queries == nil {
		err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
		return &proto.GetProcessInstanceJobsResponse{Error: err.ToProtoError()}, nil
	}
	result, err := queries.FindProcessInstanceJobs(ctx, sql.FindProcessInstanceJobsParams{
		Offset:             int64(req.GetSize()) * int64(req.GetPage()-1),
		Size:               int64(req.GetSize()),
		ProcessInstanceKey: req.GetProcessInstanceKey(),
	})
	if err != nil {
		err := partition.FailureOf(err, fmt.Errorf("failed to find process instance jobs for instance %d", req.GetProcessInstanceKey()))
		return &proto.GetProcessInstanceJobsResponse{Error: err.ToProtoError()}, nil
	}
	jobs := make([]*proto.Job, len(result))
	totalCount := int32(0)
	if len(result) > 0 {
		totalCount = int32(result[0].TotalCount)
	}
	for i, row := range result {
		job, err := jobToProto(row.Job)
		if err != nil {
			zerr := zenerr.TechnicalError(err)
			return &proto.GetProcessInstanceJobsResponse{Error: zerr.ToProtoError()}, nil
		}
		jobs[i] = job
	}
	return &proto.GetProcessInstanceJobsResponse{
		Jobs:       jobs,
		TotalCount: &totalCount,
	}, nil
}

func (s *Server) AssignJobToAssignee(ctx context.Context, req *proto.AssignJobToAssigneeRequest) (*proto.AssignJobToAssigneeResponse, error) {
	partitionId := zenflake.GetPartitionId(req.GetKey())
	engine := s.controller.PartitionEngine(ctx, partitionId)
	if engine == nil {
		err := zenerr.Unavailable(fmt.Errorf("engine for partition %d not found", partitionId))
		return &proto.AssignJobToAssigneeResponse{Error: err.ToProtoError()}, nil
	}
	assignee := req.GetAssignee()
	var assigneePtr *string
	if assignee != "" {
		assigneePtr = &assignee
	}
	if err := engine.JobAssignByKey(ctx, req.GetKey(), assigneePtr); err != nil {
		var zerr *zenerr.ZenError
		if isErrNotFound(err) {
			zerr = zenerr.NotFound(fmt.Errorf("job %d not found: %w", req.GetKey(), err))
		} else {
			zerr = partition.Failure(fmt.Errorf("failed to assign job %d: %w", req.GetKey(), err))
		}
		return &proto.AssignJobToAssigneeResponse{Error: zerr.ToProtoError()}, nil
	}
	return &proto.AssignJobToAssigneeResponse{}, nil
}

func (s *Server) GetFlowElementHistory(ctx context.Context, req *proto.GetFlowElementHistoryRequest) (*proto.GetFlowElementHistoryResponse, error) {
	partitionId := zenflake.GetPartitionId(req.GetProcessInstanceKey())
	queries := s.controller.PartitionQueries(ctx, partitionId)
	if queries == nil {
		err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
		return &proto.GetFlowElementHistoryResponse{Error: err.ToProtoError()}, nil
	}
	flowElements, err := queries.FindFlowElementInstances(ctx, sql.FindFlowElementInstancesParams{
		Sort:               sql.ToNullString(req.Sort),
		ProcessInstanceKey: *req.ProcessInstanceKey,
		Offset:             int64(req.GetSize()) * int64(req.GetPage()-1),
		Limit:              int64(req.GetSize()),
	})
	if err != nil {
		err := partition.FailureOf(err, fmt.Errorf("failed to find flow element history for instance %d", req.GetProcessInstanceKey()))
		return &proto.GetFlowElementHistoryResponse{Error: err.ToProtoError()}, nil
	}

	result := make([]*proto.FlowElement, len(flowElements))
	totalCount := int32(0)
	if len(flowElements) > 0 {
		totalCount = int32(flowElements[0].TotalCount)
	}
	for i, flowElement := range flowElements {
		var completedAt *int64
		if flowElement.CompletedAt.Valid {
			ms := flowElement.CompletedAt.Int64
			completedAt = &ms
		}
		result[i] = &proto.FlowElement{
			Key:                &flowElement.Key,
			ElementId:          &flowElement.ElementID,
			ElementType:        &flowElement.ElementType,
			ProcessInstanceKey: &flowElement.ProcessInstanceKey,
			CreatedAt:          &flowElement.CreatedAt,
			CompletedAt:        completedAt,
			InputVariables:     []byte(flowElement.InputVariables),
			OutputVariables:    []byte(flowElement.OutputVariables),
		}
	}

	return &proto.GetFlowElementHistoryResponse{
		Flow:       result,
		TotalCount: new(totalCount),
	}, nil
}

// GetJobs returns a paginated set of jobs across the requested partitions, filtered by the request criteria.
func (s *Server) GetJobs(ctx context.Context, req *proto.GetJobsRequest) (*proto.GetJobsResponse, error) {
	resp := make([]*proto.PartitionedJobs, 0, len(req.Partitions))
	for _, partitionId := range req.Partitions {
		queries := s.controller.PartitionQueries(ctx, partitionId)
		if queries == nil {
			err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
			return &proto.GetJobsResponse{Error: err.ToProtoError()}, nil
		}

		dbJobs, err := queries.FindJobs(ctx, sql.FindJobsParams{
			State:              sql.ToNullInt64(req.State),
			Type:               sql.ToNullString(req.JobType),
			Assignee:           sql.ToNullString(req.Assignee),
			ProcessInstanceKey: sql.ToNullInt64(req.ProcessInstanceKey),
			Sort:               sql.ToNullString(req.Sort),
			Offset:             int64(req.GetSize()) * int64(req.GetPage()-1),
			Limit:              int64(req.GetSize()),
		})
		if err != nil {
			err := partition.Failure(fmt.Errorf("failed to find jobs list %w", err))
			return &proto.GetJobsResponse{Error: err.ToProtoError()}, nil
		}

		partitionJobs := make([]*proto.Job, len(dbJobs))

		totalCount := int32(0)
		for i, row := range dbJobs {
			if i == 0 {
				// a partition's jobs have no bound of their own: a count beyond the page metadata's int32 saturates
				count := row.TotalCount
				if count > math.MaxInt32 {
					count = math.MaxInt32
				}
				totalCount = int32(count)
			}
			job, err := jobToProto(row.Job)
			if err != nil {
				zerr := zenerr.TechnicalError(err)
				return &proto.GetJobsResponse{Error: zerr.ToProtoError()}, nil
			}
			partitionJobs[i] = job
		}

		resp = append(resp, &proto.PartitionedJobs{
			PartitionId: &partitionId,
			Jobs:        partitionJobs,
			TotalCount:  new(totalCount),
		})
	}
	return &proto.GetJobsResponse{
		Partitions: resp,
	}, nil
}

// GetJob returns a single job by its key.
func (s *Server) GetJob(ctx context.Context, req *proto.GetJobRequest) (*proto.GetJobResponse, error) {
	partitionId := zenflake.GetPartitionId(req.GetJobKey())
	queries := s.controller.PartitionQueries(ctx, partitionId)
	if queries == nil {
		err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
		return &proto.GetJobResponse{Error: err.ToProtoError()}, nil
	}

	job, err := queries.FindJobByJobKey(ctx, *req.JobKey)

	if err != nil {
		var zerr *zenerr.ZenError
		if isErrNotFound(err) {
			zerr = zenerr.NotFound(fmt.Errorf("job %d not found", req.GetJobKey()))
		} else {
			zerr = partition.Failure(fmt.Errorf("failed to get job %d: %w", req.GetJobKey(), err))
		}
		return &proto.GetJobResponse{Error: zerr.ToProtoError()}, nil
	}

	protoJob, err := jobToProto(job)
	if err != nil {
		zerr := zenerr.TechnicalError(err)
		return &proto.GetJobResponse{Error: zerr.ToProtoError()}, nil
	}
	return &proto.GetJobResponse{Job: protoJob}, nil
}

// jobToProto maps a job row onto the wire; a NULL column stays absent.
func jobToProto(job sql.Job) (*proto.Job, error) {
	var outputVariables []byte
	if job.OutputVariables.Valid {
		outputVariables = []byte(job.OutputVariables.String)
	}
	headers, err := sql.JobHeadersFromJSON(job.Headers)
	if err != nil {
		return nil, fmt.Errorf("failed to parse headers for job %d: %w", job.Key, err)
	}
	return &proto.Job{
		Key:                new(job.Key),
		ElementInstanceKey: new(job.ElementInstanceKey),
		ElementId:          new(job.ElementID),
		ProcessInstanceKey: new(job.ProcessInstanceKey),
		Type:               new(job.Type),
		ElementType:        new(job.ElementType),
		State:              new(job.State),
		CreatedAt:          new(job.CreatedAt),
		Assignee:           sql.FromNullString(job.Assignee),
		InputVariables:     []byte(job.InputVariables),
		OutputVariables:    outputVariables,
		Headers:            headers,
		Retries:            new(int32(job.Retries)),  // #nosec G115 -- the engine writes this column from an int32 field
		Attempts:           new(int32(job.Attempts)), // #nosec G115 -- the engine writes this column from an int32 field
		RetryAt:            sql.FromNullInt64(job.RetryAt),
		LastFailureMessage: sql.FromNullString(job.LastFailureMessage),
		RetryBackoff:       sql.FromNullString(job.RetryBackoff),
		DeliveryToken:      new(job.DeliveryToken),
		ListenerEventType:  sql.FromNullString(job.ListenerEventType),
	}, nil
}

// UpdateJobRetries sets the remaining retries of a job on the leader of its
// partition. It goes through the job manager like a failure, so that a batch
// the leader loaded before does not deliver a job the update postponed.
func (s *Server) UpdateJobRetries(ctx context.Context, req *proto.UpdateJobRetriesRequest) (*proto.UpdateJobRetriesResponse, error) {
	var retryAt *time.Time
	if req.RetryAt != nil {
		retryAt = new(time.UnixMilli(req.GetRetryAt()))
	}
	if err := s.jobManager.UpdateJobRetries(ctx, req.GetKey(), req.GetRetries(), retryAt); err != nil {
		return &proto.UpdateJobRetriesResponse{Error: jobRequestError(req.GetKey(), "update retries of", err).ToProtoError()}, nil
	}
	return &proto.UpdateJobRetriesResponse{}, nil
}

// MaxJobFailuresPageSize is the largest page of job failures one request
// reads. It is enforced here, at the partition, whoever asks: the REST API
// checks it first, but the RPC is reachable on its own.
const MaxJobFailuresPageSize = 1000

// GetJobFailures lists the failures without an error code of a job, newest
// first. A page below 1 or a size outside 1 to MaxJobFailuresPageSize is a
// bad request: SQLite reads a negative limit as no limit at all.
func (s *Server) GetJobFailures(ctx context.Context, req *proto.GetJobFailuresRequest) (*proto.GetJobFailuresResponse, error) {
	if page, size := req.GetPage(), req.GetSize(); page < 1 || size < 1 || size > MaxJobFailuresPageSize {
		err := zenerr.BadRequest(fmt.Errorf("page must be at least 1 and size between 1 and %d, got page %d and size %d", MaxJobFailuresPageSize, page, size))
		return &proto.GetJobFailuresResponse{Error: err.ToProtoError()}, nil
	}
	partitionID := zenflake.GetPartitionId(req.GetJobKey())
	queries := s.controller.PartitionQueries(ctx, partitionID)
	if queries == nil {
		err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionID))
		return &proto.GetJobFailuresResponse{Error: err.ToProtoError()}, nil
	}
	rows, err := queries.FindJobFailuresPage(ctx, sql.FindJobFailuresPageParams{
		JobKey: req.GetJobKey(),
		Offset: int64(req.GetSize()) * int64(req.GetPage()-1),
		Size:   int64(req.GetSize()),
	})
	if err != nil {
		zerr := partition.Failure(fmt.Errorf("failed to find failures of job %d: %w", req.GetJobKey(), err))
		return &proto.GetJobFailuresResponse{Error: zerr.ToProtoError()}, nil
	}
	count, err := queries.CountJobFailures(ctx, req.GetJobKey())
	if err != nil {
		zerr := partition.Failure(fmt.Errorf("failed to count failures of job %d: %w", req.GetJobKey(), err))
		return &proto.GetJobFailuresResponse{Error: zerr.ToProtoError()}, nil
	}
	if count == 0 {
		// an empty history reads the same for a job which never failed and
		// for a key nobody ever issued; only the first is a page
		if _, err := queries.FindJobByJobKey(ctx, req.GetJobKey()); err != nil {
			var zerr *zenerr.ZenError
			if isErrNotFound(err) {
				zerr = zenerr.NotFound(fmt.Errorf("job %d not found", req.GetJobKey()))
			} else {
				zerr = partition.Failure(fmt.Errorf("failed to get job %d: %w", req.GetJobKey(), err))
			}
			return &proto.GetJobFailuresResponse{Error: zerr.ToProtoError()}, nil
		}
	}
	// the failures of every series of attempts are kept, so their number has no
	// bound of its own: a count beyond the page metadata's int32 saturates
	if count > math.MaxInt32 {
		count = math.MaxInt32
	}
	totalCount := int32(count)
	failures := make([]*proto.JobFailure, len(rows))
	for i, row := range rows {
		failures[i] = &proto.JobFailure{
			Key:                new(row.Key),
			JobKey:             new(row.JobKey),
			ProcessInstanceKey: new(row.ProcessInstanceKey),
			Attempt:            new(int32(row.Attempt)), // #nosec G115 -- the engine writes this column from an int32 field
			FailedAt:           new(row.FailedAt),
			RetryAt:            sql.FromNullInt64(row.RetryAt),
			Message:            new(row.Message),
			IncidentKey:        sql.FromNullInt64(row.IncidentKey),
		}
	}
	return &proto.GetJobFailuresResponse{Failures: failures, TotalCount: &totalCount}, nil
}

// jobRequestError classifies the error of a request about one job: an unknown
// job, a request the engine refuses for what it asks, a job which no longer
// waits for a worker or an operator, a partition this node does not lead (any
// more), or a technical failure.
func jobRequestError(jobKey int64, action string, err error) *zenerr.ZenError {
	switch {
	case isErrNotFound(err):
		return zenerr.NotFound(fmt.Errorf("job %d not found", jobKey))
	case errors.Is(err, jobmanager.NodeIsNotALeader):
		return zenerr.Unavailable(fmt.Errorf("cannot %s job %d: this node does not lead its partition", action, jobKey))
	case errors.Is(err, bpmn.ErrInvalidJobRequest):
		return invalidJobRequestError(err)
	case errors.Is(err, bpmn.ErrJobInTerminalState), errors.Is(err, bpmn.ErrDeliverySuperseded):
		return zenerr.Conflict(err)
	}
	// a node which refuses a mutation while the cluster is restored says so itself
	var zerr *zenerr.ZenError
	if errors.As(err, &zerr) {
		return zerr
	}
	return partition.Failure(fmt.Errorf("failed to %s job %d: %w", action, jobKey, err))
}

// invalidJobRequestError is the bad request of a job request the engine
// refused for what it asks. The reason travels alone, so that the requester is
// told it as it is.
func invalidJobRequestError(err error) *zenerr.ZenError {
	var invalid *bpmn.InvalidJobRequestError
	if errors.As(err, &invalid) {
		return zenerr.BadRequest(errors.New(invalid.Reason))
	}
	return zenerr.BadRequest(err)
}

func (s *Server) GetProcessInstances(ctx context.Context, req *proto.GetProcessInstancesRequest) (*proto.GetProcessInstancesResponse, error) {
	resp := make([]*proto.PartitionedProcessInstances, 0, len(req.Partitions))
	for _, partitionId := range req.Partitions {
		queries := s.controller.PartitionQueries(ctx, partitionId)
		if queries == nil {
			err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
			return &proto.GetProcessInstancesResponse{Error: err.ToProtoError()}, nil
		}

		var filterTypeCallActivity *int64
		var filterTypeMultiInstance *int64
		var filterTypeDefault *int64
		var filterTypeSubProcess *int64

		if req.ShowChildProcesses != nil && req.GetShowChildProcesses() == true {
			filterTypeCallActivity = new(int64(runtime.ProcessTypeCallActivity))
			filterTypeMultiInstance = new(int64(runtime.ProcessTypeMultiInstance))
			filterTypeDefault = new(int64(runtime.ProcessTypeDefault))
			filterTypeSubProcess = new(int64(runtime.ProcessTypeSubProcess))
		} else {
			filterTypeDefault = new(int64(runtime.ProcessTypeDefault))
			filterTypeCallActivity = new(int64(runtime.ProcessTypeCallActivity))
		}

		instances, err := queries.FindProcessInstancesPage(ctx, sql.FindProcessInstancesPageParams{
			SortByOrder:             sql.ToNullString(req.SortByOrder),
			ProcessDefinitionKey:    req.GetDefinitionKey(),
			ParentInstanceKey:       req.GetParentKey(),
			BusinessKey:             sql.ToNullString(req.BusinessKey),
			BpmnProcessID:           sql.ToNullString(req.ProcessId),
			CreatedFrom:             sql.ToNullInt64(req.CreatedFrom),
			CreatedTo:               sql.ToNullInt64(req.CreatedTo),
			State:                   sql.ToNullInt64(req.State),
			FilterTypeCallActivity:  sql.ToNullInt64(filterTypeCallActivity),
			FilterTypeMultiInstance: sql.ToNullInt64(filterTypeMultiInstance),
			FilterTypeDefault:       sql.ToNullInt64(filterTypeDefault),
			FilterTypeSubProcess:    sql.ToNullInt64(filterTypeSubProcess),
			Offset:                  int64(req.GetSize()) * int64(req.GetPage()-1),
			Size:                    int64(req.GetSize()),
			ActivityID:              sql.ToNullString(req.ActivityId),
		})
		if err != nil {
			err := partition.FailureOf(err, fmt.Errorf("failed to find process instances with definition key %d", req.DefinitionKey))
			return &proto.GetProcessInstancesResponse{Error: err.ToProtoError()}, nil
		}
		totalCount := int32(0)
		if len(instances) > 0 {
			totalCount = int32(instances[0].TotalCount)
		}
		procInstances := make([]*proto.ProcessInstance, len(instances))

		parentTokenKeys := make([]int64, 0, len(instances))
		for _, inst := range instances {
			parentTokenKeys = append(parentTokenKeys, inst.ParentProcessExecutionToken.Int64)
		}
		parentTokens, err := queries.GetTokens(ctx, parentTokenKeys)
		if err != nil {
			err := partition.FailureOf(err, fmt.Errorf("failed to find parent tokens of process instances with definition key %d", req.DefinitionKey))
			return &proto.GetProcessInstancesResponse{Error: err.ToProtoError()}, nil
		}
		parentTokensMap := make(map[int64]sql.ExecutionToken, len(parentTokens))
		for i := range parentTokens {
			parentTokensMap[parentTokens[i].Key] = parentTokens[i]
		}

		for i := range instances {
			var businessKey *string
			if instances[i].BusinessKey.Valid {
				businessKey = &instances[i].BusinessKey.String
			}

			var parentInstanceKey *int64
			if instances[i].ParentProcessExecutionToken.Valid {
				parentInstanceKey = new(parentTokensMap[instances[i].ParentProcessExecutionToken.Int64].ProcessInstanceKey)
			}

			procInstances[i] = &proto.ProcessInstance{
				Key:               &instances[i].Key,
				ProcessId:         &instances[i].BpmnProcessID,
				Variables:         []byte(instances[i].Variables),
				State:             new(instances[i].State),
				CreatedAt:         &instances[i].CreatedAt,
				DefinitionKey:     &instances[i].ProcessDefinitionKey,
				ParentInstanceKey: parentInstanceKey,
				BusinessKey:       businessKey,
				Type:              new(instances[i].ProcessType),
				IncidentCount:     new(instances[i].IncidentCount),
				Version:           new(instances[i].Version),
				VersionTag:        &instances[i].VersionTag,
			}
		}
		resp = append(resp, &proto.PartitionedProcessInstances{
			PartitionId: &partitionId,
			Instances:   procInstances,
			TotalCount:  new(totalCount),
		})
	}
	return &proto.GetProcessInstancesResponse{
		Partitions: resp,
	}, nil
}

func (s *Server) GetChildProcessInstances(ctx context.Context, req *proto.GetChildProcessInstancesRequest) (*proto.GetChildProcessInstancesResponse, error) {
	partitionId := zenflake.GetPartitionId(req.GetParentInstanceKey())
	queries := s.controller.PartitionQueries(ctx, partitionId)
	if queries == nil {
		err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
		return &proto.GetChildProcessInstancesResponse{Error: err.ToProtoError()}, nil
	}

	instances, err := queries.FindChildProcessInstancesPage(ctx, sql.FindChildProcessInstancesPageParams{
		SortByOrder:             sql.ToNullString(req.SortByOrder),
		ParentInstanceKey:       req.GetParentInstanceKey(),
		State:                   sql.ToNullInt64(req.State),
		FilterTypeCallActivity:  int64(runtime.ProcessTypeCallActivity),
		FilterTypeMultiInstance: int64(runtime.ProcessTypeMultiInstance),
		FilterTypeSubProcess:    int64(runtime.ProcessTypeSubProcess),
		Offset:                  int64(req.GetSize()) * int64(req.GetPage()-1),
		Size:                    int64(req.GetSize()),
	})
	if err != nil {
		zerr := partition.Failure(fmt.Errorf("failed to find child process instances with key %d: %w", req.GetParentInstanceKey(), err))
		return &proto.GetChildProcessInstancesResponse{Error: zerr.ToProtoError()}, nil
	}
	totalCount := int32(0)
	if len(instances) > 0 {
		totalCount = int32(instances[0].TotalCount)
	}

	parentInstanceKey := req.GetParentInstanceKey()
	procInstances := make([]*proto.ProcessInstance, len(instances))
	for i := range instances {
		var businessKey *string
		if instances[i].BusinessKey.Valid {
			businessKey = &instances[i].BusinessKey.String
		}

		procInstances[i] = &proto.ProcessInstance{
			Key:               &instances[i].Key,
			ProcessId:         &instances[i].BpmnProcessID,
			Variables:         []byte(instances[i].Variables),
			State:             new(instances[i].State),
			CreatedAt:         &instances[i].CreatedAt,
			DefinitionKey:     &instances[i].ProcessDefinitionKey,
			ParentInstanceKey: &parentInstanceKey,
			BusinessKey:       businessKey,
			Type:              new(instances[i].ProcessType),
			IncidentCount:     new(instances[i].IncidentCount),
			Version:           new(instances[i].Version),
			VersionTag:        &instances[i].VersionTag,
		}
	}

	return &proto.GetChildProcessInstancesResponse{
		Instances:  procInstances,
		TotalCount: new(totalCount),
	}, nil
}

func (s *Server) PublishMessageStartProcessInstance(ctx context.Context, req *proto.PublishMessageStartProcessInstanceRequest) (*proto.PublishMessageStartProcessInstanceResponse, error) {
	engine := s.GetRandomEngine(ctx)
	if engine == nil {
		err := zenerr.Unavailable(fmt.Errorf("no engine available on this node"))
		return &proto.PublishMessageStartProcessInstanceResponse{Error: err.ToProtoError()}, nil
	}

	vars := map[string]any{}
	if len(req.Variables) > 0 {
		if err := json.Unmarshal(req.Variables, &vars); err != nil {
			zerr := zenerr.BadRequest(fmt.Errorf("failed to unmarshal input variables for message %s: %w", req.GetMessageName(), err))
			return &proto.PublishMessageStartProcessInstanceResponse{Error: zerr.ToProtoError()}, nil
		}
	}

	if req.HistoryTTL != nil {
		ctx = appcontext.WithHistoryTTL(ctx, types.TTL(*req.HistoryTTL))
	}

	if _, err := engine.PublishMessageByName(ctx, req.GetMessageName(), nil, vars); err != nil {
		var zerr *zenerr.ZenError
		if isErrNotFound(err) {
			zerr = zenerr.NotFound(fmt.Errorf("message subscription with messageName %s not found", req.GetMessageName()))
		} else {
			zerr = partition.Failure(fmt.Errorf("failed to publish message event with messageName %s: %w", req.GetMessageName(), err))
		}
		return &proto.PublishMessageStartProcessInstanceResponse{Error: zerr.ToProtoError()}, nil
	}

	return &proto.PublishMessageStartProcessInstanceResponse{}, nil
}

func (s *Server) PublishMessage(ctx context.Context, req *proto.PublishMessageRequest) (*proto.PublishMessageResponse, error) {
	partitionId := zenflake.GetPartitionId(req.GetKey())
	engine := s.controller.PartitionEngine(ctx, partitionId)
	if engine == nil {
		err := zenerr.Unavailable(fmt.Errorf("engine with partition %d was not found", partitionId))
		return &proto.PublishMessageResponse{Error: err.ToProtoError()}, nil
	}

	vars := map[string]any{}
	if err := json.Unmarshal(req.GetVariables(), &vars); err != nil {
		zerr := zenerr.TechnicalError(fmt.Errorf("failed to unmarshal message input variables: %w", err))
		return &proto.PublishMessageResponse{Error: zerr.ToProtoError()}, nil
	}

	if req.HistoryTTL != nil {
		ctx = appcontext.WithHistoryTTL(ctx, types.TTL(*req.HistoryTTL))
	}

	result, err := engine.PublishMessageByKey(ctx, req.GetKey(), vars)
	if err != nil {
		return &proto.PublishMessageResponse{Error: publishMessageFailure(req.GetKey(), err).ToProtoError()}, nil
	}

	return publishMessageResponse(result), nil
}

func publishMessageResponse(result bpmn.PublishMessageResult) *proto.PublishMessageResponse {
	var outcome proto.PublishMessageOutcome
	switch result.Outcome {
	case bpmn.PublishMessageOutcomeStarted:
		outcome = proto.PublishMessageOutcome_PUBLISH_MESSAGE_OUTCOME_STARTED
	case bpmn.PublishMessageOutcomeCorrelated:
		outcome = proto.PublishMessageOutcome_PUBLISH_MESSAGE_OUTCOME_CORRELATED
	default:
		return &proto.PublishMessageResponse{}
	}
	return &proto.PublishMessageResponse{ProcessInstanceKey: &result.ProcessInstanceKey, Outcome: &outcome}
}

// publishMessageFailure tells a publisher why its message was refused. The end of the instance or the archival
// of the definition can take the subscription away while the message is published, which is then not found.
func publishMessageFailure(subscriptionKey int64, err error) *zenerr.ZenError {
	if isErrNotFound(err) || errors.Is(err, bpmn.ErrInstanceAlreadyTerminal) || errors.Is(err, bpmn.ErrProcessDefinitionArchived) {
		return zenerr.NotFound(fmt.Errorf("message subscription for key %d not found", subscriptionKey))
	}
	return partition.Failure(fmt.Errorf("failed to publish message event %d: %w", subscriptionKey, err))
}

func (s *Server) SetMessageSubscriptionPointer(ctx context.Context, req *proto.SetMessageSubscriptionPointerRequest) (*proto.SetMessageSubscriptionPointerResponse, error) {
	partition := s.controller.GetPartition(ctx, req.GetPartitionId())
	if partition == nil {
		err := status.Errorf(codes.Unavailable, "node for partition %d was not found", req.GetPartitionId())
		return &proto.SetMessageSubscriptionPointerResponse{
			Error: &proto.ErrorResult{
				Code:    nil,
				Message: new(err.Error()),
			},
		}, err
	}

	partitionId := s.store.ClusterState().GetPartitionIdForMessageSubscriptionPointer(req.GetName(), req.GetCorrelationKey())
	if partition.PartitionId == partitionId && partition.IsLeader(ctx) {
		err := partition.DB.Queries.SaveMessageSubscriptionPointer(ctx, sql.SaveMessageSubscriptionPointerParams{
			State:                  req.GetState(),
			CreatedAt:              req.GetCreatedAt(),
			Name:                   req.GetName(),
			CorrelationKey:         req.GetCorrelationKey(),
			MessageSubscriptionKey: req.GetMessageSubscriptionKey(),
		})
		if err != nil {
			err := partitionRPCFailure(fmt.Errorf("failed to save message subscription pointer for message subscription name:%s correlationId:%s : %w", req.GetName(), req.GetCorrelationKey(), err))
			return &proto.SetMessageSubscriptionPointerResponse{
				Error: &proto.ErrorResult{
					Code:    nil,
					Message: new(err.Error()),
				},
			}, err
		}
	} else {
		err := status.Errorf(codes.Unavailable, "node is not a leader for partition %d", req.GetPartitionId())
		return &proto.SetMessageSubscriptionPointerResponse{
			Error: &proto.ErrorResult{
				Code:    nil,
				Message: new(err.Error()),
			},
		}, err
	}
	return &proto.SetMessageSubscriptionPointerResponse{}, nil
}

func (s *Server) FindActiveMessage(ctx context.Context, req *proto.FindActiveMessageRequest) (*proto.FindActiveMessageResponse, error) {
	partitionId := zenflake.GetPartitionId(req.GetMessageSubscriptionKey())
	queries := s.controller.PartitionQueries(ctx, partitionId)
	if queries == nil {
		err := status.Errorf(codes.Unavailable, "failed to find partition %d", partitionId)
		return &proto.FindActiveMessageResponse{
			Error: &proto.ErrorResult{
				Code:    nil,
				Message: new(err.Error()),
			},
		}, err
	}

	messageSub, err := queries.GetMessageSubscriptionByKey(ctx, sql.GetMessageSubscriptionByKeyParams{
		Key:   req.GetMessageSubscriptionKey(),
		State: int64(runtime.ActivityStateActive),
	})
	if err != nil {
		if isErrNotFound(err) {
			notFoundErr := fmt.Errorf("message subscription %d was not found in partition %d", req.GetMessageSubscriptionKey(), partitionId)
			return &proto.FindActiveMessageResponse{
				Error: &proto.ErrorResult{
					Code:    nil,
					Message: new(notFoundErr.Error()),
				},
			}, status.Error(codes.NotFound, notFoundErr.Error())
		}
		err := partitionRPCFailure(fmt.Errorf("failed to find message subscription %d in partition %d: %w", req.GetMessageSubscriptionKey(), partitionId, err))
		return &proto.FindActiveMessageResponse{
			Error: &proto.ErrorResult{
				Code:    nil,
				Message: new(err.Error()),
			},
		}, err
	}

	// Re-assert the caller-supplied (name, correlationKey) on the server side. The key alone is enough to look up the row,
	// but we still validate the caller's view to guard against accidental mis-routing or a stale client cache.
	if reqName := req.GetName(); reqName != "" && reqName != messageSub.Name {
		mismatchErr := fmt.Errorf("message subscription %d has name %q but request specified %q", req.GetMessageSubscriptionKey(), messageSub.Name, reqName)
		return &proto.FindActiveMessageResponse{
			Error: &proto.ErrorResult{
				Code:    nil,
				Message: new(mismatchErr.Error()),
			},
		}, status.Error(codes.FailedPrecondition, mismatchErr.Error())
	}
	if reqCK := req.GetCorrelationKey(); reqCK != "" {
		storedCK := ""
		if messageSub.CorrelationKey.Valid {
			storedCK = messageSub.CorrelationKey.String
		}
		if storedCK != reqCK {
			mismatchErr := fmt.Errorf("message subscription %d has correlation key %q but request specified %q", req.GetMessageSubscriptionKey(), storedCK, reqCK)
			return &proto.FindActiveMessageResponse{
				Error: &proto.ErrorResult{
					Code:    nil,
					Message: new(mismatchErr.Error()),
				},
			}, status.Error(codes.FailedPrecondition, mismatchErr.Error())
		}
	}
	return &proto.FindActiveMessageResponse{
		Key:                  &messageSub.Key,
		ElementId:            &messageSub.ElementID,
		ProcessDefinitionKey: &messageSub.ProcessDefinitionKey,
		ProcessInstanceKey:   sql.FromNullInt64(messageSub.ProcessInstanceKey),
		Name:                 &messageSub.Name,
		State:                &messageSub.State,
		CorrelationKey:       sql.FromNullString(messageSub.CorrelationKey),
		ExecutionToken:       sql.FromNullInt64(messageSub.ExecutionToken),
	}, nil
}

func (s *Server) GetIncidents(ctx context.Context, req *proto.GetIncidentsRequest) (*proto.GetIncidentsResponse, error) {
	partitionId := zenflake.GetPartitionId(req.GetProcessInstanceKey())
	queries := s.controller.PartitionQueries(ctx, partitionId)
	if queries == nil {
		err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
		return &proto.GetIncidentsResponse{Error: err.ToProtoError()}, nil
	}

	incidents, err := queries.FindIncidentsPageByProcessInstanceKey(ctx, sql.FindIncidentsPageByProcessInstanceKeyParams{
		ProcessInstanceKey: req.GetProcessInstanceKey(),
		State:              sql.ToNullString(req.State),
		Offset:             int64(req.GetSize()) * int64(req.GetPage()-1),
		Size:               int64(req.GetSize()),
	})

	if err != nil {
		err := partition.FailureOf(err, fmt.Errorf("failed to find incidents for instance %d", req.GetProcessInstanceKey()))
		return &proto.GetIncidentsResponse{Error: err.ToProtoError()}, nil
	}
	var totalCount int32

	if len(incidents) > 0 {
		totalCount = int32(incidents[0].TotalCount)
	}

	results := make([]*proto.Incident, len(incidents))
	for i, incident := range incidents {
		results[i] = &proto.Incident{
			Key:                &incident.Key,
			ElementInstanceKey: &incident.ElementInstanceKey,
			ElementId:          &incident.ElementID,
			ProcessInstanceKey: &incident.ProcessInstanceKey,
			Message:            &incident.Message,
			CreatedAt:          &incident.CreatedAt,
			ResolvedAt: func() *int64 {
				if incident.ResolvedAt.Valid {
					return &incident.ResolvedAt.Int64
				}
				return nil
			}(),
			ExecutionToken: &incident.ExecutionToken,
			JobKey:         sql.FromNullInt64(incident.JobKey),
		}
	}
	return &proto.GetIncidentsResponse{
		Incidents:  results,
		TotalCount: &totalCount,
	}, nil
}

func (s *Server) GetProcessInstanceMessageSubscriptions(ctx context.Context, req *proto.GetProcessInstanceMessageSubscriptionsRequest) (*proto.GetProcessInstanceMessageSubscriptionsResponse, error) {
	resp := make([]*proto.PartitionedMessageSubscriptions, 0, len(req.Partitions))
	partitionIds := req.GetPartitions()
	if len(partitionIds) == 0 {
		partitionIds = []uint32{zenflake.GetPartitionId(req.GetProcessInstanceKey())}
	}
	for _, partitionId := range partitionIds {
		queries := s.controller.PartitionQueries(ctx, partitionId)
		if queries == nil {
			err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
			return &proto.GetProcessInstanceMessageSubscriptionsResponse{Error: err.ToProtoError()}, nil
		}
		result, err := queries.FindProcessInstanceMessageSubscriptionsPage(ctx, sql.FindProcessInstanceMessageSubscriptionsPageParams{
			ProcessInstanceKey: sql.ToNullInt64(req.ProcessInstanceKey),
			State:              sql.ToNullInt64(req.State),
			Offset:             int64(req.GetSize()) * int64(max(req.GetPage(), 1)-1),
			Size:               int64(req.GetSize()),
		})
		if err != nil {
			e := partition.FailureOf(err, fmt.Errorf("failed to find message subscriptions for instance %d", req.GetProcessInstanceKey()))
			return &proto.GetProcessInstanceMessageSubscriptionsResponse{Error: e.ToProtoError()}, nil
		}
		totalCount := int32(0)
		items := make([]*proto.ProtoMessageSubscription, len(result))
		if len(result) > 0 {
			totalCount = int32(result[0].TotalCount)
		}
		for i, sub := range result {
			var piKey *int64
			if sub.ProcessInstanceKey.Valid {
				v := sub.ProcessInstanceKey.Int64
				piKey = &v
			}
			var coKey *string
			if sub.CorrelationKey.Valid {
				v := sub.CorrelationKey.String
				coKey = &v
			}
			var elementInstanceKey *int64
			if sub.ElementInstanceKey.Valid {
				v := sub.ElementInstanceKey.Int64
				elementInstanceKey = new(v)
			}
			items[i] = &proto.ProtoMessageSubscription{
				Key:                  &sub.Key,
				ElementId:            &sub.ElementID,
				ProcessDefinitionKey: &sub.ProcessDefinitionKey,
				ProcessInstanceKey:   piKey,
				MessageName:          &sub.Name,
				CorrelationKey:       coKey,
				State:                new(sub.State),
				CreatedAt:            &sub.CreatedAt,
				ElementInstanceKey:   elementInstanceKey,
			}
		}
		resp = append(resp, &proto.PartitionedMessageSubscriptions{
			PartitionId: &partitionId,
			Items:       items,
			TotalCount:  new(totalCount),
		})
	}
	return &proto.GetProcessInstanceMessageSubscriptionsResponse{Partitions: resp}, nil
}

func (s *Server) GetProcessInstanceTimerSubscriptions(ctx context.Context, req *proto.GetProcessInstanceTimerSubscriptionsRequest) (*proto.GetProcessInstanceTimerSubscriptionsResponse, error) {
	partitionId := zenflake.GetPartitionId(req.GetProcessInstanceKey())
	queries := s.controller.PartitionQueries(ctx, partitionId)
	if queries == nil {
		err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
		return &proto.GetProcessInstanceTimerSubscriptionsResponse{Error: err.ToProtoError()}, nil
	}
	timerStateFilter := req.State
	stateFilter := sql.ToNullInt64(timerStateFilter)
	result, err := queries.FindProcessInstanceTimersPage(ctx, sql.FindProcessInstanceTimersPageParams{
		ProcessInstanceKey: sql.ToNullInt64(req.ProcessInstanceKey),
		State:              stateFilter,
		Offset:             int64(req.GetSize()) * int64(max(req.GetPage(), 1)-1),
		Size:               int64(req.GetSize()),
	})
	if err != nil {
		e := partition.FailureOf(err, fmt.Errorf("failed to find timer subscriptions for instance %d", req.GetProcessInstanceKey()))
		return &proto.GetProcessInstanceTimerSubscriptionsResponse{Error: e.ToProtoError()}, nil
	}
	var totalCount int32
	if len(result) > 0 {
		totalCount = int32(result[0].TotalCount)
	}
	items := make([]*proto.ProtoTimerSubscription, len(result))
	for i, t := range result {
		activityState, stateErr := timerStateToActivityState(t.State)
		if stateErr != nil {
			e := zenerr.TechnicalError(stateErr)
			return &proto.GetProcessInstanceTimerSubscriptionsResponse{Error: e.ToProtoError()}, nil
		}
		var dueAt *int64
		if t.DueAt != 0 {
			v := t.DueAt
			dueAt = &v
		}
		var piKey *int64
		if t.ProcessInstanceKey.Valid {
			v := t.ProcessInstanceKey.Int64
			piKey = &v
		}
		var elementInstanceKey *int64
		if t.ElementInstanceKey.Valid {
			v := t.ElementInstanceKey.Int64
			elementInstanceKey = new(v)
		}
		items[i] = &proto.ProtoTimerSubscription{
			Key:                  &t.Key,
			ElementId:            &t.ElementID,
			ProcessDefinitionKey: &t.ProcessDefinitionKey,
			ProcessInstanceKey:   piKey,
			State:                new(activityState),
			CreatedAt:            &t.CreatedAt,
			DueAt:                dueAt,
			ElementInstanceKey:   elementInstanceKey,
		}
	}
	return &proto.GetProcessInstanceTimerSubscriptionsResponse{
		Items:      items,
		TotalCount: new(totalCount),
	}, nil
}

// AdvanceTimers moves the due dates of the waiting timers of the partition the
// request addresses, which this node must lead (see bpmn.Engine.AdvanceTimers).
// With check_only it tells whether it would, and moves nothing.
func (s *Server) AdvanceTimers(ctx context.Context, req *proto.AdvanceTimersRequest) (*proto.AdvanceTimersResponse, error) {
	engine := s.controller.PartitionEngine(ctx, req.GetPartitionId())
	if engine == nil {
		err := zenerr.Unavailable(fmt.Errorf("engine with partition %d was not found", req.GetPartitionId()))
		return &proto.AdvanceTimersResponse{Error: err.ToProtoError()}, nil
	}
	if req.GetCheckOnly() {
		if err := engine.CheckAdvanceTimers(ctx, req.ProcessInstanceKey); err != nil {
			return &proto.AdvanceTimersResponse{Error: advanceTimersError(err).ToProtoError()}, nil
		}
		return &proto.AdvanceTimersResponse{}, nil
	}
	advanced, err := engine.AdvanceTimers(ctx, time.Duration(req.GetDurationMs())*time.Millisecond, req.ProcessInstanceKey)
	if err != nil {
		return &proto.AdvanceTimersResponse{Error: advanceTimersError(err).ToProtoError()}, nil
	}
	return &proto.AdvanceTimersResponse{AdvancedTimers: &advanced}, nil
}

func advanceTimersError(err error) *zenerr.ZenError {
	switch {
	case errors.Is(err, bpmn.ErrTestModeDisabled):
		return zenerr.Forbidden(err)
	case isErrNotFound(err):
		return zenerr.NotFound(err)
	case errors.Is(err, bpmn.ErrTimersNotRunning), errors.Is(err, partition.ErrPartitionFenced):
		return zenerr.Unavailable(err)
	default:
		return partition.Failure(err)
	}
}

func (s *Server) GetProcessInstanceErrorSubscriptions(ctx context.Context, req *proto.GetProcessInstanceErrorSubscriptionsRequest) (*proto.GetProcessInstanceErrorSubscriptionsResponse, error) {
	partitionId := zenflake.GetPartitionId(req.GetProcessInstanceKey())
	queries := s.controller.PartitionQueries(ctx, partitionId)
	if queries == nil {
		err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
		return &proto.GetProcessInstanceErrorSubscriptionsResponse{Error: err.ToProtoError()}, nil
	}
	errorStateFilter := req.State
	stateFilter := sql.ToNullInt64(errorStateFilter)
	result, err := queries.FindProcessInstanceErrorSubscriptionsPage(ctx, sql.FindProcessInstanceErrorSubscriptionsPageParams{
		ProcessInstanceKey: req.GetProcessInstanceKey(),
		State:              stateFilter,
		Offset:             int64(req.GetSize()) * int64(max(req.GetPage(), 1)-1),
		Size:               int64(req.GetSize()),
	})
	if err != nil {
		e := partition.FailureOf(err, fmt.Errorf("failed to find error subscriptions for instance %d", req.GetProcessInstanceKey()))
		return &proto.GetProcessInstanceErrorSubscriptionsResponse{Error: e.ToProtoError()}, nil
	}
	var totalCount int32
	if len(result) > 0 {
		totalCount = int32(result[0].TotalCount)
	}
	items := make([]*proto.ProtoErrorSubscription, len(result))
	for i, sub := range result {
		activityState, stateErr := errorStateToActivityState(sub.State)
		if stateErr != nil {
			e := zenerr.TechnicalError(stateErr)
			return &proto.GetProcessInstanceErrorSubscriptionsResponse{Error: e.ToProtoError()}, nil
		}
		var errorCode *string
		if sub.ErrorCode.Valid {
			v := sub.ErrorCode.String
			errorCode = &v
		}
		items[i] = &proto.ProtoErrorSubscription{
			Key:                  &sub.Key,
			ElementInstanceKey:   &sub.ElementInstanceKey,
			ElementId:            &sub.ElementID,
			ProcessDefinitionKey: &sub.ProcessDefinitionKey,
			ProcessInstanceKey:   &sub.ProcessInstanceKey,
			ErrorCode:            errorCode,
			State:                new(activityState),
			CreatedAt:            &sub.CreatedAt,
		}
	}
	return &proto.GetProcessInstanceErrorSubscriptionsResponse{
		Items:      items,
		TotalCount: new(totalCount),
	}, nil
}

func (s *Server) ResolveIncident(ctx context.Context, req *proto.ResolveIncidentRequest) (*proto.ResolveIncidentResponse, error) {
	// checked here as well as in the REST layer, since the RPC is reachable on
	// its own: dropping the retryAt would hand the job out earlier than asked
	if req.RetryAt != nil && req.Retries == nil {
		err := zenerr.BadRequest(errors.New("retryAt can only be given together with retries"))
		return &proto.ResolveIncidentResponse{Error: err.ToProtoError()}, nil
	}
	partitionId := zenflake.GetPartitionId(req.GetIncidentKey())
	engine := s.controller.PartitionEngine(ctx, partitionId)
	if engine == nil {
		err := zenerr.Unavailable(fmt.Errorf("engine with partition %d was not found", partitionId))
		return &proto.ResolveIncidentResponse{Error: err.ToProtoError()}, nil
	}
	var options []bpmn.ResolveIncidentOption
	if s.jobManager != nil {
		// the resolution may move the job into a backoff, which a delivery of
		// the job about to leave must not overtake
		options = append(options, bpmn.WithJobChangeFence(s.jobManager.BeginJobChange))
	}
	if req.Retries != nil {
		var retryAt *time.Time
		if req.RetryAt != nil {
			retryAt = new(time.UnixMilli(req.GetRetryAt()))
		}
		options = append(options, bpmn.WithJobRetries(req.GetRetries(), retryAt))
	}
	if err := engine.ResolveIncident(ctx, req.GetIncidentKey(), options...); err != nil {
		return &proto.ResolveIncidentResponse{Error: resolveIncidentError(req.GetIncidentKey(), err).ToProtoError()}, nil
	}
	return &proto.ResolveIncidentResponse{}, nil
}

// resolveIncidentError classifies the error of a resolution: an unknown
// incident, retries given with it which the engine refuses, a conflict with
// the state of the incident or its job (resolved already, retries for a job
// which no longer waits, or one the state of its instance does not let be
// resolved as things stand, whose message names the way out), or a technical
// failure.
func resolveIncidentError(incidentKey int64, err error) *zenerr.ZenError {
	switch {
	case isErrNotFound(err):
		return zenerr.NotFound(err)
	case errors.Is(err, bpmn.ErrInvalidJobRequest):
		return invalidJobRequestError(err)
	case errors.Is(err, bpmn.ErrIncidentNotResolvable),
		errors.Is(err, bpmn.ErrIncidentAlreadyResolved),
		errors.Is(err, bpmn.ErrJobInTerminalState):
		return zenerr.Conflict(err)
	}
	return partition.Failure(fmt.Errorf("failed to resolve incident %d: %w", incidentKey, err))
}

func (s *Server) SubscribeJob(stream grpc.BidiStreamingServer[proto.SubscribeJobRequest, proto.SubscribeJobResponse]) error {
	return s.jobManager.AddNodeSubscription(stream)
}

func (s *Server) GetRandomEngine(ctx context.Context) *bpmn.Engine {
	engines := s.controller.Engines(ctx)
	if len(engines) == 0 {
		return nil
	}
	index := rand.Intn(len(engines))
	i := 0
	for _, engine := range engines {
		if i == index {
			return engine
		}
		i++
	}
	return nil
}

func (s *Server) GetProcessDefinitionElementStatistics(ctx context.Context, req *proto.GetProcessDefinitionElementStatisticsRequest) (*proto.GetProcessDefinitionElementStatisticsResponse, error) {
	resp := make([]*proto.PartitionedElementStatistics, 0, len(req.Partitions))
	for _, partitionId := range req.Partitions {
		queries := s.controller.PartitionQueries(ctx, partitionId)
		if queries == nil {
			err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
			return &proto.GetProcessDefinitionElementStatisticsResponse{
				Error: err.ToProtoError(),
			}, nil
		}

		rows, err := queries.GetElementStatisticsByProcessDefinitionKey(ctx, req.GetProcessDefinitionKey())
		if err != nil {
			zenErr := partition.Failure(fmt.Errorf("failed to get element statistics for process definition %d: %w", req.GetProcessDefinitionKey(), err))
			return &proto.GetProcessDefinitionElementStatisticsResponse{
				Error: zenErr.ToProtoError(),
			}, nil
		}

		statistics := make([]*proto.ElementStatisticEntry, len(rows))
		for i, row := range rows {
			statistics[i] = &proto.ElementStatisticEntry{
				ElementId:     new(row.ElementID),
				ActiveCount:   new(int32(row.ActiveCount)),   // #nosec G115 -- alwais small integer
				IncidentCount: new(int32(row.IncidentCount)), // #nosec G115 -- alwais small integer
			}
		}

		resp = append(resp, &proto.PartitionedElementStatistics{
			PartitionId: &partitionId,
			Statistics:  statistics,
		})
	}
	return &proto.GetProcessDefinitionElementStatisticsResponse{Partitions: resp}, nil
}

func (s *Server) GetProcessInstanceElementStatistics(ctx context.Context, req *proto.GetProcessInstanceElementStatisticsRequest) (*proto.GetProcessInstanceElementStatisticsResponse, error) {
	resp := make([]*proto.PartitionedElementStatistics, 0, len(req.Partitions))
	for _, partitionId := range req.Partitions {
		queries := s.controller.PartitionQueries(ctx, partitionId)
		if queries == nil {
			err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
			return &proto.GetProcessInstanceElementStatisticsResponse{
				Error: err.ToProtoError(),
			}, nil
		}

		rows, err := queries.GetElementStatisticsByProcessInstanceKey(ctx, req.GetProcessInstanceKey())
		if err != nil {
			zenErr := partition.Failure(fmt.Errorf("failed to get element statistics for process instance %d: %w", req.GetProcessInstanceKey(), err))
			return &proto.GetProcessInstanceElementStatisticsResponse{
				Error: zenErr.ToProtoError(),
			}, nil
		}

		statistics := make([]*proto.ElementStatisticEntry, len(rows))
		for i, row := range rows {
			statistics[i] = &proto.ElementStatisticEntry{
				ElementId:       new(row.ElementID),
				ActiveCount:     new(int32(row.ActiveCount)),     // #nosec G115 -- alwais small integer
				IncidentCount:   new(int32(row.IncidentCount)),   // #nosec G115 -- alwais small integer
				CompletedCount:  new(int32(row.CompletedCount)),  // #nosec G115 -- alwais small integer
				TerminatedCount: new(int32(row.TerminatedCount)), // #nosec G115 -- alwais small integer
			}
		}

		resp = append(resp, &proto.PartitionedElementStatistics{
			PartitionId: &partitionId,
			Statistics:  statistics,
		})
	}
	return &proto.GetProcessInstanceElementStatisticsResponse{Partitions: resp}, nil
}

func (s *Server) GetProcessDefinitionStatistics(ctx context.Context, req *proto.GetProcessDefinitionStatisticsRequest) (*proto.GetProcessDefinitionStatisticsResponse, error) {
	resp := make([]*proto.PartitionedProcessDefinitionStatistics, 0, len(req.Partitions))
	for _, partitionId := range req.Partitions {
		queries := s.controller.PartitionQueries(ctx, partitionId)
		if queries == nil {
			err := zenerr.Unavailable(fmt.Errorf("queries for partition %d not found", partitionId))
			return &proto.GetProcessDefinitionStatisticsResponse{
				Error: err.ToProtoError(),
			}, nil
		}

		onlyLatest := int64(0)
		if req.OnlyLatest != nil && *req.OnlyLatest {
			onlyLatest = 1
		}

		var bpmnProcessIDInJson interface{}
		if req.BpmnProcessIdIn != nil {
			b, err := json.Marshal(req.BpmnProcessIdIn)
			if err != nil {
				zenErr := zenerr.TechnicalError(fmt.Errorf("failed to marshal bpmn process id in filter: %w", err))
				return &proto.GetProcessDefinitionStatisticsResponse{
					Error: zenErr.ToProtoError(),
				}, nil
			}
			bpmnProcessIDInJson = string(b)
		}

		var definitionKeyInJson interface{}
		if req.BpmnProcessDefinitionKeyIn != nil {
			b, err := json.Marshal(req.BpmnProcessDefinitionKeyIn)
			if err != nil {
				zenErr := zenerr.TechnicalError(fmt.Errorf("failed to marshal process definition key in filter: %w", err))
				return &proto.GetProcessDefinitionStatisticsResponse{
					Error: zenErr.ToProtoError(),
				}, nil
			}
			definitionKeyInJson = string(b)
		}

		dbStats, err := queries.FindProcessDefinitionStatistics(ctx, sql.FindProcessDefinitionStatisticsParams{
			Sort:                sql.ToNullString((*string)(req.Sort)),
			Search:              sql.ToNullString(req.Search),
			OnlyLatest:          onlyLatest,
			Offset:              int64(req.GetSize()) * int64(req.GetPage()-1),
			Limit:               int64(req.GetSize()),
			BpmnProcessIDInJson: bpmnProcessIDInJson,
			DefinitionKeyInJson: definitionKeyInJson,
		})
		if err != nil {
			zenErr := partition.Failure(fmt.Errorf("failed to find process definition statistics: %w", err))
			return &proto.GetProcessDefinitionStatisticsResponse{
				Error: zenErr.ToProtoError(),
			}, nil
		}

		partitionStats := make([]*proto.ProcessDefinitionStatistics, len(dbStats))

		totalCount := int32(0)
		for i, stat := range dbStats {
			if i == 0 {
				totalCount = int32(stat.TotalCount)
			}

			partitionStats[i] = &proto.ProcessDefinitionStatistics{
				Key:             new(stat.Key),
				Version:         new(int32(stat.Version)), // #nosec G115 -- alwais small integer
				BpmnProcessId:   new(stat.BpmnProcessID),
				BpmnProcessName: new(stat.BpmnProcessName),
				InstanceCounts: &proto.InstanceCounts{
					Total:        new(stat.TotalInstances),
					Active:       new(int64(stat.ActiveCount)),
					Completed:    new(int64(stat.CompletedCount)),
					Terminated:   new(int64(stat.TerminatedCount)),
					Failed:       new(int64(stat.FailedCount)),
					WithIncident: new(stat.WithIncidentCount),
				},
			}
		}

		resp = append(resp, &proto.PartitionedProcessDefinitionStatistics{
			PartitionId: &partitionId,
			Statistics:  partitionStats,
			TotalCount:  new(totalCount),
		})
	}
	return &proto.GetProcessDefinitionStatisticsResponse{
		Partitions: resp,
	}, nil
}

func (s *Server) StartPprofServer(_ context.Context, _ *proto.PprofServerRequest) (*proto.PprofServerStartResult, error) {
	if s.cpuProfile.Running == true {
		err := fmt.Errorf("pprof server already running")
		return &proto.PprofServerStartResult{
			Error: &proto.ErrorResult{
				Code:    nil,
				Message: new(err.Error()),
			},
		}, err
	}

	addr, _, _ := strings.Cut(s.addr.String(), ":")

	s.cpuProfile.Server = &http.Server{
		Addr:    addr + ":6060",
		Handler: nil,
	}

	safego.Go("pprof-server", safego.DefaultLogger, func() {
		if err := s.cpuProfile.Server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("pprof server stopped unexpectedly: %s", err)
		}
	})

	s.cpuProfile.Running = true

	return &proto.PprofServerStartResult{}, nil
}

func (s *Server) StopPprofServer(context.Context, *proto.PprofServerRequest) (*proto.PprofServerStopResult, error) {
	if s.cpuProfile.Running == false {
		err := fmt.Errorf("pprof server not started")
		return &proto.PprofServerStopResult{
			Error: &proto.ErrorResult{
				Code:    nil,
				Message: new(err.Error()),
			},
		}, err
	}

	if err := s.cpuProfile.Server.Shutdown(context.Background()); err != nil {
		log.Info("shutdown failed: %s", err)
	}

	s.cpuProfile.Running = false

	return &proto.PprofServerStopResult{
		Error: nil,
	}, nil
}

func isErrNotFound(err error) bool {
	return errors.Is(err, sql.ErrNoRows) || errors.Is(err, storage.ErrNotFound)
}

func timerStateToActivityState(timerState int64) (int64, error) {
	switch runtime.TimerState(timerState) {
	case runtime.TimerStateCreated:
		return int64(runtime.ActivityStateActive), nil
	case runtime.TimerStateTriggered:
		return int64(runtime.ActivityStateCompleted), nil
	case runtime.TimerStateCancelled:
		return int64(runtime.ActivityStateWithdrawn), nil
	default:
		err := fmt.Errorf("unknown timer state %d in DB; cannot map to ActivityState", timerState)
		log.Error("%s", err)
		return 0, err
	}
}

func errorStateToActivityState(errorState int64) (int64, error) {
	switch runtime.ErrorState(errorState) {
	case runtime.ErrorStateCreated:
		return int64(runtime.ActivityStateActive), nil
	case runtime.ErrorStateCancelled:
		return int64(runtime.ActivityStateWithdrawn), nil
	default:
		err := fmt.Errorf("unknown error state %d in DB; cannot map to ActivityState", errorState)
		log.Error("%s", err)
		return 0, err
	}
}
