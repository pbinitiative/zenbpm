package server

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/internal/cluster/partition"
	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/pkg/bpmn"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	gproto "google.golang.org/protobuf/proto"
)

func TestDeploymentRPCRejectsObsoleteGenerationBeforeWriting(t *testing.T) {
	ctx := t.Context()
	storage := inmemory.NewStorage()
	engine := bpmn.NewEngine(bpmn.EngineWithStorage(storage))
	t.Cleanup(engine.Stop)
	guard := &partition.DB{}
	current := partition.RestoreToken{OperationID: "restored", Epoch: 2}
	guard.EnterRestoreFence(current)
	guard.LeaveRestoreFence(current)
	srv := &Server{controller: &deploymentController{
		engine:    &engine,
		partition: &partition.ZenPartitionNode{PartitionId: 1, DB: guard},
	}}
	data, err := os.ReadFile("../../../test/e2e/testdata/timer_start_event/timer_start_event.bpmn")
	require.NoError(t, err)
	req := &proto.DeployProcessDefinitionRequest{
		PartitionId: new(uint32(1)), Key: new(int64(501)), Version: new(int32(1)), Data: data,
		RegisterProcessDefinitionSubscriptions: new(true),
	}
	for _, old := range []partition.RestoreToken{{}, {OperationID: "previous", Epoch: 1}} {
		req.RestoreOperationId, req.RestoreEpoch = new(old.OperationID), new(old.Epoch)
		resp, err := srv.DeployProcessDefinition(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp.GetError())
		assert.Equal(t, uint32(zenerr.ConflictCode), resp.GetError().GetCode(), "the deployer must re-observe and allocate, not repeat the partition RPC")
		_, err = storage.FindProcessDefinitionByKey(ctx, req.GetKey())
		require.Error(t, err, "the old request must not persist a definition")
		timers, err := storage.FindProcessDefinitionTimers(ctx, req.GetKey(), runtime.TimerStateCreated)
		require.NoError(t, err)
		assert.Empty(t, timers)
	}

	// Marshal the request as the real RPC does: losing these fields would
	// reject fresh deployments after restore as well as obsolete ones.
	req.RestoreOperationId, req.RestoreEpoch = new(current.OperationID), new(current.Epoch)
	wire, err := gproto.Marshal(req)
	require.NoError(t, err)
	var received proto.DeployProcessDefinitionRequest
	require.NoError(t, gproto.Unmarshal(wire, &received))
	resp, err := srv.DeployProcessDefinition(ctx, &received)
	require.NoError(t, err)
	require.Nil(t, resp.GetError())
	definition, err := storage.FindProcessDefinitionByKey(ctx, req.GetKey())
	require.NoError(t, err)
	assert.Equal(t, int32(1), definition.Version)
	timers, err := storage.FindProcessDefinitionTimers(ctx, req.GetKey(), runtime.TimerStateCreated)
	require.NoError(t, err)
	assert.Len(t, timers, 1)

	// a partition this node does not lead is refused as a transient
	// condition: the deployer retries against the current leader
	req.PartitionId = new(uint32(2))
	resp, err = srv.DeployProcessDefinition(ctx, req)
	require.NoError(t, err)
	require.NotNil(t, resp.GetError())
	assert.Equal(t, uint32(zenerr.UnavailableCode), resp.GetError().GetCode())

	// a sender that predates cluster-wide allocation carries neither a
	// version nor a generation: it deploys under the partition's current one
	resp, err = srv.DeployProcessDefinition(ctx, &proto.DeployProcessDefinitionRequest{Key: new(int64(502)), Data: data})
	require.NoError(t, err)
	require.Nil(t, resp.GetError(), "the legacy path is not fenced by a generation it cannot know")
}

// An archival or a deletion which read the versions of a process before a
// restore replaced the partition is refused as unavailable before the
// partition is read: sent again, the cluster reads the restored versions.
func TestDefinitionChangeRPCsRejectAnObsoleteGenerationBeforeReading(t *testing.T) {
	ctx := t.Context()
	engine := bpmn.NewEngine(bpmn.EngineWithStorage(inmemory.NewStorage()))
	t.Cleanup(engine.Stop)
	guard := &partition.DB{} // reading the definition from it would panic
	current := partition.RestoreToken{OperationID: "restored", Epoch: 2}
	guard.EnterRestoreFence(current)
	guard.LeaveRestoreFence(current)
	srv := &Server{store: &testStore{}, controller: &deploymentController{
		engine:    &engine,
		partition: &partition.ZenPartitionNode{PartitionId: 1, DB: guard},
	}}
	for _, old := range []partition.RestoreToken{{}, {OperationID: "previous", Epoch: 1}} {
		for _, markOnly := range []bool{true, false} {
			archived, err := srv.ArchiveProcessDefinition(ctx, overTheWire(t, &proto.ArchiveProcessDefinitionRequest{
				PartitionId: new(uint32(1)), Key: new(int64(501)), ArchivedAt: new(int64(1000)), MarkOnly: new(markOnly),
				RestoreOperationId: new(old.OperationID), RestoreEpoch: new(old.Epoch),
			}))
			require.NoError(t, err)
			assert.Equal(t, uint32(zenerr.UnavailableCode), archived.GetError().GetCode(), "archival in generation %s, mark only %t", old, markOnly)
		}
		for _, checkOnly := range []bool{true, false} {
			deleted, err := srv.DeleteProcessDefinition(ctx, overTheWire(t, &proto.DeleteProcessDefinitionRequest{
				PartitionId: new(uint32(1)), Key: new(int64(501)), CheckOnly: new(checkOnly),
				RestoreOperationId: new(old.OperationID), RestoreEpoch: new(old.Epoch),
			}))
			require.NoError(t, err)
			assert.Equal(t, uint32(zenerr.UnavailableCode), deleted.GetError().GetCode(), "deletion in generation %s, check only %t", old, checkOnly)
		}
	}
}

// overTheWire marshals the request and unmarshals it, as the RPC does.
func overTheWire[T any, M interface {
	*T
	gproto.Message
}](t *testing.T, req M) M {
	t.Helper()
	wire, err := gproto.Marshal(req)
	require.NoError(t, err)
	received := M(new(T))
	require.NoError(t, gproto.Unmarshal(wire, received))
	return received
}

// The partition which registers the start events creates the timer of a FEEL
// expression from what the node which checked the deployment evaluated it to,
// as the request carries it over the wire. The expression of this definition
// evaluates to null here, so a timer can only come from the request.
// A deployment of a definition the partition deleted since the cluster
// allocated it is a conflict, which the deployer resolves by allocating again,
// and stores nothing.
func TestDeploymentRPCRefusesADeletedDefinitionAsAConflict(t *testing.T) {
	ctx := t.Context()
	storage := inmemory.NewStorage()
	engine := bpmn.NewEngine(bpmn.EngineWithStorage(storage))
	t.Cleanup(engine.Stop)
	guard := &partition.DB{}
	srv := &Server{controller: &deploymentController{
		engine:    &engine,
		partition: &partition.ZenPartitionNode{PartitionId: 1, DB: guard},
	}}
	data, err := os.ReadFile("../../../test/e2e/testdata/timer_start_event/timer_start_event.bpmn")
	require.NoError(t, err)
	generation := guard.DeploymentGeneration()
	req := &proto.DeployProcessDefinitionRequest{
		PartitionId: new(uint32(1)), Key: new(int64(701)), Version: new(int32(1)), Data: data,
		RegisterProcessDefinitionSubscriptions: new(true),
		RestoreOperationId:                     new(generation.OperationID),
		RestoreEpoch:                           new(generation.Epoch),
	}
	resp, err := srv.DeployProcessDefinition(ctx, req)
	require.NoError(t, err)
	require.Nil(t, resp.GetError())
	require.NoError(t, engine.DeleteProcessDefinition(ctx, req.GetKey(), true))

	for _, register := range []bool{true, false} {
		req.RegisterProcessDefinitionSubscriptions = new(register)
		resp, err = srv.DeployProcessDefinition(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp.GetError())
		assert.Equal(t, uint32(zenerr.ConflictCode), resp.GetError().GetCode(), "the deployer must allocate again, not repeat the partition RPC")
		_, err = storage.FindProcessDefinitionByKey(ctx, req.GetKey())
		require.Error(t, err, "the deleted definition is not stored again")
		timers, err := storage.FindProcessDefinitionTimers(ctx, req.GetKey(), runtime.TimerStateCreated)
		require.NoError(t, err)
		assert.Empty(t, timers)
	}
}

func TestDeploymentRPCCreatesStartTimersFromWhatTheCheckEvaluated(t *testing.T) {
	ctx := t.Context()
	storage := inmemory.NewStorage()
	engine := bpmn.NewEngine(bpmn.EngineWithStorage(storage))
	t.Cleanup(engine.Stop)
	guard := &partition.DB{}
	srv := &Server{controller: &deploymentController{
		engine:    &engine,
		partition: &partition.ZenPartitionNode{PartitionId: 1, DB: guard},
	}}
	generation := guard.DeploymentGeneration()
	dueAt := time.Date(2099, 11, 30, 13, 30, 0, 0, time.UTC)
	deploy := func(key int64, processID string, timer string, resolved *proto.ResolvedStartTimer) *proto.DeployProcessDefinitionResponse {
		req := &proto.DeployProcessDefinitionRequest{
			PartitionId: new(uint32(1)), Key: new(key), Version: new(int32(1)),
			Data:                                   startExpressionXML(processID, timer),
			RegisterProcessDefinitionSubscriptions: new(true),
			RestoreOperationId:                     new(generation.OperationID),
			RestoreEpoch:                           new(generation.Epoch),
		}
		if resolved != nil {
			req.ResolvedStartTimers = []*proto.ResolvedStartTimer{resolved}
		}
		wire, err := gproto.Marshal(req)
		require.NoError(t, err)
		var received proto.DeployProcessDefinitionRequest
		require.NoError(t, gproto.Unmarshal(wire, &received))
		resp, err := srv.DeployProcessDefinition(ctx, &received)
		require.NoError(t, err)
		return resp
	}

	resp := deploy(601, "date-from-the-check", `<bpmn:timeDate>=startAt</bpmn:timeDate>`,
		&proto.ResolvedStartTimer{ElementId: new("start"), DueAtMillis: new(dueAt.UnixMilli())})
	require.Nil(t, resp.GetError())
	timers, err := storage.FindProcessDefinitionTimers(ctx, 601, runtime.TimerStateCreated)
	require.NoError(t, err)
	require.Len(t, timers, 1)
	assert.True(t, dueAt.Equal(timers[0].DueAt), "due at %s", timers[0].DueAt)

	resp = deploy(602, "cycle-from-the-check", `<bpmn:timeCycle>=schedule</bpmn:timeCycle>`,
		&proto.ResolvedStartTimer{ElementId: new("start"), Cycle: new("R3/PT2H")})
	require.Nil(t, resp.GetError())
	timers, err = storage.FindProcessDefinitionTimers(ctx, 602, runtime.TimerStateCreated)
	require.NoError(t, err)
	require.Len(t, timers, 1)
	assert.Equal(t, "R3/PT2H", timers[0].ResolvedCycle)
	assert.Equal(t, 2*time.Hour, timers[0].DueAt.Sub(timers[0].CreatedAt))

	// a sender which hands nothing on, as one of an earlier version, leaves
	// the evaluation to the partition, which fails for this expression
	resp = deploy(603, "nothing-from-the-check", `<bpmn:timeDate>=startAt</bpmn:timeDate>`, nil)
	require.NotNil(t, resp.GetError())
	assert.Contains(t, resp.GetError().GetMessage(), `timeDate expression "=startAt" of element start evaluated to null`)
}

// The date a start expression evaluated to arrives as a date whatever moment
// it is: the zero time is one as well, told apart from no date at all, so the
// partition does not take it for nothing handed on and evaluate again.
func TestResolvedStartTimersKeepWhetherADateWasHandedOn(t *testing.T) {
	wire, err := gproto.Marshal(&proto.DeployProcessDefinitionRequest{ResolvedStartTimers: []*proto.ResolvedStartTimer{
		{ElementId: new("zero-time"), DueAtMillis: new(time.Time{}.UnixMilli())},
		{ElementId: new("cycle"), Cycle: new("R3/PT2H")},
	}})
	require.NoError(t, err)
	var received proto.DeployProcessDefinitionRequest
	require.NoError(t, gproto.Unmarshal(wire, &received))

	resolved := resolvedStartTimers(&received)
	require.Len(t, resolved, 2)
	assert.Equal(t, "zero-time", resolved[0].ElementId)
	require.NotNil(t, resolved[0].DueAt, "the zero time is a date which was handed on")
	assert.True(t, resolved[0].DueAt.IsZero())
	assert.Empty(t, resolved[0].Cycle)
	assert.Equal(t, "cycle", resolved[1].ElementId)
	assert.Nil(t, resolved[1].DueAt)
	assert.Equal(t, "R3/PT2H", resolved[1].Cycle)
}

// startExpressionXML is a process whose start event carries the given timer
// value.
func startExpressionXML(processID string, timer string) []byte {
	return []byte(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" id="defs-` + processID + `">
  <bpmn:process id="` + processID + `" isExecutable="true">
    <bpmn:startEvent id="start">
      <bpmn:outgoing>to-end</bpmn:outgoing>
      <bpmn:timerEventDefinition>` + timer + `</bpmn:timerEventDefinition>
    </bpmn:startEvent>
    <bpmn:endEvent id="end"><bpmn:incoming>to-end</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="to-end" sourceRef="start" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`)
}

// Only deployment's controller methods are needed; unexpected calls fail rather
// than silently returning data from an unrelated controller fixture.
type deploymentController struct {
	ControllerService
	engine    *bpmn.Engine
	partition *partition.ZenPartitionNode
}

func (c *deploymentController) Engines(context.Context) map[uint32]*bpmn.Engine {
	return map[uint32]*bpmn.Engine{1: c.engine}
}

func (c *deploymentController) GetPartition(context.Context, uint32) *partition.ZenPartitionNode {
	return c.partition
}
