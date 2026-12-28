package server

import (
	"context"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/pkg/bpmn"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestAdvanceTimersOnThePartitionLeader(t *testing.T) {
	const partitionID, fiveMinutes = uint32(1), int64(300_000)
	for name, tt := range map[string]struct {
		noEngine, stopped, noTestMode bool
		request                       *proto.AdvanceTimersRequest
		failure                       zenerr.ZenErrorCode
		moved                         int64
	}{
		"moves the timers":             {request: &proto.AdvanceTimersRequest{DurationMs: new(fiveMinutes)}, moved: 1},
		"moves none in a check":        {request: &proto.AdvanceTimersRequest{DurationMs: new(fiveMinutes), CheckOnly: new(true)}},
		"without test mode":            {noTestMode: true, request: &proto.AdvanceTimersRequest{DurationMs: new(fiveMinutes)}, failure: zenerr.ForbiddenCode},
		"without test mode, a check":   {noTestMode: true, request: &proto.AdvanceTimersRequest{CheckOnly: new(true)}, failure: zenerr.ForbiddenCode},
		"with an unknown key":          {request: &proto.AdvanceTimersRequest{DurationMs: new(fiveMinutes), ProcessInstanceKey: new(int64(7))}, failure: zenerr.NotFoundCode},
		"with an unknown key, a check": {request: &proto.AdvanceTimersRequest{CheckOnly: new(true), ProcessInstanceKey: new(int64(7))}, failure: zenerr.NotFoundCode},
		"on a node which leads not":    {noEngine: true, request: &proto.AdvanceTimersRequest{CheckOnly: new(true)}, failure: zenerr.UnavailableCode},
		"with a stopped engine":        {stopped: true, request: &proto.AdvanceTimersRequest{CheckOnly: new(true)}, failure: zenerr.UnavailableCode},
	} {
		t.Run(name, func(t *testing.T) {
			store := inmemory.NewStorage()
			dueAt := time.Now().Add(time.Hour).Truncate(time.Millisecond)
			require.NoError(t, store.SaveTimer(t.Context(), runtime.Timer{Key: 1, DueAt: dueAt, TimerState: runtime.TimerStateCreated}))
			engine := bpmn.NewEngine(bpmn.EngineWithStorage(store), bpmn.EngineWithPollTimerDelay(time.Hour), bpmn.EngineWithTestMode(!tt.noTestMode))
			require.NoError(t, engine.Start(t.Context()))
			t.Cleanup(engine.Stop)
			if tt.stopped {
				engine.Stop()
			}
			controller := &engineController{engine: &engine}
			if tt.noEngine {
				controller.engine = nil
			}
			tt.request.PartitionId = new(partitionID)

			response, err := (&Server{controller: controller}).AdvanceTimers(t.Context(), tt.request)

			require.NoError(t, err)
			if tt.failure != 0 {
				require.NotNil(t, response.GetError())
				assert.Equal(t, uint32(tt.failure), response.GetError().GetCode(), response.GetError().GetMessage())
			} else {
				require.Nil(t, response.GetError())
			}
			assert.Equal(t, tt.moved, response.GetAdvancedTimers())
			timer, err := store.GetTimer(t.Context(), 1)
			require.NoError(t, err)
			assert.WithinDuration(t, dueAt.Add(-time.Duration(tt.moved)*5*time.Minute), timer.DueAt, 0)
		})
	}
}

type engineController struct {
	fakeController
	engine *bpmn.Engine
}

func (c *engineController) PartitionEngine(context.Context, uint32) *bpmn.Engine { return c.engine }
