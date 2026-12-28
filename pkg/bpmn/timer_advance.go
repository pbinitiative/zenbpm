package bpmn

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/pbinitiative/zenbpm/internal/safego"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
)

// ErrTestModeDisabled refuses a call which exists for tests only, on an engine
// which was not created with EngineWithTestMode.
var ErrTestModeDisabled = errors.New("the engine does not run in test mode")

// ErrTimersNotRunning refuses to advance the timers of an engine which is not
// started, or is stopped, and so fires none.
var ErrTimersNotRunning = errors.New("the engine does not run its timers")

// EngineWithTestMode allows the calls which exist for tests only
// (AdvanceTimers). It is off by default and has to stay off in production.
func EngineWithTestMode(enabled bool) EngineOption {
	return func(engine *Engine) {
		engine.testMode = enabled
	}
}

// AdvanceTimers moves the due date of every waiting timer earlier by the given
// duration and returns how many it moved: those of the running instances and
// those of the start events of the deployed definitions. With a process
// instance key it moves only the timers of that instance and of the instances
// below it (see storage.TimerAdvancer).
//
// It returns after the timers which are due then were processed and the engine
// has done the work which follows from them, in the instances above and below
// as well: up to where each of them waits or ends. A timer which fails to fire
// is logged and tried again by the regular polls, as ever. The time itself does not move:
// now() in an expression, the timestamps, the locks and the retry backoffs of
// jobs stay as they are, and a timer created meanwhile waits its full time.
//
// It is refused as CheckAdvanceTimers says. After any other error the timers
// may have been moved. A repeated call moves them again.
func (engine *Engine) AdvanceTimers(ctx context.Context, by time.Duration, processInstanceKey *int64) (int64, error) {
	if by < time.Millisecond {
		return 0, newEngineErrorf("timers are advanced by a millisecond at least, not by %s", by)
	}
	if err := engine.CheckAdvanceTimers(ctx, processInstanceKey); err != nil {
		return 0, err
	}
	timerManager := engine.currentTimerManager()
	if timerManager == nil {
		return 0, ErrTimersNotRunning
	}
	return timerManager.advance(ctx, func(ctx context.Context) (int64, error) {
		return engine.persistence.AdvanceTimers(ctx, by, processInstanceKey)
	})
}

type continuationsKey struct{}

// goContinuation runs what follows from a flushed batch in the background, with
// the context of the engine. An advance finds its continuations in ctx, to
// wait for them (timerManager.advance); they are handed on, as one continuation
// starts others.
func (engine *Engine) goContinuation(ctx context.Context, name string, run func(ctx context.Context)) {
	continuations, ok := ctx.Value(continuationsKey{}).(*sync.WaitGroup)
	if !ok {
		safego.Go(name, engine.logger, func() { run(engine.context) })
		return
	}
	continuations.Add(1)
	safego.Go(name, engine.logger, func() {
		defer continuations.Done()
		run(context.WithValue(engine.context, continuationsKey{}, continuations))
	})
}

// CheckAdvanceTimers tells whether AdvanceTimers would be carried out, and
// moves nothing. It is refused with ErrTestModeDisabled, with
// ErrTimersNotRunning, and for a process instance key no instance has with
// storage.ErrNotFound. An instance which has ended is no error: it has no
// timer left to move.
func (engine *Engine) CheckAdvanceTimers(ctx context.Context, processInstanceKey *int64) error {
	if !engine.testMode {
		return ErrTestModeDisabled
	}
	if engine.currentTimerManager() == nil {
		return ErrTimersNotRunning
	}
	if processInstanceKey == nil {
		return nil
	}
	if _, err := engine.persistence.FindProcessInstanceByKey(ctx, *processInstanceKey); err != nil {
		return fmt.Errorf("failed to find process instance %d: %w", *processInstanceKey, err)
	}
	return nil
}

// timerAdvance asks the run loop of the timer manager to move the stored
// timers and to fire those which are due then.
type timerAdvance struct {
	ctx           context.Context
	move          func(ctx context.Context) (int64, error)
	continuations *sync.WaitGroup         // of the timers which fire, see goContinuation
	result        chan timerAdvanceResult // holds the one result, so that the run loop never waits for the caller
}

type timerAdvanceResult struct {
	moved int64
	err   error
}

// advance has the run loop carry out move, which moves due dates of stored
// timers earlier and returns how many, and then process the timers which are
// due. It returns when that is done, and what they have started in the
// background as well.
//
// All of it belongs to the run loop, which polls and fires the timers one at a
// time: so no poll which read the old due dates is under way while they move,
// and no cycle is being renewed from them.
func (tm *timerManager) advance(ctx context.Context, move func(ctx context.Context) (int64, error)) (int64, error) {
	request := timerAdvance{ctx: ctx, move: move, continuations: &sync.WaitGroup{}, result: make(chan timerAdvanceResult, 1)}
	select {
	case tm.advances <- request:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-tm.ctx.Done():
		return 0, ErrTimersNotRunning
	}
	var result timerAdvanceResult
	select {
	case result = <-request.result:
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	if result.err != nil {
		return 0, result.err
	}
	continued := make(chan struct{})
	safego.Go("timer-advance", tm.logger, func() {
		request.continuations.Wait()
		close(continued)
	})
	select {
	case <-continued:
		return result.moved, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (tm *timerManager) runAdvance(request timerAdvance) {
	result := timerAdvanceResult{err: newEngineErrorf("advancing the timers panicked")}
	defer func() { request.result <- result }()
	if err := request.ctx.Err(); err != nil {
		result.err = err
		return
	}
	moved, err := request.move(request.ctx)
	// also after an error: the storage may have written and failed to say so
	result = timerAdvanceResult{moved: moved, err: errors.Join(err, tm.fireDueTimers(request.continuations))}
}

// fireDueTimers polls ahead of the next regular poll and processes the timers
// which are due, in the order of their due dates.
func (tm *timerManager) fireDueTimers(continuations *sync.WaitGroup) error {
	tm.mu.Lock()
	tm.advanced = true
	tm.mu.Unlock()
	// reaches past the next regular poll, which is at most one delay away, and so leaves nextPoll alone
	if err := tm.pollTimers(time.Now().Add(tm.pollTimerDelay)); err != nil {
		return fmt.Errorf("failed to find the due timers, which are left to the regular polls: %w", err)
	}
	ctx := context.WithValue(context.WithoutCancel(tm.ctx), continuationsKey{}, continuations)
	for _, timer := range tm.dueTimers() {
		if tm.ctx.Err() != nil {
			return ErrTimersNotRunning
		}
		// one which fired before it may have cancelled this one
		if tm.takeWaitingTimer(timer) {
			tm.processTimerFunc(ctx, timer)
		}
	}
	return nil
}

func (tm *timerManager) dueTimers() []runtime.Timer {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	now := time.Now()
	var due []runtime.Timer
	for _, waiting := range tm.waitingTimers {
		if !waiting.timer.DueAt.After(now) {
			due = append(due, waiting.timer)
		}
	}
	slices.SortFunc(due, func(a, b runtime.Timer) int {
		return cmp.Or(a.DueAt.Compare(b.DueAt), cmp.Compare(a.Key, b.Key))
	})
	return due
}
