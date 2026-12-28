package bpmn

import (
	"context"
	"fmt"
	"runtime/debug"
	"slices"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/pbinitiative/zenbpm/internal/errortracking"
	"github.com/pbinitiative/zenbpm/internal/safego"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
)

// processTimerFunc should asynchronously execute the timer and continue processing the process instance
type processTimerFunc func(ctx context.Context, timer runtime.Timer)

// pollTimerFunc must return an array of timers that are in active state and should fire before end
// timerManager does the de-duplication of already running timers and timers returned by this function.
// The read must observe all previously committed timer state changes (read-your-writes / at least
// weak consistency) — the timer manager clears cancellation tombstones after each successful poll
// on the assumption that the poll saw every cancellation committed before it started.
type pollTimerFunc func(ctx context.Context, end time.Time) ([]runtime.Timer, error)

type waitingTimer struct {
	ctx    context.Context
	cancel context.CancelFunc
	timer  runtime.Timer
}

type timerManager struct {
	pollTimerDelay   time.Duration
	nextPoll         time.Time
	mu               *sync.RWMutex
	ctx              context.Context
	ctxCancelFunc    context.CancelFunc
	ch               chan runtime.Timer
	advances         chan timerAdvance // see advance
	logger           hclog.Logger
	processTimerFunc processTimerFunc
	pollTimerFunc    pollTimerFunc
	waitingTimers    []waitingTimer
	waitingTimersWg  *sync.WaitGroup
	runWg            *sync.WaitGroup
	cancelledKeys    map[int64]struct{}
	advanced         bool // whether the timers were ever advanced, see takeWaitingTimer
	shuttingDown     bool
}

func newTimerManager(processTimerFunc processTimerFunc, pollTimeFunc pollTimerFunc, pollTimerDelay time.Duration) *timerManager {
	ctx, cancel := context.WithCancel(context.Background())
	return &timerManager{
		ctx:              ctx,
		pollTimerDelay:   pollTimerDelay,
		waitingTimers:    []waitingTimer{},
		waitingTimersWg:  &sync.WaitGroup{},
		runWg:            &sync.WaitGroup{},
		ctxCancelFunc:    cancel,
		mu:               &sync.RWMutex{},
		ch:               make(chan runtime.Timer),
		advances:         make(chan timerAdvance),
		pollTimerFunc:    pollTimeFunc,
		processTimerFunc: processTimerFunc,
		logger:           hclog.Default().Named("timer-manager"),
		cancelledKeys:    make(map[int64]struct{}),
	}
}

func (engine *Engine) currentTimerManager() *timerManager {
	return engine.lifecycle.timerManager.Load()
}

// registerTimer will register the time if its due date is in the current cycle
func (tm *timerManager) registerTimer(timer runtime.Timer) {
	tm.mu.RLock()
	nextPoll := tm.nextPoll
	tm.mu.RUnlock()
	if timer.DueAt.After(nextPoll) {
		return
	}
	tm.addWaitingTimer(timer)
}

func (tm *timerManager) removeTimer(timer runtime.Timer) {
	// most of the time the timer will be waiting in DB not yet loaded so we just Rlock here to not block other reads
	tm.mu.RLock()
	remove := false
	for _, wt := range tm.waitingTimers {
		if wt.timer.Key == timer.Key {
			remove = true
			break
		}
	}
	tm.mu.RUnlock()
	if !remove {
		return
	}

	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.deleteWaitingTimerLocked(timer.Key)
}

// takeWaitingTimer removes a due timer from the waiting list, and reports whether to process it.
// While an advance fires a timer or replaces its waiter, that waiter may stand ready to hand the timer
// over, and still do so afterwards: it finds the timer gone, or takes it before the new waiter does.
// Where the timers were never advanced every timer handed over is processed.
func (tm *timerManager) takeWaitingTimer(timer runtime.Timer) bool {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	waits := slices.ContainsFunc(tm.waitingTimers, func(wt waitingTimer) bool { return wt.timer.Key == timer.Key })
	tm.deleteWaitingTimerLocked(timer.Key)
	return waits || !tm.advanced
}

// deleteWaitingTimerLocked removes the waiting timer with the given key from the in-memory
// waiting list and cancels its waiter goroutine. Callers must hold tm.mu for writing.
func (tm *timerManager) deleteWaitingTimerLocked(key int64) {
	tm.waitingTimers = slices.DeleteFunc(tm.waitingTimers, func(t waitingTimer) bool {
		if t.timer.Key != key {
			return false
		}
		t.cancel()
		return true
	})
}

// tombstoneCancelledTimer installs a cancellation tombstone for the timer key and purges the
// waiting list, preventing a poll that started before the cancellation committed from
// reinserting its stale Created copy. The single poll loop clears this tombstone only after it
// has finished adding all results from a later poll.
func (tm *timerManager) tombstoneCancelledTimer(timer runtime.Timer) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	tm.cancelledKeys[timer.Key] = struct{}{}
	tm.deleteWaitingTimerLocked(timer.Key)
}

func (tm *timerManager) pollTimers(end time.Time) error {
	toFireTimers, err := tm.pollTimerFunc(tm.ctx, end)
	if err != nil {
		return err
	}
	for _, timer := range toFireTimers {
		tm.addWaitingTimer(timer)
	}
	// Any successful poll (an empty result included) started after all tombstoned cancellations
	// were committed, so it observed their Cancelled state and the tombstones are no longer needed.
	tm.mu.Lock()
	clear(tm.cancelledKeys)
	tm.mu.Unlock()
	return nil
}

func (tm *timerManager) run() {
	pollTicker := time.NewTicker(tm.pollTimerDelay)
	for {
		if !tm.runOnce(pollTicker) {
			return
		}
	}
}

func (tm *timerManager) runOnce(pollTicker *time.Ticker) (continueTimer bool) {
	continueTimer = true
	defer func() {
		if r := recover(); r != nil {
			errortracking.CapturePanic(tm.ctx, r, "timer.manager")
			tm.logger.Error(fmt.Sprintf("timerManager panic recovered: %v\n%s", r, debug.Stack()))
		}
	}()

	select {
	case <-tm.ctx.Done():
		continueTimer = false
		return
	case timer := <-tm.ch:
		// process timer firing
		if timer.Key == 0 {
			// receive from closed channel
			continueTimer = false
			return
		}
		if !tm.takeWaitingTimer(timer) {
			return
		}
		tm.processTimerFunc(context.WithoutCancel(tm.ctx), timer)
	case request := <-tm.advances:
		tm.runAdvance(request)
	case t := <-pollTicker.C:
		nextPoll := t.Add(tm.pollTimerDelay)
		err := tm.pollTimers(nextPoll)
		if err != nil {
			tm.logger.Error(fmt.Sprintf("Failed to poll timers for processing: %s", err))
			return
		}
		tm.mu.Lock()
		tm.nextPoll = t.Add(tm.pollTimerDelay)
		tm.mu.Unlock()
	}
	return
}

// addWaitingTimer starts a waiter for the timer unless one waits for it already. A waiter for a
// later due date is replaced: due dates only ever move earlier (Engine.AdvanceTimers), so of two
// copies of a timer the one due earlier is the current one, in whatever order they arrive here.
// They are compared in milliseconds, the precision a due date is persisted with.
func (tm *timerManager) addWaitingTimer(tft runtime.Timer) {
	tm.mu.Lock()
	defer tm.mu.Unlock()
	if tm.shuttingDown {
		return
	}
	if _, cancelled := tm.cancelledKeys[tft.Key]; cancelled {
		return
	}
	for _, wt := range tm.waitingTimers {
		if wt.timer.Key != tft.Key {
			continue
		}
		if tft.DueAt.UnixMilli() >= wt.timer.DueAt.UnixMilli() {
			return
		}
		tm.deleteWaitingTimerLocked(tft.Key)
		break
	}
	timerCtx, timerCancel := context.WithCancel(context.Background())
	tm.waitingTimers = append(tm.waitingTimers, waitingTimer{
		ctx:    timerCtx,
		cancel: timerCancel,
		timer:  tft,
	})
	tm.waitingTimersWg.Add(1)
	safego.Go("timer-waiter", tm.logger, func() {
		defer tm.waitingTimersWg.Done()
		t := time.NewTimer(time.Until(tft.DueAt))
		defer t.Stop()
		select {
		case <-t.C:
			select {
			case tm.ch <- tft:
			case <-timerCtx.Done():
			case <-tm.ctx.Done():
			}
		case <-timerCtx.Done():
		case <-tm.ctx.Done():
		}
	})
}

func (tm *timerManager) start() {
	tm.mu.Lock()
	tm.nextPoll = time.Now().Add(tm.pollTimerDelay)
	tm.mu.Unlock()
	tm.runWg.Go(func() {
		tm.run()
	})
}

func (tm *timerManager) stop() {
	tm.mu.Lock()
	tm.shuttingDown = true
	waitingTimers := append([]waitingTimer(nil), tm.waitingTimers...)
	tm.mu.Unlock()
	tm.ctxCancelFunc()
	for _, wt := range waitingTimers {
		wt.cancel()
	}
	tm.runWg.Wait()
	tm.waitingTimersWg.Wait()
}
