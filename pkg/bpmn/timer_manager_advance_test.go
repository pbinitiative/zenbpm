package bpmn

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The regular poll of these tests comes after an hour, so whatever fires was fired by the advance.
const noRegularPoll = time.Hour

func TestAdvanceFiresTheDueTimersInTheirOrderBeforeItReturns(t *testing.T) {
	now := time.Now()
	timers := newMovableTimers(
		runtime.Timer{Key: 1, DueAt: now.Add(3 * time.Minute)},
		runtime.Timer{Key: 2, DueAt: now.Add(time.Minute)},
		runtime.Timer{Key: 3, DueAt: now.Add(2 * time.Minute)},
		runtime.Timer{Key: 4, DueAt: now.Add(30 * time.Minute)},
		runtime.Timer{Key: 5, DueAt: now.Add(3 * time.Hour)},
	)
	tm := newTimerManager(timers.process, timers.pollTo, noRegularPoll)
	tm.start()
	defer tm.stop()
	tm.registerTimer(timers.get(1))
	tm.registerTimer(timers.get(4))

	moved, err := tm.advance(t.Context(), timers.advanceBy(3*time.Minute))

	require.NoError(t, err)
	assert.Equal(t, int64(5), moved)
	assert.Equal(t, []int64{2, 3, 1}, timers.firedKeys())
	assert.Equal(t, []time.Time{timers.get(4).DueAt}, tm.waitingDueDates(), "the waiter has the new due date")
}

// A waiter stands ready to hand its timer over while the run loop is busy. An advance which fires that
// timer meanwhile leaves nothing to hand over.
func TestAdvanceFiresATimerOnceWhichWasDueBefore(t *testing.T) {
	now := time.Now()
	timers := newMovableTimers(runtime.Timer{Key: 1, DueAt: now}, runtime.Timer{Key: 2, DueAt: now})
	processing, goOn := make(chan int64, 2), make(chan struct{})
	tm := newTimerManager(func(ctx context.Context, timer runtime.Timer) {
		processing <- timer.Key
		<-goOn
		timers.process(ctx, timer)
	}, timers.pollTo, noRegularPoll)
	tm.start()
	defer tm.stop()
	tm.registerTimer(timers.get(1))
	tm.registerTimer(timers.get(2))
	<-processing

	var advanced sync.WaitGroup
	advanced.Go(func() {
		_, err := tm.advance(t.Context(), timers.advanceBy(5*time.Minute))
		assert.NoError(t, err)
	})
	close(goOn)
	advanced.Wait()

	// it takes its turn after whatever was still handed over
	_, err := tm.advance(t.Context(), timers.advanceBy(5*time.Minute))
	require.NoError(t, err)
	assert.ElementsMatch(t, []int64{1, 2}, timers.firedKeys())
}

// The race of the test before, step by step: the waiter hands over a timer the advance has fired, and
// one which the advance has given a new waiter.
func TestATimerHandedOverAfterAnAdvanceIsProcessedOnce(t *testing.T) {
	processed := make(chan int64, 5)
	noTimers := newMovableTimers()
	tm := newTimerManager(func(_ context.Context, timer runtime.Timer) { processed <- timer.Key }, noTimers.pollTo, noRegularPoll)
	tm.start()
	defer tm.stop()
	fired := runtime.Timer{Key: 1, DueAt: time.Now()}
	old := runtime.Timer{Key: 2, DueAt: time.Now().Add(50 * time.Minute)}
	moved := runtime.Timer{Key: 2, DueAt: time.Now().Add(40 * time.Minute)}
	another := runtime.Timer{Key: 3, DueAt: time.Now().Add(40 * time.Minute)}
	tm.addWaitingTimer(fired)
	_, err := tm.advance(t.Context(), noTimers.advanceBy(time.Minute))
	require.NoError(t, err)
	for _, timer := range []runtime.Timer{old, moved, another} {
		tm.addWaitingTimer(timer)
	}

	for _, handedOver := range []runtime.Timer{fired, old, moved, another} {
		tm.ch <- handedOver
	}

	for _, expected := range []int64{1, 2, 3} {
		assert.Equal(t, expected, <-processed)
	}
	assert.Empty(t, tm.waitingDueDates())
}

func TestWithoutAnAdvanceEveryTimerHandedOverIsProcessed(t *testing.T) {
	processed := make(chan int64, 1)
	tm := newTimerManager(func(_ context.Context, timer runtime.Timer) { processed <- timer.Key }, nil, noRegularPoll)
	tm.start()
	defer tm.stop()

	tm.ch <- runtime.Timer{Key: 1}

	require.Eventually(t, func() bool { return len(processed) == 1 }, 5*time.Second, time.Millisecond)
}

// A timer is registered after its batch was written, so an advance can come in between: the copy which
// is registered then still has the old due date.
func TestACopyWithTheOldDueDateDoesNotReplaceTheMovedTimer(t *testing.T) {
	stale := runtime.Timer{Key: 1, DueAt: time.Now().Add(50 * time.Minute)}
	moved := runtime.Timer{Key: 1, DueAt: stale.DueAt.Add(-10 * time.Minute)}
	for name, arrivals := range map[string][]runtime.Timer{
		"registered before the poll added the moved timer": {stale, moved},
		"registered after it":                              {moved, stale},
	} {
		t.Run(name, func(t *testing.T) {
			tm := newTimerManager(nil, nil, noRegularPoll)
			defer tm.stop()
			for _, timer := range arrivals {
				tm.addWaitingTimer(timer)
			}
			assert.Equal(t, []time.Time{moved.DueAt}, tm.waitingDueDates())
		})
	}
}

// A stored due date has lost what a registered one has below the millisecond. That is no move.
func TestAPolledCopyOfARegisteredTimerDoesNotRestartItsWaiter(t *testing.T) {
	tm := newTimerManager(nil, nil, noRegularPoll)
	defer tm.stop()
	registered := runtime.Timer{Key: 1, DueAt: time.UnixMilli(time.Now().Add(time.Hour).UnixMilli()).Add(999 * time.Microsecond)}
	tm.addWaitingTimer(registered)
	waiter := tm.waitingTimers[0]

	polled := registered
	polled.DueAt = time.UnixMilli(registered.DueAt.UnixMilli())
	tm.addWaitingTimer(polled)

	assert.Equal(t, []time.Time{registered.DueAt}, tm.waitingDueDates())
	assert.NoError(t, waiter.ctx.Err(), "the waiter goes on")
}

func TestAnAdvanceWhichFindsNoTimersFailsAndLosesNone(t *testing.T) {
	timers := newMovableTimers(runtime.Timer{Key: 1, DueAt: time.Now().Add(30 * time.Minute)})
	noAnswer := errors.New("the storage does not answer")
	polls := 0
	tm := newTimerManager(timers.process, func(ctx context.Context, end time.Time) ([]runtime.Timer, error) {
		if polls++; polls == 1 {
			return nil, noAnswer
		}
		return timers.pollTo(ctx, end)
	}, noRegularPoll)
	tm.start()
	defer tm.stop()
	tm.registerTimer(timers.get(1))

	_, err := tm.advance(t.Context(), timers.advanceBy(30*time.Minute))
	require.ErrorIs(t, err, noAnswer)
	assert.Len(t, tm.waitingDueDates(), 1, "the timer waits on")

	_, err = tm.advance(t.Context(), func(context.Context) (int64, error) { return 0, nil })
	require.NoError(t, err)
	assert.Equal(t, []int64{1}, timers.firedKeys(), "the next poll finds the moved timer")
}

// The storage may have moved the timers and failed to say so.
func TestAnAdvanceWhoseMoveFailsStillFiresWhatIsDue(t *testing.T) {
	timers := newMovableTimers(runtime.Timer{Key: 1, DueAt: time.Now().Add(5 * time.Minute)})
	tm := newTimerManager(timers.process, timers.pollTo, noRegularPoll)
	tm.start()
	defer tm.stop()
	noAnswer := errors.New("the storage does not answer")

	_, err := tm.advance(t.Context(), func(ctx context.Context) (int64, error) {
		_, _ = timers.advanceBy(5 * time.Minute)(ctx)
		return 0, noAnswer
	})

	require.ErrorIs(t, err, noAnswer)
	assert.Equal(t, []int64{1}, timers.firedKeys())
}

func TestAnAdvanceWhichPanicsAnswersAndTheRunLoopGoesOn(t *testing.T) {
	timers := newMovableTimers(runtime.Timer{Key: 1, DueAt: time.Now().Add(5 * time.Minute)})
	tm := newTimerManager(timers.process, timers.pollTo, noRegularPoll)
	tm.start()
	defer tm.stop()

	_, err := tm.advance(t.Context(), func(context.Context) (int64, error) { panic("test") })
	require.Error(t, err)

	_, err = tm.advance(t.Context(), timers.advanceBy(5*time.Minute))
	require.NoError(t, err)
	assert.Equal(t, []int64{1}, timers.firedKeys())
}

// The timer which fires first cancels the other one, as the one of an event-based gateway does.
func TestAdvanceDoesNotFireATimerWhichAnotherOneCancelled(t *testing.T) {
	now := time.Now()
	timers := newMovableTimers(runtime.Timer{Key: 1, DueAt: now.Add(time.Minute)}, runtime.Timer{Key: 2, DueAt: now.Add(2 * time.Minute)})
	var tm *timerManager
	tm = newTimerManager(func(ctx context.Context, timer runtime.Timer) {
		timers.process(ctx, timer)
		timers.setState(2, runtime.TimerStateCancelled)
		tm.tombstoneCancelledTimer(timers.get(2))
	}, timers.pollTo, noRegularPoll)
	tm.start()
	defer tm.stop()

	_, err := tm.advance(t.Context(), timers.advanceBy(5*time.Minute))

	require.NoError(t, err)
	assert.Equal(t, []int64{1}, timers.firedKeys())
}

func TestAdvanceIsRefusedWhereNothingRunsOrNobodyWaits(t *testing.T) {
	move := func(context.Context) (int64, error) {
		t.Error("the timers are moved")
		return 0, nil
	}
	stopped := newTimerManager(nil, nil, noRegularPoll)
	stopped.start()
	stopped.stop()
	_, err := stopped.advance(t.Context(), move)
	require.ErrorIs(t, err, ErrTimersNotRunning)

	tm := newTimerManager(nil, nil, noRegularPoll)
	tm.start()
	defer tm.stop()
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = tm.advance(cancelled, move)
	require.ErrorIs(t, err, context.Canceled)
}

func (tm *timerManager) waitingDueDates() []time.Time {
	tm.mu.RLock()
	defer tm.mu.RUnlock()
	dueDates := make([]time.Time, 0, len(tm.waitingTimers))
	for _, waiting := range tm.waitingTimers {
		dueDates = append(dueDates, waiting.timer.DueAt)
	}
	return dueDates
}

// movableTimers are the stored timers of a timer manager.
type movableTimers struct {
	mu     sync.Mutex
	timers map[int64]runtime.Timer
	fired  []int64
}

func newMovableTimers(timers ...runtime.Timer) *movableTimers {
	stored := &movableTimers{timers: map[int64]runtime.Timer{}}
	for _, timer := range timers {
		timer.TimerState = runtime.TimerStateCreated
		stored.timers[timer.Key] = timer
	}
	return stored
}

func (m *movableTimers) get(key int64) runtime.Timer {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.timers[key]
}

func (m *movableTimers) setState(key int64, state runtime.TimerState) {
	m.mu.Lock()
	defer m.mu.Unlock()
	timer := m.timers[key]
	timer.TimerState = state
	m.timers[key] = timer
}

func (m *movableTimers) advanceBy(by time.Duration) func(context.Context) (int64, error) {
	return func(context.Context) (int64, error) {
		m.mu.Lock()
		defer m.mu.Unlock()
		moved := int64(0)
		for key, timer := range m.timers {
			if timer.TimerState == runtime.TimerStateCreated {
				timer.DueAt = timer.DueAt.Add(-by)
				m.timers[key] = timer
				moved++
			}
		}
		return moved, nil
	}
}

func (m *movableTimers) pollTo(_ context.Context, end time.Time) ([]runtime.Timer, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var found []runtime.Timer
	for _, timer := range m.timers {
		if timer.TimerState == runtime.TimerStateCreated && !timer.DueAt.After(end) {
			found = append(found, timer)
		}
	}
	return found, nil
}

func (m *movableTimers) process(_ context.Context, timer runtime.Timer) {
	m.setState(timer.Key, runtime.TimerStateTriggered)
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fired = append(m.fired, timer.Key)
}

func (m *movableTimers) firedKeys() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]int64(nil), m.fired...)
}
