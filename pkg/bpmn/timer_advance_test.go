package bpmn

import (
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The engines of these tests poll once an hour, so a timer which fires was fired by AdvanceTimers. The
// tests look at the effect right after the call, without waiting for it.

func TestAdvanceTimersIsRefusedOutsideOfTestMode(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store), EngineWithPollTimerDelay(time.Hour))
	require.NoError(t, engine.Start(t.Context()))
	t.Cleanup(engine.Stop)
	instanceKey := startAdvanceInstance(t, &engine, "simple-timer-catch-event.bpmn", "PT1S", "PT5M")
	before := onlyWaitingTimer(t, store).DueAt

	_, err := engine.AdvanceTimers(t.Context(), 5*time.Minute, nil)
	require.ErrorIs(t, err, ErrTestModeDisabled)
	_, err = engine.AdvanceTimers(t.Context(), 5*time.Minute, &instanceKey)
	require.ErrorIs(t, err, ErrTestModeDisabled)
	require.ErrorIs(t, engine.CheckAdvanceTimers(t.Context(), nil), ErrTestModeDisabled)

	assert.Equal(t, before, onlyWaitingTimer(t, store).DueAt)
}

func TestAdvanceTimersIsRefusedByAnEngineWhichDoesNotRun(t *testing.T) {
	engine := NewEngine(EngineWithStorage(inmemory.NewStorage()), EngineWithTestMode(true))
	_, err := engine.AdvanceTimers(t.Context(), time.Minute, nil)
	require.ErrorIs(t, err, ErrTimersNotRunning)

	require.NoError(t, engine.Start(t.Context()))
	require.NoError(t, engine.CheckAdvanceTimers(t.Context(), nil))
	engine.Stop()
	_, err = engine.AdvanceTimers(t.Context(), time.Minute, nil)
	require.ErrorIs(t, err, ErrTimersNotRunning)
}

func TestAdvanceTimersRefusesADurationWhichMovesNothingEarlier(t *testing.T) {
	store, engine := newAdvanceEngine(t)
	startAdvanceInstance(t, engine, "simple-timer-catch-event.bpmn", "PT1S", "PT5M")
	before := onlyWaitingTimer(t, store).DueAt
	for _, by := range []time.Duration{-time.Minute, 0, time.Microsecond} {
		_, err := engine.AdvanceTimers(t.Context(), by, nil)
		assert.Error(t, err, "%s", by)
	}
	assert.Equal(t, before, onlyWaitingTimer(t, store).DueAt)
}

func TestAdvanceTimersFiresATimerCatchEvent(t *testing.T) {
	store, engine := newAdvanceEngine(t)
	instanceKey := startAdvanceInstance(t, engine, "simple-timer-catch-event.bpmn", "PT1S", "PT5M")
	before := onlyWaitingTimer(t, store).DueAt

	requireAdvanced(t, engine, 4*time.Minute, nil, 1)
	assert.Equal(t, before.Add(-4*time.Minute), onlyWaitingTimer(t, store).DueAt, "a minute is left")

	requireAdvanced(t, engine, time.Minute, nil, 1)
	requireInstanceState(t, store, instanceKey, runtime.ActivityStateCompleted)
	assert.Len(t, timersInState(store, runtime.TimerStateTriggered), 1)

	requireAdvanced(t, engine, time.Hour, nil, 0)
	requireAdvanced(t, engine, time.Hour, &instanceKey, 0)
}

func TestAdvanceTimersFiresAnInterruptingTimerBoundaryEvent(t *testing.T) {
	store, engine := newAdvanceEngine(t)
	instanceKey := startAdvanceInstance(t, engine, "timer-boundary-event-interrupting.bpmn", "PT1S", "PT5M")

	requireAdvanced(t, engine, 5*time.Minute, nil, 1)

	requireInstanceState(t, store, instanceKey, runtime.ActivityStateCompleted)
	jobs, err := store.FindActiveJobsByType(t.Context(), "simple-job")
	require.NoError(t, err)
	assert.Empty(t, jobs, "the task was interrupted")
}

func TestAdvanceTimersFiresATimerEventSubProcess(t *testing.T) {
	store, engine := newAdvanceEngine(t)
	instanceKey := startAdvanceInstance(t, engine, "timer_event_subprocess/timer-event-subprocess-non-interrupting.bpmn", "PT1S", "PT5M")

	requireAdvanced(t, engine, 5*time.Minute, nil, 1)

	completed := 0
	for _, instance := range store.Copy().ProcessInstances {
		if parentKey := instance.GetParentProcessInstanceKey(); parentKey != nil && *parentKey == instanceKey {
			requireInstanceState(t, store, instance.ProcessInstance().Key, runtime.ActivityStateCompleted)
			completed++
		}
	}
	assert.Equal(t, 1, completed, "the event sub process ran")
	assert.Len(t, timersInState(store, runtime.TimerStateTriggered), 1)
}

// Each process called ends in the background, which starts the one above it again.
func TestAdvanceTimersReturnsAfterTheWorkWhichFollowsFromATimer(t *testing.T) {
	const fixture = "call-activity/call-activity-simple.bpmn"
	store, engine := newAdvanceEngine(t)
	deployAdvanceProcess(t, engine, "simple-timer-catch-event.bpmn", "PT1S", "PT5M")
	called := "Process_0e1qx8p"
	for _, process := range []string{"called-inner", "called-outer"} {
		deployAdvanceProcess(t, engine, fixture, "Simple_CallActivity_Process", process, "Simple_Task_Process", called, `name="Message_2ffbhei"`, `name="`+process+`"`)
		called = process
	}
	instanceKey := startAdvanceInstance(t, engine, fixture, "Simple_Task_Process", called)
	requireWaitingTimers(t, store, 1)

	requireAdvanced(t, engine, 5*time.Minute, nil, 1)

	requireInstanceState(t, store, instanceKey, runtime.ActivityStateCompleted)
}

func TestAdvanceTimersFiresATimerStartEventOnce(t *testing.T) {
	store, engine := newAdvanceEngine(t)
	deployTimerStartEvent(t, engine, "process_definition_start_event/timer-start-event-process.bpmn",
		"2026-03-28T10:00:00Z", time.Now().Add(5*time.Minute).UTC().Format(time.RFC3339))

	requireAdvanced(t, engine, 5*time.Minute, nil, 1)

	requireInstances(t, store, 1)
	assert.Empty(t, timersInState(store, runtime.TimerStateCreated))
}

// What an advance does to a cycle is described in docs/reference/bpmn/supported-elements/events/timer-events.md.
func TestAdvanceTimersOnACycle(t *testing.T) {
	const fixture = "process_definition_start_event/timer-cycle-start-event-simple.bpmn"
	const placeholder = "__TIMER_CYCLE_PLACEHOLDER__"

	t.Run("every interval fires it", func(t *testing.T) {
		store, engine := newAdvanceEngine(t)
		deployTimerStartEvent(t, engine, fixture, placeholder, "R4/PT5M")

		for occurrence := 1; occurrence <= 3; occurrence++ {
			requireAdvanced(t, engine, 5*time.Minute, nil, 1)
			requireInstances(t, store, occurrence)
			requireNextOccurrenceIn(t, store, 5*time.Minute)
		}

		requireAdvanced(t, engine, 5*time.Minute, nil, 1)
		requireInstances(t, store, 4)
		requireNoNextOccurrence(t, store)
	})

	t.Run("several intervals after the first one end it", func(t *testing.T) {
		store, engine := newAdvanceEngine(t)
		deployTimerStartEvent(t, engine, fixture, placeholder, "R3/PT5M")

		requireAdvanced(t, engine, 5*time.Minute, nil, 1)
		requireAdvanced(t, engine, 12*time.Minute, nil, 1)
		requireInstances(t, store, 2)
		requireNoNextOccurrence(t, store)
	})

	t.Run("several intervals at once fire it once", func(t *testing.T) {
		store, engine := newAdvanceEngine(t)
		deployTimerStartEvent(t, engine, fixture, placeholder, "R3/PT5M")

		requireAdvanced(t, engine, 12*time.Minute, nil, 1)
		requireInstances(t, store, 1)
		requireNextOccurrenceIn(t, store, 3*time.Minute)
	})

	t.Run("past the last repetition it fires once and ends", func(t *testing.T) {
		store, engine := newAdvanceEngine(t)
		deployTimerStartEvent(t, engine, fixture, placeholder, "R3/PT5M")

		requireAdvanced(t, engine, time.Hour, nil, 1)
		requireInstances(t, store, 1)
		requireNoNextOccurrence(t, store)
	})

	t.Run("unlimited repetitions go on", func(t *testing.T) {
		store, engine := newAdvanceEngine(t)
		deployTimerStartEvent(t, engine, fixture, placeholder, "R/PT5M")

		requireAdvanced(t, engine, time.Hour, nil, 1)
		requireInstances(t, store, 1)
		requireNextOccurrenceIn(t, store, 5*time.Minute)
	})

	t.Run("dates given in the model stay", func(t *testing.T) {
		start := time.Now().Add(5 * time.Minute).Truncate(time.Second)
		for name, cycle := range map[string]string{
			"start and duration": "R3/" + start.UTC().Format(time.RFC3339) + "/PT5M",
			"start and end":      "R3/" + start.UTC().Format(time.RFC3339) + "/" + start.Add(5*time.Minute).UTC().Format(time.RFC3339),
			"duration and end":   "R3/PT5M/" + start.Add(10*time.Minute).UTC().Format(time.RFC3339),
		} {
			t.Run(name, func(t *testing.T) {
				store, engine := newAdvanceEngine(t)
				deployTimerStartEvent(t, engine, fixture, placeholder, cycle)
				assert.WithinDuration(t, start, onlyWaitingTimer(t, store).DueAt, 0)

				requireAdvanced(t, engine, 5*time.Minute, nil, 1)
				requireInstances(t, store, 1)

				assert.WithinDuration(t, start.Add(5*time.Minute), onlyWaitingTimer(t, store).DueAt, 0,
					"the second occurrence of the model")
			})
		}
	})

	t.Run("a start which has passed brings the same occurrence again", func(t *testing.T) {
		store, engine := newAdvanceEngine(t)
		start := time.Now().Add(-12 * time.Minute).Truncate(time.Second)
		deployTimerStartEvent(t, engine, fixture, placeholder, "R/"+start.UTC().Format(time.RFC3339)+"/PT5M")
		next := start.Add(15 * time.Minute)
		assert.WithinDuration(t, next, onlyWaitingTimer(t, store).DueAt, 0)

		requireAdvanced(t, engine, 5*time.Minute, nil, 1)
		requireInstances(t, store, 1)

		assert.WithinDuration(t, next, onlyWaitingTimer(t, store).DueAt, 0)
	})

	t.Run("cron comes to the same tick again", func(t *testing.T) {
		store, engine := newAdvanceEngine(t)
		deployTimerStartEvent(t, engine, fixture, placeholder, "0 0 1 1 *")
		newYear := onlyWaitingTimer(t, store).DueAt

		requireAdvanced(t, engine, 366*24*time.Hour, nil, 1)
		requireInstances(t, store, 1)

		assert.WithinDuration(t, newYear, onlyWaitingTimer(t, store).DueAt, 0)
	})

	t.Run("a boundary event", func(t *testing.T) {
		store, engine := newAdvanceEngine(t)
		startAdvanceInstance(t, engine, "timer-boundary-event-noninterrupting-timeCycle.bpmn", "R2/PT1S", "R3/PT5M")

		for occurrence := 1; occurrence <= 3; occurrence++ {
			requireAdvanced(t, engine, 5*time.Minute, nil, 1)
			jobs, err := store.FindActiveJobsByType(t.Context(), "simple-job-2")
			require.NoError(t, err)
			assert.Len(t, jobs, occurrence)
		}
		requireNoNextOccurrence(t, store)
	})
}

func TestAdvanceTimersOfAProcessInstanceTakesInTheInstancesBelowIt(t *testing.T) {
	store, engine := newAdvanceEngine(t)
	deployAdvanceProcess(t, engine, "simple-timer-catch-event.bpmn", "PT1S", "PT5M") // the called process
	nested := deployAdvanceProcess(t, engine, "timer_advance/timer-advance-nested-scopes.bpmn")
	deployTimerStartEvent(t, engine, "process_definition_start_event/timer-start-event-process.bpmn",
		"2026-03-28T10:00:00Z", time.Now().Add(5*time.Minute).UTC().Format(time.RFC3339))
	instance, err := engine.CreateInstanceByKey(t.Context(), nested, nil)
	require.NoError(t, err)
	instanceKey := instance.ProcessInstance().Key
	requireWaitingTimers(t, store, 7) // six of the instance and the start event
	own := waitingTimerKeys(store)
	_, err = engine.CreateInstanceByKey(t.Context(), nested, nil)
	require.NoError(t, err)
	requireWaitingTimers(t, store, 13)
	others := map[int64]time.Time{}
	for _, timer := range timersInState(store, runtime.TimerStateCreated) {
		if timer.ProcessInstanceKey == nil || !slices.Contains(own, timer.Key) {
			others[timer.Key] = timer.DueAt
		}
	}
	require.Len(t, others, 7, "the other instance and the start event")

	requireAdvanced(t, engine, 5*time.Minute, &instanceKey, 6)
	assert.Len(t, timersInState(store, runtime.TimerStateTriggered), 6, "the timers of all scopes fire")
	assert.Len(t, timersInState(store, runtime.TimerStateCreated), 8, "the event sub process has begun, and waits for the timer in its body")
	requireAdvanced(t, engine, 5*time.Minute, &instanceKey, 1)

	requireInstanceState(t, store, instanceKey, runtime.ActivityStateCompleted)
	left := map[int64]time.Time{}
	for _, timer := range timersInState(store, runtime.TimerStateCreated) {
		left[timer.Key] = timer.DueAt
	}
	assert.Equal(t, others, left, "no other timer is touched")
}

func TestAdvanceTimersOfAnUnknownProcessInstanceIsNotFound(t *testing.T) {
	store, engine := newAdvanceEngine(t)
	startAdvanceInstance(t, engine, "simple-timer-catch-event.bpmn", "PT1S", "PT5M")
	before := onlyWaitingTimer(t, store).DueAt
	unknown := engine.generateKey()

	_, err := engine.AdvanceTimers(t.Context(), 5*time.Minute, &unknown)

	require.ErrorIs(t, err, storage.ErrNotFound)
	assert.Equal(t, before, onlyWaitingTimer(t, store).DueAt)
}

func TestAdvanceTimersAtOnceFiresEveryTimerOnce(t *testing.T) {
	store, engine := newAdvanceEngine(t)
	process := deployAdvanceProcess(t, engine, "simple-timer-catch-event.bpmn", "PT1S", "PT5M")
	const instances = 20
	keys := make([]int64, 0, instances)
	for range instances {
		instance, err := engine.CreateInstanceByKey(t.Context(), process, nil)
		require.NoError(t, err)
		keys = append(keys, instance.ProcessInstance().Key)
	}

	var advances sync.WaitGroup
	for range 10 {
		advances.Go(func() {
			_, err := engine.AdvanceTimers(t.Context(), 5*time.Minute, nil)
			assert.NoError(t, err)
		})
	}
	advances.Wait()

	for _, key := range keys {
		requireInstanceState(t, store, key, runtime.ActivityStateCompleted)
	}
	assert.Len(t, timersInState(store, runtime.TimerStateTriggered), instances)
	assert.Empty(t, timersInState(store, runtime.TimerStateCreated))
}

func newAdvanceEngine(t *testing.T) (*inmemory.Storage, *Engine) {
	t.Helper()
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store), EngineWithPollTimerDelay(time.Hour), EngineWithTestMode(true))
	require.NoError(t, engine.Start(t.Context()))
	t.Cleanup(engine.Stop)
	return store, &engine
}

// deployAdvanceProcess deploys a test case with strings of it replaced, given
// as pairs of old and new, and returns the key of the definition.
func deployAdvanceProcess(t *testing.T, engine *Engine, fixture string, oldnew ...string) int64 {
	t.Helper()
	xml, err := os.ReadFile("./test-cases/" + fixture)
	require.NoError(t, err)
	replaced := strings.NewReplacer(oldnew...).Replace(string(xml))
	if len(oldnew) > 0 {
		require.NotEqual(t, string(xml), replaced)
	}
	definition, err := engine.LoadFromBytes(t.Context(), []byte(replaced), engine.generateKey())
	require.NoError(t, err)
	return definition.Key
}

func deployTimerStartEvent(t *testing.T, engine *Engine, fixture string, oldnew ...string) {
	t.Helper()
	key := deployAdvanceProcess(t, engine, fixture, oldnew...)
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(t.Context(), key))
}

func startAdvanceInstance(t *testing.T, engine *Engine, fixture string, oldnew ...string) int64 {
	t.Helper()
	instance, err := engine.CreateInstanceByKey(t.Context(), deployAdvanceProcess(t, engine, fixture, oldnew...), nil)
	require.NoError(t, err)
	return instance.ProcessInstance().Key
}

func requireAdvanced(t *testing.T, engine *Engine, by time.Duration, processInstanceKey *int64, expected int64) {
	t.Helper()
	advanced, err := engine.AdvanceTimers(t.Context(), by, processInstanceKey)
	require.NoError(t, err)
	require.Equal(t, expected, advanced)
}

func timersInState(store *inmemory.Storage, state runtime.TimerState) []runtime.Timer {
	var timers []runtime.Timer
	for _, timer := range store.Copy().Timers {
		if timer.TimerState == state {
			timers = append(timers, timer)
		}
	}
	return timers
}

func requireWaitingTimers(t *testing.T, store *inmemory.Storage, expected int) {
	t.Helper()
	require.Eventually(t, func() bool {
		return len(timersInState(store, runtime.TimerStateCreated)) == expected
	}, 5*time.Second, 5*time.Millisecond, "%d timers wait", expected)
}

func waitingTimerKeys(store *inmemory.Storage) []int64 {
	var keys []int64
	for _, timer := range timersInState(store, runtime.TimerStateCreated) {
		keys = append(keys, timer.Key)
	}
	return keys
}

func onlyWaitingTimer(t *testing.T, store *inmemory.Storage) runtime.Timer {
	t.Helper()
	waiting := timersInState(store, runtime.TimerStateCreated)
	require.Len(t, waiting, 1)
	return waiting[0]
}

func requireNextOccurrenceIn(t *testing.T, store *inmemory.Storage, expected time.Duration) {
	t.Helper()
	require.WithinDuration(t, time.Now().Add(expected), onlyWaitingTimer(t, store).DueAt, 10*time.Second)
}

func requireNoNextOccurrence(t *testing.T, store *inmemory.Storage) {
	t.Helper()
	require.Empty(t, timersInState(store, runtime.TimerStateCreated))
}

func requireInstances(t *testing.T, store *inmemory.Storage, expected int) {
	t.Helper()
	require.Len(t, store.Copy().ProcessInstances, expected)
}

func requireInstanceState(t *testing.T, store *inmemory.Storage, key int64, expected runtime.ActivityState) {
	t.Helper()
	instance, err := store.FindProcessInstanceByKey(t.Context(), key)
	require.NoError(t, err)
	require.Equal(t, expected, instance.ProcessInstance().State)
}
