package bpmn

import (
	"context"
	"errors"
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

const concurrentStartTriggers = 20

// TestConcurrentStartMessagesEachStartAnInstance publishes one start message
// many times at once, by its name and by the key of its subscription, which a
// node resolves the name to before it calls the partition leader.
func TestConcurrentStartMessagesEachStartAnInstance(t *testing.T) {
	const messageName = "messageStartEventProcessRef"
	for name, publish := range map[string]func(engine *Engine, subscriptionKey int64) (PublishMessageResult, error){
		"by name": func(engine *Engine, _ int64) (PublishMessageResult, error) {
			return engine.PublishMessageByName(t.Context(), messageName, nil, nil)
		},
		"by subscription key": func(engine *Engine, subscriptionKey int64) (PublishMessageResult, error) {
			return engine.PublishMessageByKey(t.Context(), subscriptionKey, nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			store, engine := startPublishResultEngine(t)
			def, err := engine.LoadFromFile(t.Context(), "./test-cases/process_definition_start_event/message-start-event-process.bpmn")
			require.NoError(t, err)
			require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(t.Context(), def.Key))
			subscriptions := definitionMessageSubscriptionsForDefinition(store, def.Key)
			require.Len(t, subscriptions, 1)

			results, errs := runAtOnce(concurrentStartTriggers, func() (PublishMessageResult, error) {
				return publish(engine, subscriptions[0].Key)
			})

			var answered, started []int64
			for i, result := range results {
				if assert.NoError(t, errs[i]) && assert.Equal(t, PublishMessageOutcomeStarted, result.Outcome) {
					answered = append(answered, result.ProcessInstanceKey)
				}
			}
			for _, instance := range activeInstancesForDefinition(store.Copy(), def.Key) {
				started = append(started, instance.ProcessInstance().Key)
			}
			assert.Len(t, started, concurrentStartTriggers)
			assert.ElementsMatch(t, started, answered, "every publication names an instance of its own")
		})
	}
}

// TestConcurrentMessagesForAnInstantiatingReceiveTaskStartOneInstance shows
// that an instantiating receive task, which has one active instance at a time,
// refuses the publications which lose the race.
func TestConcurrentMessagesForAnInstantiatingReceiveTaskStartOneInstance(t *testing.T) {
	store, engine := startPublishResultEngine(t)
	def, err := engine.LoadFromFile(t.Context(), instantiatingReceiveTaskBpmn)
	require.NoError(t, err)
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(t.Context(), def.Key))
	subscriptions := definitionMessageSubscriptionsForDefinition(store, def.Key)
	require.Len(t, subscriptions, 1)
	// a copy, as the publications share the one the store holds
	subscription := *subscriptions[0]

	results, errs := runAtOnce(concurrentStartTriggers, func() (PublishMessageResult, error) {
		return engine.PublishMessage(t.Context(), &subscription, nil)
	})

	var answered []int64
	for i, result := range results {
		if errs[i] != nil {
			assert.ErrorIs(t, errs[i], storage.ErrNotFound)
			assert.Equal(t, PublishMessageResult{}, result)
			continue
		}
		assert.Equal(t, PublishMessageOutcomeStarted, result.Outcome)
		answered = append(answered, result.ProcessInstanceKey)
	}
	instances := activeInstancesForDefinition(store.Copy(), def.Key)
	require.Len(t, instances, 1)
	assert.Equal(t, []int64{instances[0].ProcessInstance().Key}, answered)
}

// TestMessagesByNameStartOneInstanceOfAnInstantiatingReceiveTask publishes by
// name while the instance starts. Its receive task waits for the same message
// until the message which started the instance is applied: another publication
// must not take its place.
func TestMessagesByNameStartOneInstanceOfAnInstantiatingReceiveTask(t *testing.T) {
	const publishers, publicationsEach, rounds = 8, 20, 30
	const correlationKey = "correlation-key-receive-msg-i-inst"
	data, err := os.ReadFile(instantiatingReceiveTaskBpmn)
	require.NoError(t, err)
	const subscriptionXML = `<zenbpm:subscription correlationKey="=&#34;` + correlationKey + `&#34;" />`
	require.Contains(t, string(data), subscriptionXML)

	for name, tt := range map[string]struct {
		xml     string
		publish func(engine *Engine) (PublishMessageResult, error)
	}{
		"message without a correlation key": {
			xml: strings.Replace(string(data), subscriptionXML, "", 1),
			publish: func(engine *Engine) (PublishMessageResult, error) {
				return engine.PublishMessageByName(t.Context(), instantiatingReceiveMessageName, nil, nil)
			},
		},
		"message with the correlation key of the task": {
			xml: string(data),
			publish: func(engine *Engine) (PublishMessageResult, error) {
				// a node publishes to the definition where no instance waits for the key
				result, err := engine.PublishMessageByName(t.Context(), instantiatingReceiveMessageName, new(correlationKey), nil)
				if errors.Is(err, storage.ErrNotFound) {
					return engine.PublishMessageByName(t.Context(), instantiatingReceiveMessageName, nil, nil)
				}
				return result, err
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			for range rounds {
				store, engine := startPublishResultEngine(t)
				def, err := engine.LoadFromBytes(t.Context(), []byte(tt.xml), engine.generateKey())
				require.NoError(t, err)
				require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(t.Context(), def.Key))

				results, errs := runAtOnce(publishers, func() ([]PublishMessageResult, error) {
					var results []PublishMessageResult
					for range publicationsEach {
						result, err := tt.publish(engine)
						if errors.Is(err, storage.ErrNotFound) {
							continue
						}
						if err != nil {
							return nil, err
						}
						results = append(results, result)
					}
					return results, nil
				})

				require.NoError(t, errors.Join(errs...))
				instances := activeInstancesForDefinition(store.Copy(), def.Key)
				require.Len(t, instances, 1)
				require.Equal(t, []PublishMessageResult{{
					ProcessInstanceKey: instances[0].ProcessInstance().Key,
					Outcome:            PublishMessageOutcomeStarted,
				}}, slices.Concat(results...))
			}
		})
	}
}

// TestConcurrentFiringsOfAStartTimerStartOneInstance shows that a timer which
// is fired again starts nothing, which is no error, and that a cycle is renewed
// once.
func TestConcurrentFiringsOfAStartTimerStartOneInstance(t *testing.T) {
	data, err := os.ReadFile("./test-cases/process_definition_start_event/timer-start-event-process.bpmn")
	require.NoError(t, err)
	inAYear := time.Now().AddDate(1, 0, 0).UTC().Format(time.RFC3339)
	for name, tt := range map[string]struct {
		xml       []byte
		elementID string
		renewed   int
	}{
		"date": {
			xml:       []byte(strings.ReplaceAll(string(data), "2026-03-28T10:00:00Z", inAYear)),
			elementID: "timerStartEvent_1234",
		},
		"cycle": {
			xml:       cycleStartAndReceiveTaskXML("fired-cycle-process"),
			elementID: "start-by-timer",
			renewed:   1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			store, engine, timer := startTimerStartEvent(t, tt.xml, tt.elementID)

			_, errs := runAtOnce(concurrentStartTriggers, func() (*runtime.ProcessInstance, error) {
				instance, _, err := engine.TriggerTimer(context.Background(), timer)
				return instance, err
			})

			require.NoError(t, errors.Join(errs...))
			assert.Len(t, store.Copy().ProcessInstances, 1)
			timers, err := store.FindProcessDefinitionTimersByElement(t.Context(), timer.ProcessDefinitionKey, tt.elementID, runtime.TimerStateCreated)
			require.NoError(t, err)
			assert.Len(t, timers, tt.renewed)
		})
	}
}

// TestACancelledStartTimerStartsNothing fires a timer which was cancelled after
// it was read.
func TestACancelledStartTimerStartsNothing(t *testing.T) {
	store, engine, timer := startTimerStartEvent(t, cycleStartAndReceiveTaskXML("cancelled-timer-process"), "start-by-timer")
	cancelled := timer
	cancelled.TimerState = runtime.TimerStateCancelled
	require.NoError(t, store.SaveTimer(t.Context(), cancelled))

	_, _, err := engine.TriggerTimer(t.Context(), timer)

	require.NoError(t, err)
	assert.Empty(t, store.Copy().ProcessInstances)
	timers, err := store.FindProcessDefinitionTimersByElement(t.Context(), timer.ProcessDefinitionKey, "start-by-timer", runtime.TimerStateCreated)
	require.NoError(t, err)
	assert.Empty(t, timers)
}

// TestTheTimerOfAMessageStartEventMapsItsOutputs shows that an instance starts
// with the mapped outputs also where the timer of the start event started it
// and not its message.
func TestTheTimerOfAMessageStartEventMapsItsOutputs(t *testing.T) {
	const timerXML = `<bpmn:timerEventDefinition><bpmn:timeCycle>R/PT1H</bpmn:timeCycle></bpmn:timerEventDefinition>`
	const mappingXML = `<bpmn:extensionElements><zenbpm:ioMapping><zenbpm:output source="=&#34;value&#34;" target="mapped" /></zenbpm:ioMapping></bpmn:extensionElements>`
	xml := strings.Replace(string(messageStartXML("mixed-start")), `<bpmn:startEvent id="start">`, `<bpmn:startEvent id="start">`+mappingXML, 1)
	xml = strings.Replace(xml, `</bpmn:startEvent>`, timerXML+`</bpmn:startEvent>`, 1)
	xml = strings.Replace(xml, `<bpmn:definitions `, `<bpmn:definitions xmlns:zenbpm="http://zenbpm.pbinitiative.org/1.0" `, 1)
	store, engine, timer := startTimerStartEvent(t, []byte(xml), "start")

	_, _, err := engine.TriggerTimer(t.Context(), timer)

	require.NoError(t, err)
	instances := store.Copy().ProcessInstances
	require.Len(t, instances, 1)
	for _, instance := range instances {
		assert.Equal(t, "value", instance.ProcessInstance().VariableHolder.GetLocalVariable("mapped"))
	}
}

// startTimerStartEvent deploys a process on an engine which does not fire
// timers itself, and returns the timer of the start event.
func startTimerStartEvent(t *testing.T, xml []byte, elementID string) (*inmemory.Storage, *Engine, runtime.Timer) {
	t.Helper()
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store), EngineWithPollTimerDelay(time.Hour))
	require.NoError(t, engine.Start(t.Context()))
	t.Cleanup(engine.Stop)
	def, err := engine.LoadFromBytes(t.Context(), xml, engine.generateKey())
	require.NoError(t, err)
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(t.Context(), def.Key))
	timers, err := store.FindProcessDefinitionTimersByElement(t.Context(), def.Key, elementID, runtime.TimerStateCreated)
	require.NoError(t, err)
	require.Len(t, timers, 1)
	return store, &engine, timers[0]
}

// runAtOnce calls trigger from count goroutines which are let go together, and
// returns what each call returned.
func runAtOnce[T any](count int, trigger func() (T, error)) ([]T, []error) {
	results, errs := make([]T, count), make([]error, count)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range count {
		wg.Go(func() {
			<-start
			results[i], errs[i] = trigger()
		})
	}
	close(start)
	wg.Wait()
	return results, errs
}
