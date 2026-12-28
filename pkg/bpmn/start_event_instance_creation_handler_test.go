package bpmn

import (
	"os"
	"strings"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPublishMessageOnInstanceCreation_KeepsDefinitionSubscription verifies that a message which starts an
// instance leaves the DefinitionMessageSubscription of the start event Active, with its key, so that a
// publisher which looked it up before can start another instance with it.
func TestPublishMessageOnInstanceCreation_KeepsDefinitionSubscription(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	startErr := engine.Start(t.Context())
	defer engine.Stop()
	require.NoError(t, startErr)

	def, err := engine.LoadFromFile(t.Context(), "./test-cases/process_definition_start_event/message-start-event-process.bpmn")
	require.NoError(t, err)
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(t.Context(), def.Key))

	subsBefore := definitionMessageSubscriptionsForDefinition(store, def.Key)
	require.Len(t, subsBefore, 1)
	originalKey := subsBefore[0].MessageSubscription().Key

	for published := 1; published <= 2; published++ {
		require.NoError(t, publishError(engine.PublishMessageByKey(t.Context(), originalKey, nil)))

		assert.Len(t, activeInstancesForDefinition(store, def.Key), published)
		subsAfter := definitionMessageSubscriptionsForDefinition(store, def.Key)
		require.Len(t, subsAfter, 1)
		assert.Equal(t, originalKey, subsAfter[0].MessageSubscription().Key)
		assert.Equal(t, runtime.ActivityStateActive, subsAfter[0].MessageSubscription().State)
	}
}

// TestProcessTimerTriggerOnInstanceCreation_DoesNotRenewTimer verifies that triggering a
// definition-level `timeDate` timer marks the original timer as Triggered and does NOT register
// a fresh Created timer for the same start event. `timeDate` is a one-shot trigger per BPMN
// semantics — renewing it would create a new past-due timer that fires immediately, causing a
// cascade of duplicate process instances.
func TestProcessTimerTriggerOnInstanceCreation_DoesNotRenewTimer(t *testing.T) {
	store := inmemory.NewStorage()
	// Use a long pollTimerDelay so the engine's timer manager does not pick up any timer
	// during this synchronous test. We Stop() the engine immediately after asserting.
	engine := NewEngine(EngineWithStorage(store), EngineWithPollTimerDelay(1*time.Hour))
	startErr := engine.Start(t.Context())
	defer engine.Stop()
	require.NoError(t, startErr)

	bpmnData, err := os.ReadFile("./test-cases/process_definition_start_event/timer-start-event-process.bpmn")
	require.NoError(t, err)
	futureTimeDate := time.Now().Add(100 * 365 * 24 * time.Hour).UTC().Format(time.RFC3339)
	xmlData := []byte(strings.ReplaceAll(string(bpmnData), "2026-03-28T10:00:00Z", futureTimeDate))

	def, err := engine.LoadFromBytes(t.Context(), xmlData, engine.generateKey())
	require.NoError(t, err)

	// Inject a Created timer manually so we can trigger it deterministically without the timer manager.
	timerKey := engine.generateKey()
	timer := runtime.Timer{
		Key:                  timerKey,
		ElementId:            "timerStartEvent_1234",
		ProcessDefinitionKey: def.Key,
		ProcessInstanceKey:   nil,
		Token:                nil,
		TimerState:           runtime.TimerStateCreated,
		CreatedAt:            time.Now(),
		DueAt:                time.Now(),
	}
	require.NoError(t, store.SaveTimer(t.Context(), timer))

	h := engine.NewTaskHandler().
		Type("input-task-for-timer-start-event-test").
		Handler(func(job ActivatedJob) {})
	defer engine.RemoveHandler(h)

	_, _, err = engine.TriggerTimer(t.Context(), timer)
	require.NoError(t, err)

	var triggered, created int
	for _, ts := range store.Timers {
		if ts.ProcessDefinitionKey != def.Key {
			continue
		}
		switch ts.TimerState {
		case runtime.TimerStateTriggered:
			triggered++
		case runtime.TimerStateCreated:
			created++
		}
	}
	assert.Equal(t, 1, triggered, "the original timer must be Triggered")
	assert.Equal(t, 0, created, "no fresh Created timer must be registered: timeDate timer-start events are one-shot")

	persisted, err := store.GetTimer(t.Context(), timerKey)
	require.NoError(t, err)
	assert.Equal(t, runtime.TimerStateTriggered, persisted.TimerState,
		"the original timer (looked up by key) must be Triggered")
}

// TestPublishMessageOnInstanceCreation_FailedOutputMappingKeepsSubscriptionActive verifies that a
// message start event whose output mapping cannot be evaluated does NOT consume the subscription.
// The mapping is a deterministic, definition-level error: consuming the trigger would drop the
// message payload while creating neither a process instance nor an incident, leaving nothing for an
// operator to replay. Leaving the subscription Active keeps the message publishable after a fix.
func TestPublishMessageOnInstanceCreation_FailedOutputMappingKeepsSubscriptionActive(t *testing.T) {
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	err := engine.Start(t.Context())
	defer engine.Stop()
	require.NoError(t, err)

	h := engine.NewTaskHandler().
		Type("input-task-for-message-start-event-test").
		Handler(func(_ ActivatedJob) {})
	defer engine.RemoveHandler(h)

	bpmnData, err := os.ReadFile("./test-cases/process_definition_start_event/message-start-event-process.bpmn")
	require.NoError(t, err)
	// Attach an unparseable output mapping to the message start event. An undefined variable would not
	// do: the FEEL runtime resolves those to nil rather than failing.
	const startEventExtensionElements = `<bpmn:extensionElements />`
	require.Contains(t, string(bpmnData), startEventExtensionElements)
	xmlData := []byte(strings.Replace(string(bpmnData), startEventExtensionElements, `<bpmn:extensionElements>
        <zenbpm:ioMapping>
          <zenbpm:output source="=iban: &#34;DE456&#34;	" target="mapped" />
        </zenbpm:ioMapping>
      </bpmn:extensionElements>`, 1))

	def, err := engine.LoadFromBytes(t.Context(), xmlData, engine.generateKey())
	require.NoError(t, err)
	require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(t.Context(), def.Key))

	subsBefore := definitionMessageSubscriptionsForDefinition(store, def.Key)
	require.Len(t, subsBefore, 1)
	originalKey := subsBefore[0].MessageSubscription().Key

	_, err = engine.PublishMessageByName(t.Context(), "messageStartEventProcessRef", nil, map[string]any{"payload": "kept"})
	require.Error(t, err, "an unevaluatable start-event output mapping must surface to the publisher")
	assert.ErrorContains(t, err, "failed to apply output mappings")

	subsAfter := definitionMessageSubscriptionsForDefinition(store, def.Key)
	require.Len(t, subsAfter, 1, "a failed mapping must neither consume nor renew the subscription")
	assert.Equal(t, originalKey, subsAfter[0].MessageSubscription().Key)
	assert.Equal(t, runtime.ActivityStateActive, subsAfter[0].MessageSubscription().State,
		"the subscription must stay Active so the message can be republished once the mapping is fixed")

	for _, pi := range store.ProcessInstances {
		piData := pi.ProcessInstance()
		if piData.Definition != nil && piData.Definition.Key == def.Key {
			t.Fatalf("no process instance must be created when the start event output mapping fails")
		}
	}
}
