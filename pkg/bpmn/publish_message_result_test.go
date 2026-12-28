package bpmn

import (
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPublishMessageNamesTheInstanceItStarted shows a message which starts an
// instance is answered with the key of this instance, also where the receive
// task it starts takes the message itself.
func TestPublishMessageNamesTheInstanceItStarted(t *testing.T) {
	for name, tt := range map[string]struct {
		file        string
		messageName string
	}{
		"message start event": {
			file:        "./test-cases/process_definition_start_event/message-start-event-process.bpmn",
			messageName: "messageStartEventProcessRef",
		},
		"instantiating receive task": {
			file:        instantiatingReceiveTaskBpmn,
			messageName: instantiatingReceiveMessageName,
		},
	} {
		t.Run(name, func(t *testing.T) {
			store, engine := startPublishResultEngine(t)
			def, err := engine.LoadFromFile(t.Context(), tt.file)
			require.NoError(t, err)
			require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(t.Context(), def.Key))

			result, err := engine.PublishMessageByName(t.Context(), tt.messageName, nil, nil)
			require.NoError(t, err)

			instances := activeInstancesForDefinition(store.Copy(), def.Key)
			require.Len(t, instances, 1)
			assert.Equal(t, PublishMessageResult{
				ProcessInstanceKey: instances[0].ProcessInstance().Key,
				Outcome:            PublishMessageOutcomeStarted,
			}, result)
		})
	}
}

// TestPublishMessageNamesTheInstanceItReached covers the elements a running
// instance receives a message with.
func TestPublishMessageNamesTheInstanceItReached(t *testing.T) {
	for name, tt := range map[string]struct {
		file           string
		messageName    string
		correlationKey string
	}{
		"intermediate catch event": {
			file:           "./test-cases/message-intermediate-catch-event.bpmn",
			messageName:    "globalMsgRef",
			correlationKey: "correlation-key-one",
		},
		"event-based gateway": {
			file:           "./test-cases/message-EventBasedGateway.bpmn",
			messageName:    "msg-a",
			correlationKey: "key",
		},
		"receive task": {
			file:           "./test-cases/receive_task/receive-task-boundary-message-interrupting.bpmn",
			messageName:    "globalMsgRefMsgI",
			correlationKey: "correlation-key-receive-msg-i",
		},
		"interrupting boundary event": {
			file:           "./test-cases/message-boundary-event-interrupting.bpmn",
			messageName:    "simple-boundary",
			correlationKey: "message-boundary-event-interruptingCorrelationKey",
		},
		"non-interrupting boundary event": {
			file:           "./test-cases/message-boundary-event-noninterrupting.bpmn",
			messageName:    "simple-boundary",
			correlationKey: "order-1",
		},
		"interrupting event sub process": {
			file:           "./test-cases/message_event_subprocess/message-event-subprocess-interrupting.bpmn",
			messageName:    "globalMessageRef",
			correlationKey: "correlation-key-event-subprocess-1",
		},
		"non-interrupting event sub process": {
			file:           "./test-cases/message_event_subprocess/message-event-subprocess-non-interrupting.bpmn",
			messageName:    "messageNonInterruptingRef",
			correlationKey: "correlation-key-event-subprocess-non-interrupting",
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, engine := startPublishResultEngine(t)
			instance := createPublishResultInstance(t, engine, tt.file, map[string]any{"correlationKey": tt.correlationKey})

			result, err := engine.PublishMessageByName(t.Context(), tt.messageName, &tt.correlationKey, nil)

			require.NoError(t, err)
			assert.Equal(t, PublishMessageResult{
				ProcessInstanceKey: instance.ProcessInstance().Key,
				Outcome:            PublishMessageOutcomeCorrelated,
			}, result)
		})
	}
}

// TestPublishMessageInsideANestedInstanceNamesIt shows the result names the
// instance which held the subscription, as a job does, and not the instance
// around it.
func TestPublishMessageInsideANestedInstanceNamesIt(t *testing.T) {
	for name, tt := range map[string]struct {
		file           string
		variables      map[string]any
		messageName    string
		correlationKey string
		processType    runtime.ProcessType
	}{
		"sub process": {
			file:           "./test-cases/simple_sub_process_task.bpmn",
			variables:      map[string]any{"variable_name": "value"},
			messageName:    "InnerTestMessage",
			correlationKey: "testMessage",
			processType:    runtime.ProcessTypeSubProcess,
		},
		"multi-instance body": {
			file:           "./test-cases/receive_task/multi_instance_parallel_receive_task.bpmn",
			variables:      map[string]any{"testInputCollection": []string{"item-1", "item-2"}},
			messageName:    "receive task message",
			correlationKey: "item-1",
			processType:    runtime.ProcessTypeMultiInstance,
		},
	} {
		t.Run(name, func(t *testing.T) {
			store, engine := startPublishResultEngine(t)
			parent := createPublishResultInstance(t, engine, tt.file, tt.variables)
			var subscription runtime.MessageSubscription
			require.Eventually(t, func() bool {
				var err error
				subscription, err = store.FindMessageSubscriptionByName(t.Context(), tt.messageName, &tt.correlationKey, runtime.ActivityStateActive)
				return err == nil
			}, 2*time.Second, 25*time.Millisecond)

			result, err := engine.PublishMessageByKey(t.Context(), subscription.MessageSubscription().Key, nil)

			require.NoError(t, err)
			assert.Equal(t, PublishMessageOutcomeCorrelated, result.Outcome)
			child, err := store.FindProcessInstanceByKey(t.Context(), result.ProcessInstanceKey)
			require.NoError(t, err)
			assert.Equal(t, tt.processType, child.Type())
			require.NotNil(t, child.GetParentProcessInstanceKey())
			assert.Equal(t, parent.ProcessInstance().Key, *child.GetParentProcessInstanceKey())
		})
	}
}

// TestPublishMessageOnAConsumedSubscriptionNamesNoInstance shows a publication
// which finds its subscription consumed by another one claims no instance.
func TestPublishMessageOnAConsumedSubscriptionNamesNoInstance(t *testing.T) {
	for name, file := range map[string]string{
		"message start event":        "./test-cases/process_definition_start_event/message-start-event-process.bpmn",
		"instantiating receive task": instantiatingReceiveTaskBpmn,
	} {
		t.Run(name, func(t *testing.T) {
			store, engine := startPublishResultEngine(t)
			def, err := engine.LoadFromFile(t.Context(), file)
			require.NoError(t, err)
			require.NoError(t, engine.RegisterProcessDefinitionSubscriptions(t.Context(), def.Key))
			subscriptions := definitionMessageSubscriptionsForDefinition(store, def.Key)
			require.Len(t, subscriptions, 1)

			assertOnlyTheFirstPublicationNamesAnInstance(t, engine, subscriptions[0], PublishMessageOutcomeStarted)
		})
	}

	t.Run("event sub process", func(t *testing.T) {
		store, engine := startPublishResultEngine(t)
		createPublishResultInstance(t, engine, "./test-cases/message_event_subprocess/message-event-subprocess-non-interrupting.bpmn", nil)
		correlationKey := "correlation-key-event-subprocess-non-interrupting"
		subscription, err := store.FindMessageSubscriptionByName(t.Context(), "messageNonInterruptingRef", &correlationKey, runtime.ActivityStateActive)
		require.NoError(t, err)

		assertOnlyTheFirstPublicationNamesAnInstance(t, engine, subscription, PublishMessageOutcomeCorrelated)
	})
}

// TestPublishMessageOnAnEndedInstanceNamesNoInstance publishes to an event sub
// process whose instance ended after the subscription was read.
func TestPublishMessageOnAnEndedInstanceNamesNoInstance(t *testing.T) {
	store, engine := startPublishResultEngine(t)
	instance := createPublishResultInstance(t, engine, "./test-cases/message_event_subprocess/message-event-subprocess-interrupting.bpmn", nil)
	correlationKey := "correlation-key-event-subprocess-1"
	subscription, err := store.FindMessageSubscriptionByName(t.Context(), "globalMessageRef", &correlationKey, runtime.ActivityStateActive)
	require.NoError(t, err)
	require.NoError(t, engine.CancelInstanceByKey(t.Context(), instance.ProcessInstance().Key))

	result, err := engine.PublishMessage(t.Context(), subscription, nil)

	require.NoError(t, err)
	assert.Equal(t, PublishMessageResult{}, result)
}

func assertOnlyTheFirstPublicationNamesAnInstance(t *testing.T, engine *Engine, subscription runtime.MessageSubscription, outcome PublishMessageOutcome) {
	t.Helper()
	first, err := engine.PublishMessage(t.Context(), subscription, nil)
	require.NoError(t, err)
	assert.Equal(t, outcome, first.Outcome)
	assert.NotZero(t, first.ProcessInstanceKey)

	second, err := engine.PublishMessage(t.Context(), subscription, nil)
	require.NoError(t, err)
	assert.Equal(t, PublishMessageResult{}, second)
}

func startPublishResultEngine(t *testing.T) (*inmemory.Storage, *Engine) {
	t.Helper()
	store := inmemory.NewStorage()
	engine := NewEngine(EngineWithStorage(store))
	require.NoError(t, engine.Start(t.Context()))
	t.Cleanup(engine.Stop)
	return store, &engine
}

func createPublishResultInstance(t *testing.T, engine *Engine, file string, variables map[string]any) runtime.ProcessInstance {
	t.Helper()
	def, err := engine.LoadFromFile(t.Context(), file)
	require.NoError(t, err)
	instance, err := engine.CreateInstanceByKey(t.Context(), def.Key, variables)
	require.NoError(t, err)
	return instance
}

// publishError drops the result of a publication for tests which only care whether it succeeded.
func publishError(_ PublishMessageResult, err error) error {
	return err
}
