package e2e

import (
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPublishedMessageNamesTheInstanceItStarted shows a client which starts a
// process by message learns the key of the instance from the answer.
func TestPublishedMessageNamesTheInstanceItStarted(t *testing.T) {
	cleanProcessInstances(t)

	t.Run("message start event", func(t *testing.T) {
		definition := deployUniqueMessageStartEventDefinition(t, "publish-result")

		result := publishForResult(t, definition.messageName, nil)

		assert.Equal(t, zenclient.PublishMessageResultOutcomeStarted, *result.Outcome)
		instances := waitForProcessInstancesByBPMNProcessID(t, definition.processID, 1)
		assert.Equal(t, instances[0].Key, *result.ProcessInstanceKey)
		job := waitForProcessInstanceActiveJobByElementId(t, *result.ProcessInstanceKey, messageStartEventTaskID)
		assert.Equal(t, *result.ProcessInstanceKey, job.ProcessInstanceKey)
	})

	t.Run("message start event when no instance waits for the correlation key", func(t *testing.T) {
		definition := deployUniqueMessageStartEventDefinition(t, "publish-result-fallback")

		result := publishForResult(t, definition.messageName, new("nobody-waits-for-this-key"))

		assert.Equal(t, zenclient.PublishMessageResultOutcomeStarted, *result.Outcome)
		instances := waitForProcessInstancesByBPMNProcessID(t, definition.processID, 1)
		assert.Equal(t, instances[0].Key, *result.ProcessInstanceKey)
	})

	t.Run("instantiating receive task", func(t *testing.T) {
		const processID = "Process_msg_i_instantiating"
		_, err := deployGetDefinition(t, "receive_task/receive-task-boundary-message-interrupting-instantiating.bpmn", processID)
		require.NoError(t, err)

		result := publishForResult(t, "globalMsgRefMsgIInst", nil)

		assert.Equal(t, zenclient.PublishMessageResultOutcomeStarted, *result.Outcome)
		assert.Equal(t, waitForActiveInstanceKeyByBpmnProcessId(t, processID), *result.ProcessInstanceKey)
	})
}

// TestConcurrentStartMessagesEachStartAnInstance shows a start message which is
// answered 201 started the instance the answer names, however many are
// published at once, and none of them is refused.
func TestConcurrentStartMessagesEachStartAnInstance(t *testing.T) {
	const publications = 20
	for name, correlationKey := range map[string]*string{
		"without a correlation key":                          nil,
		"with a correlation key which no instance waits for": new("nobody-waits-for-this-key"),
	} {
		t.Run(name, func(t *testing.T) {
			cleanProcessInstances(t)
			definition := deployUniqueMessageStartEventDefinition(t, "concurrent")
			// the subscription is there once a first message has started an instance
			answered := []int64{*publishForResult(t, definition.messageName, correlationKey).ProcessInstanceKey}

			for _, response := range publishAtOnce(t, publications, definition.messageName, correlationKey) {
				if !assert.NotNil(t, response.JSON201, string(response.Body)) || !assert.NotNil(t, response.JSON201.ProcessInstanceKey, string(response.Body)) {
					continue
				}
				assert.Equal(t, new(zenclient.PublishMessageResultOutcomeStarted), response.JSON201.Outcome)
				answered = append(answered, *response.JSON201.ProcessInstanceKey)
			}
			var started []int64
			for _, instance := range waitForProcessInstancesByBPMNProcessID(t, definition.processID, publications+1) {
				started = append(started, instance.Key)
			}
			assert.ElementsMatch(t, started, answered)
		})
	}
}

// TestConcurrentMessagesForAnInstantiatingReceiveTaskStartOneInstance shows the
// messages which come too late for the one instance an instantiating receive
// task has at a time are refused.
func TestConcurrentMessagesForAnInstantiatingReceiveTaskStartOneInstance(t *testing.T) {
	const processID, messageName = "Process_msg_i_instantiating", "globalMsgRefMsgIInst"
	cleanProcessInstances(t)
	_, err := deployGetDefinition(t, "receive_task/receive-task-boundary-message-interrupting-instantiating.bpmn", processID)
	require.NoError(t, err)
	// the subscription is there once a first message has started an instance
	publishForResult(t, messageName, nil)

	for name, correlationKey := range map[string]*string{
		"without a correlation key": nil,
		// the task of the instance which starts waits for this key until its message is applied
		"with the correlation key of the task": new("correlation-key-receive-msg-i-inst"),
	} {
		t.Run(name, func(t *testing.T) {
			// the subscription is there again once the instance before is cancelled
			cleanProcessInstances(t)

			var answered []int64
			for _, response := range publishAtOnce(t, 20, messageName, correlationKey) {
				if response.StatusCode() == http.StatusNotFound {
					continue
				}
				if assert.NotNil(t, response.JSON201, string(response.Body)) && assert.NotNil(t, response.JSON201.ProcessInstanceKey, string(response.Body)) {
					answered = append(answered, *response.JSON201.ProcessInstanceKey)
				}
			}

			assert.Equal(t, []int64{waitForActiveInstanceKeyByBpmnProcessId(t, processID)}, answered)
		})
	}
}

// TestPublishedMessageNamesTheInstanceItReached shows the answer names the
// instance which waited for the message.
func TestPublishedMessageNamesTheInstanceItReached(t *testing.T) {
	for name, tt := range map[string]struct {
		file           string
		processID      string
		messageName    string
		correlationKey string
		// completes marks an instance the message ends in the background; the
		// cleanup of the next case must not cancel it at the same time
		completes bool
	}{
		"intermediate catch event": {
			file:           "message-intermediate-catch-event.bpmn",
			processID:      "message-intermediate-catch-event",
			messageName:    "globalMsgRef",
			correlationKey: "correlation-key-one",
		},
		"receive task": {
			file:           "receive_task/receive-task-boundary-message-noninterrupting.bpmn",
			processID:      "Process_msg_ni",
			messageName:    "globalMsgRefMsgNI",
			correlationKey: "correlation-key-receive-msg-ni",
		},
		"boundary event": {
			file:           "receive_task/receive-task-boundary-message-noninterrupting.bpmn",
			processID:      "Process_msg_ni",
			messageName:    "boundaryMsgRefNI",
			correlationKey: "correlation-key-boundary-msg-ni",
		},
		"event sub process": {
			file:           "message_event_subprocess/message-event-subprocess-interrupting.bpmn",
			processID:      "Process_messageEventSubProcessInterrupting",
			messageName:    "globalMessageRef",
			correlationKey: "correlation-key-event-subprocess-1",
			completes:      true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			// the fixtures share correlation keys, which only one instance can wait for
			cleanProcessInstances(t)
			definition, err := deployGetDefinition(t, tt.file, tt.processID)
			require.NoError(t, err)
			instance, err := createProcessInstance(t, &definition.Key, nil)
			require.NoError(t, err)

			result := publishForResult(t, tt.messageName, &tt.correlationKey)

			assert.Equal(t, zenclient.PublishMessageResultOutcomeCorrelated, *result.Outcome)
			assert.Equal(t, instance.Key, *result.ProcessInstanceKey)
			if tt.completes {
				waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
			}
		})
	}

	t.Run("event-based gateway", func(t *testing.T) {
		cleanProcessInstances(t)
		instance, correlationKey := createEventBasedGatewayInstance(t, "PT1H")

		result := publishForResult(t, eventBasedGatewayMessageName, &correlationKey)

		assert.Equal(t, zenclient.PublishMessageResultOutcomeCorrelated, *result.Outcome)
		assert.Equal(t, instance.Key, *result.ProcessInstanceKey)
	})

	t.Run("boundary event inside a sub process", func(t *testing.T) {
		cleanProcessInstances(t)
		definition, err := deployGetDefinition(t, "simple_sub_process_task.bpmn", "Simple_Sub_Process_Task_Process")
		require.NoError(t, err)
		instance, err := createProcessInstance(t, &definition.Key, map[string]any{"variable_name": "value"})
		require.NoError(t, err)
		child := waitForChildProcessInstance(t, instance.Key, 0)

		result := publishForResult(t, "InnerTestMessage", new("testMessage"))

		assert.Equal(t, zenclient.PublishMessageResultOutcomeCorrelated, *result.Outcome)
		assert.Equal(t, child.Key, *result.ProcessInstanceKey)
	})
}

// publishForResult publishes a message and requires an answer which names an
// instance. It retries while the subscription is not there yet.
func publishForResult(t testing.TB, messageName string, correlationKey *string) zenclient.PublishMessageResult {
	t.Helper()

	var result zenclient.PublishMessageResult
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		response, err := app.restClient.PublishMessageWithResponse(t.Context(), zenclient.PublishMessageJSONRequestBody{
			MessageName:    messageName,
			CorrelationKey: correlationKey,
		})
		require.NoError(collect, err)
		require.Equal(collect, http.StatusCreated, response.StatusCode(), string(response.Body))
		require.NotNil(collect, response.JSON201)
		result = *response.JSON201
	}, 10*time.Second, 100*time.Millisecond)
	require.NotNil(t, result.ProcessInstanceKey)
	require.NotNil(t, result.Outcome)
	return result
}

// publishAtOnce publishes a message count times in parallel and returns the
// answers.
func publishAtOnce(t testing.TB, count int, messageName string, correlationKey *string) []*zenclient.PublishMessageResponse {
	t.Helper()

	responses := make([]*zenclient.PublishMessageResponse, count)
	errs := make([]error, count)
	var wg sync.WaitGroup
	for i := range count {
		wg.Go(func() {
			responses[i], errs[i] = app.restClient.PublishMessageWithResponse(t.Context(), zenclient.PublishMessageJSONRequestBody{
				MessageName:    messageName,
				CorrelationKey: correlationKey,
			})
		})
	}
	wg.Wait()
	for _, err := range errs {
		require.NoError(t, err)
	}
	return responses
}
