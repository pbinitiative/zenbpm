package e2e

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/require"
)

func TestMessageStartEventCorrelation(t *testing.T) {
	t.Run("wrong message name does not start a process instance", func(t *testing.T) {
		suffix := messageEventTestSuffix()
		processID := fmt.Sprintf("message-start-wrong-name-%d", suffix)
		messageName := fmt.Sprintf("message-start-ref-%d", suffix)
		deployMessageStartDefinitionVersion(t, processID, messageName, fmt.Sprintf("message-start-wrong-name-job-%d", suffix))

		response, err := app.restClient.PublishMessageWithResponse(t.Context(), zenclient.PublishMessageJSONRequestBody{
			CorrelationKey: nil,
			MessageName:    messageName + "-wrong",
			Variables:      &map[string]any{"messagePayloadVar": "ignored"},
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusNotFound, response.StatusCode())

		waitForProcessInstancesByBPMNProcessID(t, processID, 0)
	})

	t.Run("correlation key is ignored for a definition-level message start subscription", func(t *testing.T) {
		definition := deployUniqueMessageStartEventDefinition(t, "correlation-key")
		correlationKey := "instance-only-correlation-key"

		response, err := app.restClient.PublishMessageWithResponse(t.Context(), zenclient.PublishMessageJSONRequestBody{
			CorrelationKey: &correlationKey,
			MessageName:    definition.messageName,
			Variables:      &map[string]any{"messagePayloadVar": "delivered"},
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, response.StatusCode())

		instances := waitForProcessInstancesByBPMNProcessID(t, definition.processID, 1)
		instance := instances[0]
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})
		assertProcessInstanceVariables(t, instance.Key, map[string]any{
			"messagePayloadVar": "delivered",
		})
	})

	t.Run("message start uses the latest deployed process definition version", func(t *testing.T) {
		suffix := messageEventTestSuffix()
		processID := fmt.Sprintf("message-start-latest-version-%d", suffix)
		messageName := fmt.Sprintf("message-start-latest-version-ref-%d", suffix)
		firstDefinitionKey := deployMessageStartDefinitionVersion(t, processID, messageName, fmt.Sprintf("message-start-latest-version-job-%d-v1", suffix))
		secondDefinitionKey := deployMessageStartDefinitionVersion(t, processID, messageName, fmt.Sprintf("message-start-latest-version-job-%d-v2", suffix))
		require.NotEqual(t, firstDefinitionKey, secondDefinitionKey)

		response, err := app.restClient.PublishMessageWithResponse(t.Context(), zenclient.PublishMessageJSONRequestBody{
			CorrelationKey: nil,
			MessageName:    messageName,
			Variables:      &map[string]any{"messagePayloadVar": "latest"},
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, response.StatusCode())

		instances := waitForProcessInstancesByBPMNProcessID(t, processID, 1)
		require.Equal(t, secondDefinitionKey, instances[0].ProcessDefinitionKey)
		require.Equal(t, zenclient.ProcessInstanceStateActive, instances[0].State)
		require.NotEqual(t, firstDefinitionKey, instances[0].ProcessDefinitionKey)
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instances[0].Key)
		})
	})
}

// A deployment whose start events cannot be registered, here because of a
// timer start event with a value the engine cannot read, answers 500 after its
// version is stored. It must not take the start events of the process with
// it: the message still starts an instance, of the previous version.
func TestDeploymentWhichFailsToRegisterKeepsTheMessageStartOfThePreviousVersion(t *testing.T) {
	suffix := messageEventTestSuffix()
	processID := fmt.Sprintf("message-start-kept-%d", suffix)
	messageName := fmt.Sprintf("message-start-kept-ref-%d", suffix)
	jobType := fmt.Sprintf("message-start-kept-job-%d", suffix)
	firstDefinitionKey := deployMessageStartDefinitionVersion(t, processID, messageName, jobType)

	bpmnData, err := readE2ETestDataBPMN(messageStartEventFixturePath)
	require.NoError(t, err)
	content := strings.NewReplacer(
		"message-start-event-process-1", processID,
		"messageStartEventProcessRef", messageName,
		"input-task-for-message-start-event-test", jobType+"-v2",
	).Replace(string(bpmnData))
	const endOfProcess = "</bpmn:process>"
	require.Equal(t, 1, strings.Count(content, endOfProcess))
	content = strings.Replace(content, endOfProcess, `<bpmn:startEvent id="unreadable-timer-start">
      <bpmn:timerEventDefinition id="unreadable-timer"><bpmn:timeDate>next tuesday</bpmn:timeDate></bpmn:timerEventDefinition>
    </bpmn:startEvent>
  `+endOfProcess, 1)

	response, err := app.restClient.CreateProcessDefinitionWithBodyWithResponse(t.Context(), "application/octet-stream", strings.NewReader(content))
	require.NoError(t, err)
	require.Equal(t, http.StatusInternalServerError, response.StatusCode(), string(response.Body))
	require.Contains(t, string(response.Body), "is stored, but its subscriptions are not registered")

	publishMessageStartEvent(t, messageName, map[string]any{"messagePayloadVar": "kept"})
	instances := waitForProcessInstancesByBPMNProcessID(t, processID, 1)
	t.Cleanup(func() {
		cleanupOwnedProcessInstance(t, instances[0].Key)
	})
	require.Equal(t, firstDefinitionKey, instances[0].ProcessDefinitionKey, "the previous version still starts the process")
}

func deployMessageStartDefinitionVersion(t testing.TB, processID string, messageName string, jobType string) int64 {
	t.Helper()

	return deployMessageStartDefinition(t, processID, messageName, jobType)
}

// A registration can also fail when it is written: here the new version adds a
// start event for a message name which another process holds, and the storage
// refuses it. The message start event the previous version had must go on
// starting instances, also after the deployment is repeated.
func TestRegistrationWhichFailsWhenItIsWrittenKeepsTheMessageStartOfThePreviousVersion(t *testing.T) {
	suffix := messageEventTestSuffix()
	takenName := fmt.Sprintf("message-start-taken-ref-%d", suffix)
	deployMessageStartDefinitionVersion(t, fmt.Sprintf("message-start-holder-%d", suffix), takenName, fmt.Sprintf("message-start-holder-job-%d", suffix))

	processID := fmt.Sprintf("message-start-written-%d", suffix)
	messageName := fmt.Sprintf("message-start-written-ref-%d", suffix)
	jobType := fmt.Sprintf("message-start-written-job-%d", suffix)
	firstDefinitionKey := deployMessageStartDefinitionVersion(t, processID, messageName, jobType)

	bpmnData, err := readE2ETestDataBPMN(messageStartEventFixturePath)
	require.NoError(t, err)
	content := strings.NewReplacer(
		"message-start-event-process-1", processID,
		"messageStartEventProcessRef", messageName,
		"input-task-for-message-start-event-test", jobType+"-v2",
	).Replace(string(bpmnData))
	const endOfProcess = "</bpmn:process>"
	require.Equal(t, 1, strings.Count(content, endOfProcess))
	content = strings.Replace(content, endOfProcess, `<bpmn:startEvent id="taken-message-start">
      <bpmn:messageEventDefinition id="taken-message-definition" messageRef="Message_taken" />
    </bpmn:startEvent>
  `+endOfProcess+`
  <bpmn:message id="Message_taken" name="`+takenName+`" />`, 1)

	for range 2 {
		response, err := app.restClient.CreateProcessDefinitionWithBodyWithResponse(t.Context(), "application/octet-stream", strings.NewReader(content))
		require.NoError(t, err)
		require.Equal(t, http.StatusInternalServerError, response.StatusCode(), string(response.Body))
		require.Contains(t, string(response.Body), "is stored, but its subscriptions are not registered")
		require.Contains(t, string(response.Body), "has already active subscription")
		require.NotContains(t, string(response.Body), "are not put back")
	}

	publishMessageStartEvent(t, messageName, map[string]any{"messagePayloadVar": "kept"})
	instances := waitForProcessInstancesByBPMNProcessID(t, processID, 1)
	t.Cleanup(func() {
		cleanupOwnedProcessInstance(t, instances[0].Key)
	})
	require.Equal(t, firstDefinitionKey, instances[0].ProcessDefinitionKey, "the previous version still starts the process")
}
