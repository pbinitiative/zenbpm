package e2e

import (
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/require"
)

func TestMessageEndEventVariables(t *testing.T) {
	t.Run("Input mapping preserves required types, optional values, Unicode, identifiers and timestamps", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, messageEndEventPayloadPath)
		businessKey := uniqueMessageEndEventBusinessKey("payload")
		messageID := "db1ef6b5-af74-4df9-a364-e528c1af0d71"
		customerName := "Příliš žluťoučký kůň 🐎 – 東京"
		occurredAt := "2026-01-15T19:21:42.123+01:00"
		instance := createMessageEndEventProcessInstance(t, definitionKey, businessKey, messageEndEventPayloadVariables(
			businessKey,
			messageID,
			"order-žluťoučký-東京",
			customerName,
			occurredAt,
		))
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		completeJobForElementId(t, instance.Key, "prepare_publication", nil)
		publicationJob := waitForProcessInstanceActiveJobByElementId(t, instance.Key, messageEndEventElementID)

		require.Equal(t, "order-žluťoučký-東京", publicationJob.InputVariables["orderId"])
		require.Equal(t, float64(42.5), publicationJob.InputVariables["amount"])
		require.Equal(t, true, publicationJob.InputVariables["approved"])
		require.Equal(t, "order.completed", publicationJob.InputVariables["messageType"])
		require.Equal(t, businessKey, publicationJob.InputVariables["correlationId"])
		require.Equal(t, messageID, publicationJob.InputVariables["messageId"])
		require.Equal(t, customerName, publicationJob.InputVariables["customerName"])
		require.Equal(t, occurredAt, publicationJob.InputVariables["occurredAt"])
		require.Contains(t, publicationJob.InputVariables, "optionalNote")
		require.Nil(t, publicationJob.InputVariables["optionalNote"])
		require.Regexp(t, `^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`, publicationJob.InputVariables["messageId"])

		emittedAt, ok := publicationJob.InputVariables["emittedAt"].(string)
		require.True(t, ok, "emittedAt must be serialized as a string")
		require.Equal(t, occurredAt, emittedAt)
		_, err := time.Parse(time.RFC3339Nano, emittedAt)
		require.NoError(t, err, "emittedAt must contain an RFC3339 timestamp with an offset")
		_, err = time.Parse(time.RFC3339Nano, publicationJob.InputVariables["occurredAt"].(string))
		require.NoError(t, err, "occurredAt must preserve its RFC3339 timestamp and offset")

		require.NoError(t, completeJob(t, publicationJob.Key, nil))
		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
	})

	t.Run("Two instances keep input and correlation variables isolated", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, messageEndEventPayloadPath)
		firstBusinessKey := uniqueMessageEndEventBusinessKey("multi-first")
		secondBusinessKey := uniqueMessageEndEventBusinessKey("multi-second")
		firstMessageID := "773d4dc7-bcd6-4426-aa75-a4999a9ff982"
		secondMessageID := "b0b7fc9d-e40a-4822-b3ae-94f3ff925e70"

		first := createMessageEndEventProcessInstance(t, definitionKey, firstBusinessKey, messageEndEventPayloadVariables(
			firstBusinessKey,
			firstMessageID,
			"order-first",
			"První zákazník",
			"2026-07-16T07:00:00Z",
		))
		second := createMessageEndEventProcessInstance(t, definitionKey, secondBusinessKey, messageEndEventPayloadVariables(
			secondBusinessKey,
			secondMessageID,
			"order-second",
			"Second Customer",
			"2026-07-16T08:00:00+01:00",
		))
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, first.Key)
			cleanupOwnedProcessInstance(t, second.Key)
		})

		completeJobForElementId(t, first.Key, "prepare_publication", nil)
		completeJobForElementId(t, second.Key, "prepare_publication", nil)
		firstJob := waitForProcessInstanceActiveJobByElementId(t, first.Key, messageEndEventElementID)
		secondJob := waitForProcessInstanceActiveJobByElementId(t, second.Key, messageEndEventElementID)

		require.NotEqual(t, firstJob.Key, secondJob.Key)
		require.Equal(t, "order-first", firstJob.InputVariables["orderId"])
		require.Equal(t, firstBusinessKey, firstJob.InputVariables["correlationId"])
		require.Equal(t, firstMessageID, firstJob.InputVariables["messageId"])
		require.Equal(t, "order-second", secondJob.InputVariables["orderId"])
		require.Equal(t, secondBusinessKey, secondJob.InputVariables["correlationId"])
		require.Equal(t, secondMessageID, secondJob.InputVariables["messageId"])
		require.NotEqual(t, firstJob.InputVariables["messageId"], secondJob.InputVariables["messageId"])

		firstInstance, err := getProcessInstance(t, first.Key)
		require.NoError(t, err)
		secondInstance, err := getProcessInstance(t, second.Key)
		require.NoError(t, err)
		require.Equal(t, firstBusinessKey, *firstInstance.BusinessKey)
		require.Equal(t, secondBusinessKey, *secondInstance.BusinessKey)

		require.NoError(t, completeJob(t, firstJob.Key, nil))
		require.NoError(t, completeJob(t, secondJob.Key, nil))
		waitForTwoProcessInstanceStates(t, first.Key, zenclient.ProcessInstanceStateCompleted, second.Key, zenclient.ProcessInstanceStateCompleted)
	})

	t.Run("Output mappings propagate the mapped worker result and nothing else", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, messageEndEventOutputPath)
		variables := map[string]any{
			"orderId":  "order-output-1",
			"customer": "Žluťoučký kůň",
		}
		instance := createProcessInstanceWithVariables(t, definitionKey, variables)
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		publicationJob := waitForProcessInstanceActiveJobByElementId(t, instance.Key, messageEndEventElementID)
		// The worker sees the process variables together with the input-mapped local variables.
		require.Equal(t, mergeMaps(variables, map[string]any{
			"publishedOrderId": "order-output-1",
			"localOnly":        "local-only",
		}), publicationJob.InputVariables)

		require.NoError(t, completeJob(t, publicationJob.Key, map[string]any{
			"receipt":  map[string]any{"id": "receipt-1"},
			"unmapped": "dropped",
		}))

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessInstanceTokenState(t, instance.Key, messageEndEventElementID, runtime.TokenStateCompleted)
		// confirmedOrderId is read from publishedOrderId, a variable local to the job's input mapping.
		assertProcessInstanceVariables(t, instance.Key, map[string]any{
			"orderId":          "order-output-1",
			"customer":         "Žluťoučký kůň",
			"receiptId":        "receipt-1",
			"confirmedOrderId": "order-output-1",
		})
		assertFlowElementOutputVariables(t, instance.Key, messageEndEventElementID, map[string]any{
			"receiptId":        "receipt-1",
			"confirmedOrderId": "order-output-1",
		})
	})

	t.Run("Without output mappings the worker result is not propagated", func(t *testing.T) {
		// A job type of its own, so that no gRPC worker of another test can complete the job first.
		businessKey := uniqueMessageEndEventBusinessKey("no-output")
		definition, err := deployTestDataDefinitionWithJobType(t, messageEndEventPayloadPath, businessKey, map[string]string{
			messageEndEventPublicationJob: businessKey,
		})
		require.NoError(t, err)
		definitionKey := definition.ProcessDefinitionKey
		variables := messageEndEventPayloadVariables(
			businessKey,
			"0e6b0e5f-62c1-4c3a-9a0a-8b8f3c0d9a11",
			"order-no-output",
			"No Output Customer",
			"2026-07-16T10:00:00Z",
		)
		instance := createMessageEndEventProcessInstance(t, definitionKey, businessKey, variables)
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		completeJobForElementId(t, instance.Key, "prepare_publication", nil)
		publicationJob := waitForProcessInstanceActiveJobByElementId(t, instance.Key, messageEndEventElementID)
		require.NoError(t, completeJob(t, publicationJob.Key, map[string]any{
			"workerResult": "dropped",
			"orderId":      "overwritten-by-worker",
		}))

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessInstanceVariables(t, instance.Key, variables)
		require.Empty(t, getFlowElementByElementId(t, instance.Key, messageEndEventElementID).OutputVariables)
	})
}
