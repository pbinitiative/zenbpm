package e2e

import (
	"testing"

	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/require"
)

func TestEndEventFlow(t *testing.T) {
	t.Run("A plain end event completes the token and the process instance", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, endEventSingleFlowPath)
		variables := map[string]any{
			"orderId": "order-plain-end",
			"amount":  12.5,
		}
		instance := createProcessInstanceWithVariables(t, definitionKey, variables)
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		job := waitForProcessInstanceActiveJobByElementId(t, instance.Key, "task")
		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateActive)
		assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
			{elementID: "task", state: runtime.TokenStateWaiting},
		})

		require.NoError(t, completeJob(t, job.Key, nil))

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
			{elementID: "end_event", state: runtime.TokenStateCompleted},
		})
		assertProcessActiveElementInstancesEventuallyExact(t, instance.Key, nil)
		assertExactCompletedProcessInstanceHistory(t, instance.Key, []string{
			"start_event",
			"flow_to_task",
			"task",
			"flow_to_end",
			"end_event",
		})
		completedJob := waitForProcessInstanceJobByElementId(t, instance.Key, "task", public.JobStateCompleted)
		require.Equal(t, job.Key, completedJob.Key)
		assertProcessInstanceHasNoActiveJobs(t, instance.Key)
		assertProcessInstanceVariables(t, instance.Key, variables)
	})

	t.Run("A plain end event on one parallel branch leaves the instance active until the last branch ends", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, endEventParallelPath)
		instance := createProcessInstanceWithVariables(t, definitionKey, map[string]any{})
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		waitForProcessInstanceActiveJobByElementId(t, instance.Key, "task_a")
		waitForProcessInstanceActiveJobByElementId(t, instance.Key, "task_b")
		// The parallel gateway completes the incoming token and starts one token per outgoing flow.
		assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
			{elementID: "fork", state: runtime.TokenStateCompleted},
			{elementID: "task_a", state: runtime.TokenStateWaiting},
			{elementID: "task_b", state: runtime.TokenStateWaiting},
		})

		completeJobForElementId(t, instance.Key, "task_a", nil)

		assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
			{elementID: "fork", state: runtime.TokenStateCompleted},
			{elementID: "end_a", state: runtime.TokenStateCompleted},
			{elementID: "task_b", state: runtime.TokenStateWaiting},
		})
		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateActive)
		waitForProcessInstanceActiveJobByElementId(t, instance.Key, "task_b")

		completeJobForElementId(t, instance.Key, "task_b", nil)

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
			{elementID: "fork", state: runtime.TokenStateCompleted},
			{elementID: "end_a", state: runtime.TokenStateCompleted},
			{elementID: "end_b", state: runtime.TokenStateCompleted},
		})
		assertProcessActiveElementInstancesEventuallyExact(t, instance.Key, nil)
		assertProcessInstanceHistoryFullyCompleted(t, instance.Key)
		assertProcessInstanceHasNoActiveJobs(t, instance.Key)
	})

	// Whether a none end event completes the instance right away or a message end event completes it once its
	// job is completed, the armed event sub processes of the instance are closed with it.
	for _, test := range []struct {
		name           string
		definitionPath string
		jobElementID   string
		endEventID     string
	}{
		{
			name:           "Completing the instance at a plain end event closes its event sub process subscriptions",
			definitionPath: endEventWithEventSubProcessesPath,
			jobElementID:   "task",
			endEventID:     "end_event",
		},
		{
			name:           "Completing the instance at a message end event closes its event sub process subscriptions",
			definitionPath: messageEndEventWithEventSubProcessesPath,
			jobElementID:   "message_end_event",
			endEventID:     "message_end_event",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			correlationKey := uniqueEndEventCorrelationKey("event-sub-process")
			definitionKey := deployTestDataProcessDefinitionKey(t, test.definitionPath)
			instance := createProcessInstanceWithVariables(t, definitionKey, map[string]any{
				"correlationKey": correlationKey,
			})
			t.Cleanup(func() {
				cleanupOwnedProcessInstance(t, instance.Key)
			})

			waitForProcessInstanceActiveJobByElementId(t, instance.Key, test.jobElementID)
			assertMessageSubscriptionState(t, instance.Key, "message_event_sub_process_start", zenclient.EventSubscriptionStateActive)
			assertTimerSubscriptionState(t, instance.Key, "timer_event_sub_process_start", zenclient.EventSubscriptionStateActive)

			completeJobForElementId(t, instance.Key, test.jobElementID, nil)

			waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
			assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
				{elementID: test.endEventID, state: runtime.TokenStateCompleted},
			})
			assertMessageSubscriptionState(t, instance.Key, "message_event_sub_process_start", zenclient.EventSubscriptionStateTerminated)
			assertTimerSubscriptionState(t, instance.Key, "timer_event_sub_process_start", zenclient.EventSubscriptionStateWithdrawn)
			assertMessageNotCorrelated(t, endEventSubProcessMessageName, correlationKey)
			assertProcessActiveElementInstancesEventuallyExact(t, instance.Key, nil)
			assertProcessInstanceHasNoActiveJobs(t, instance.Key)
		})
	}

	t.Run("Variable mappings on none and terminate end events are ignored", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, endEventWithIgnoredMappingsPath)
		variables := map[string]any{"orderId": "order-ignored-mappings"}
		instance := createProcessInstanceWithVariables(t, definitionKey, variables)
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		// The none end event is reached at once; its mappings, broken expressions among them, do not apply.
		assertProcessInstanceTokenState(t, instance.Key, "none_end", runtime.TokenStateCompleted)
		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateActive)
		assertProcessInstanceIncidentsLength(t, instance.Key, 0)
		assertProcessInstanceVariables(t, instance.Key, variables)

		completeJobForElementId(t, instance.Key, "trigger_terminate", nil)

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessInstanceTokenState(t, instance.Key, "terminate_end", runtime.TokenStateCompleted)
		assertProcessInstanceIncidentsLength(t, instance.Key, 0)
		assertProcessInstanceVariables(t, instance.Key, variables)
		// End events record no input in their history. Applying the input mappings as activities do would record
		// the scope there, and the broken input expressions would raise an incident.
		for _, elementID := range []string{"none_end", "terminate_end"} {
			flowElement := getFlowElementByElementId(t, instance.Key, elementID)
			require.Emptyf(t, flowElement.InputVariables, "the input mappings of %s should be ignored", elementID)
			require.Emptyf(t, flowElement.OutputVariables, "the output mappings of %s should be ignored", elementID)
		}
	})
}
