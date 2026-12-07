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
		definitionKey := deployTestDataProcessDefinitionKey(t, endEventSinglePathPath)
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
		assertProcessInstanceTokensExactly(t, instance.Key, map[string]runtime.TokenState{
			"task": runtime.TokenStateWaiting,
		})

		require.NoError(t, completeJob(t, job.Key, nil))

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessInstanceTokensExactly(t, instance.Key, map[string]runtime.TokenState{
			"end_event": runtime.TokenStateCompleted,
		})
		assertProcessInstanceHasNoActiveElementInstances(t, instance.Key)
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
		assertProcessInstanceTokensExactly(t, instance.Key, map[string]runtime.TokenState{
			"fork":   runtime.TokenStateCompleted,
			"task_a": runtime.TokenStateWaiting,
			"task_b": runtime.TokenStateWaiting,
		})

		completeJobForElementId(t, instance.Key, "task_a", nil)

		assertProcessInstanceTokensExactly(t, instance.Key, map[string]runtime.TokenState{
			"fork":   runtime.TokenStateCompleted,
			"end_a":  runtime.TokenStateCompleted,
			"task_b": runtime.TokenStateWaiting,
		})
		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateActive)
		waitForProcessInstanceActiveJobByElementId(t, instance.Key, "task_b")

		completeJobForElementId(t, instance.Key, "task_b", nil)

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessInstanceTokensExactly(t, instance.Key, map[string]runtime.TokenState{
			"fork":  runtime.TokenStateCompleted,
			"end_a": runtime.TokenStateCompleted,
			"end_b": runtime.TokenStateCompleted,
		})
		assertProcessInstanceHasNoActiveElementInstances(t, instance.Key)
		assertProcessInstanceHistoryFullyCompleted(t, instance.Key)
		assertProcessInstanceHasNoActiveJobs(t, instance.Key)
	})

	t.Run("Completing the instance at a plain end event closes its event sub process subscriptions", func(t *testing.T) {
		correlationKey := uniqueEndEventCorrelationKey("plain-event-sub-process")
		definitionKey := deployTestDataProcessDefinitionKey(t, endEventWithEventSubProcesses)
		instance := createProcessInstanceWithVariables(t, definitionKey, map[string]any{
			"correlationKey": correlationKey,
		})
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		waitForProcessInstanceActiveJobByElementId(t, instance.Key, "task")
		assertMessageSubscriptionState(t, instance.Key, "message_event_sub_process_start", zenclient.EventSubscriptionStateActive)
		assertTimerSubscriptionState(t, instance.Key, "timer_event_sub_process_start", zenclient.EventSubscriptionStateActive)

		completeJobForElementId(t, instance.Key, "task", nil)

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessInstanceTokensExactly(t, instance.Key, map[string]runtime.TokenState{
			"end_event": runtime.TokenStateCompleted,
		})
		assertMessageSubscriptionState(t, instance.Key, "message_event_sub_process_start", zenclient.EventSubscriptionStateTerminated)
		assertTimerSubscriptionState(t, instance.Key, "timer_event_sub_process_start", zenclient.EventSubscriptionStateWithdrawn)
		assertMessageNotCorrelated(t, endEventSubProcessMessageName, correlationKey)
		assertProcessInstanceHasNoActiveElementInstances(t, instance.Key)
		assertProcessInstanceHasNoActiveJobs(t, instance.Key)
	})
}
