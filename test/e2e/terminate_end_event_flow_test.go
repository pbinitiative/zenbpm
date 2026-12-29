package e2e

import (
	"fmt"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTerminateEndEventFlow(t *testing.T) {
	t.Run("A terminate end event cleans up every job, subscription, timer, incident and child instance", func(t *testing.T) {
		given := startTerminateCleanupInstance(t)
		instance, child := given.instance, given.child

		completeJobForElementId(t, instance.Key, "trigger_terminate", nil)

		t.Run("the instance is completed and every other token is cancelled", func(t *testing.T) {
			waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
			assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
				{elementID: "fork", state: runtime.TokenStateCompleted},
				{elementID: "pending_service_task", state: runtime.TokenStateCanceled},
				{elementID: "pending_user_task", state: runtime.TokenStateCanceled},
				{elementID: "waiting_message_catch", state: runtime.TokenStateCanceled},
				{elementID: "waiting_timer_catch", state: runtime.TokenStateCanceled},
				{elementID: "failing_task", state: runtime.TokenStateCanceled},
				{elementID: "child_sub_process", state: runtime.TokenStateCanceled},
				{elementID: "waiting_receive_task", state: runtime.TokenStateCanceled},
				{elementID: "event_gateway", state: runtime.TokenStateCanceled},
				{elementID: "waiting_message_end", state: runtime.TokenStateCanceled},
				{elementID: "terminate_end", state: runtime.TokenStateCompleted},
			})
			assertProcessActiveElementInstancesEventuallyExact(t, instance.Key, nil)
			assertHistoryEntriesCompleted(t, instance.Key, given.interrupted)
			assertProcessInstanceHistoryFullyCompleted(t, instance.Key)
			assertProcessInstanceVariables(t, instance.Key, given.variables)
		})

		t.Run("pending and failed jobs are terminated and can no longer be completed", func(t *testing.T) {
			for _, elementID := range []string{"pending_service_task", "pending_user_task", "failing_task", "waiting_message_end"} {
				waitForProcessInstanceJobByElementId(t, instance.Key, elementID, public.JobStateTerminated)
			}
			waitForProcessInstanceJobByElementId(t, instance.Key, "trigger_terminate", public.JobStateCompleted)
			assertProcessInstanceHasNoActiveJobs(t, instance.Key)
			assertJobCompletionRefused(t, given.serviceJob.Key, "already terminated")
			assertJobCompletionRefused(t, given.userJob.Key, "already terminated")
			assertJobCompletionRefused(t, given.failingJob.Key, "already terminated")
			assertJobCompletionRefused(t, given.messageEndJob.Key, "already terminated")
		})

		t.Run("message subscriptions are terminated and no longer correlate", func(t *testing.T) {
			assertMessageSubscriptionState(t, instance.Key, "pending_service_task", zenclient.EventSubscriptionStateTerminated)
			assertMessageSubscriptionState(t, instance.Key, "waiting_message_catch", zenclient.EventSubscriptionStateTerminated)
			assertMessageNotCorrelated(t, terminateBoundaryMessageName, given.correlationKey)
			assertMessageNotCorrelated(t, terminateCatchMessageName, given.correlationKey)
			assertMessageSubscriptionState(t, instance.Key, "message_event_sub_process_start", zenclient.EventSubscriptionStateTerminated)
			assertMessageNotCorrelated(t, terminateEventSubProcessMessageName, given.correlationKey)
			assertMessageSubscriptionState(t, instance.Key, "waiting_receive_task", zenclient.EventSubscriptionStateTerminated)
			assertMessageNotCorrelated(t, terminateReceiveMessageName, given.correlationKey)
			assertMessageSubscriptionState(t, instance.Key, "gateway_message_catch", zenclient.EventSubscriptionStateTerminated)
			assertMessageNotCorrelated(t, terminateGatewayMessageName, given.correlationKey)
		})

		t.Run("timers and error subscriptions are cancelled", func(t *testing.T) {
			assertTimerSubscriptionState(t, instance.Key, "user_task_timer_boundary", zenclient.EventSubscriptionStateWithdrawn)
			assertTimerSubscriptionState(t, instance.Key, "waiting_timer_catch", zenclient.EventSubscriptionStateWithdrawn)
			assertTimerSubscriptionState(t, instance.Key, "timer_event_sub_process_start", zenclient.EventSubscriptionStateWithdrawn)
			assertTimerSubscriptionState(t, instance.Key, "gateway_timer_catch", zenclient.EventSubscriptionStateWithdrawn)
			assertProcessInstanceErrorSubscriptionCount(t, instance.Key, 0, 1)
			assertErrorSubscriptionState(t, instance.Key, "child_sub_process", zenclient.EventSubscriptionStateWithdrawn)
		})

		t.Run("the open incident is resolved", func(t *testing.T) {
			incidents, err := getProcessInstanceIncidents(t, instance.Key)
			require.NoError(t, err)
			require.Len(t, incidents, 1)
			require.Equal(t, "failing_task", incidents[0].ElementId)
			require.NotNil(t, incidents[0].JobKey)
			require.Equal(t, given.failingJob.Key, *incidents[0].JobKey)
			require.NotNil(t, incidents[0].ResolvedAt)
			unresolved, err := getProcessInstanceIncidentsByState(t, instance.Key, string(zenclient.GetIncidentsParamsStateUnresolved))
			require.NoError(t, err)
			require.Empty(t, unresolved)
		})

		t.Run("the embedded sub process instance is terminated together with its job", func(t *testing.T) {
			waitForProcessInstanceState(t, child.Key, zenclient.ProcessInstanceStateTerminated)
			waitForProcessInstanceJobByElementId(t, child.Key, "sub_process_pending_task", public.JobStateTerminated)
			assertProcessTokensEventuallyExact(t, child.Key, []processTokenExpectation{
				{elementID: "sub_process_pending_task", state: runtime.TokenStateCanceled},
			})
			assertProcessInstanceHasNoActiveJobs(t, child.Key)
			assertJobCompletionRefused(t, given.childJob.Key, "already terminated")
			assertHistoryEntriesCompleted(t, child.Key, given.childInterrupted)
		})
	})

	t.Run("A terminate end event terminates running call activity and multi-instance children", func(t *testing.T) {
		suffix := time.Now().UnixNano()
		calledProcessID := fmt.Sprintf("%s-%d", terminateCalledProcessID, suffix)
		_, err := deployTestDataDefinition(t, terminateEndEventCalledProcessPath, calledProcessID, nil, nil)
		require.NoError(t, err)
		parentDefinition, err := deployTestDataDefinition(
			t,
			terminateEndEventChildInstancesPath,
			fmt.Sprintf("%s-%d", terminateChildInstancesProcessID, suffix),
			nil,
			map[string]string{terminateCalledProcessID: calledProcessID},
		)
		require.NoError(t, err)
		instance := createProcessInstanceWithVariables(t, parentDefinition.ProcessDefinitionKey, map[string]any{
			"items": []string{"first", "second"},
		})
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		called := waitForChildProcessInstancesOfType(t, instance.Key, zenclient.ProcessInstanceProcessTypeCallActivity, 1)[0]
		multiInstance := waitForChildProcessInstancesOfType(t, instance.Key, zenclient.ProcessInstanceProcessTypeMultiInstance, 1)[0]
		iterations := waitForChildProcessInstancesOfType(t, multiInstance.Key, zenclient.ProcessInstanceProcessTypeSubprocess, 2)
		waitForProcessInstanceActiveJobByElementId(t, called.Key, "called_waiting_task")
		waitForProcessInstanceActiveJobByElementId(t, called.Key, "called_trigger_terminate")
		for _, iteration := range iterations {
			waitForProcessInstanceActiveJobByElementId(t, iteration.Key, "iteration_task")
		}

		completeJobForElementId(t, instance.Key, "trigger_terminate", nil)

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
			{elementID: "fork", state: runtime.TokenStateCompleted},
			{elementID: "call_activity", state: runtime.TokenStateCanceled},
			{elementID: "multi_instance_sub_process", state: runtime.TokenStateCanceled},
			{elementID: "terminate_end", state: runtime.TokenStateCompleted},
		})

		waitForProcessInstanceState(t, called.Key, zenclient.ProcessInstanceStateTerminated)
		waitForProcessInstanceJobByElementId(t, called.Key, "called_waiting_task", public.JobStateTerminated)
		waitForProcessInstanceJobByElementId(t, called.Key, "called_trigger_terminate", public.JobStateTerminated)
		assertProcessTokensEventuallyExact(t, called.Key, []processTokenExpectation{
			{elementID: "called_fork", state: runtime.TokenStateCompleted},
			{elementID: "called_waiting_task", state: runtime.TokenStateCanceled},
			{elementID: "called_trigger_terminate", state: runtime.TokenStateCanceled},
		})
		assertProcessInstanceHasNoActiveJobs(t, called.Key)

		waitForProcessInstanceState(t, multiInstance.Key, zenclient.ProcessInstanceStateTerminated)
		for _, iteration := range iterations {
			waitForProcessInstanceState(t, iteration.Key, zenclient.ProcessInstanceStateTerminated)
			waitForProcessInstanceJobByElementId(t, iteration.Key, "iteration_task", public.JobStateTerminated)
			assertProcessTokensEventuallyExact(t, iteration.Key, []processTokenExpectation{
				{elementID: "iteration_task", state: runtime.TokenStateCanceled},
			})
			assertProcessInstanceHasNoActiveJobs(t, iteration.Key)
		}
		assertProcessInstanceHasNoActiveJobs(t, instance.Key)
	})

	t.Run("A terminate end event inside an embedded sub process ends only the sub process", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, terminateEndEventInSubProcessPath)
		instance := createProcessInstanceWithVariables(t, definitionKey, map[string]any{})
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		child := waitForChildProcessInstance(t, instance.Key, 0)
		require.Equal(t, zenclient.ProcessInstanceProcessTypeSubprocess, child.ProcessType)
		waitForProcessInstanceActiveJobByElementId(t, child.Key, "inner_waiting_task")
		siblingJob := waitForProcessInstanceActiveJobByElementId(t, instance.Key, "parent_sibling_task")

		completeJobForElementId(t, child.Key, "inner_trigger_terminate", nil)

		waitForProcessInstanceState(t, child.Key, zenclient.ProcessInstanceStateCompleted)
		waitForProcessInstanceJobByElementId(t, child.Key, "inner_waiting_task", public.JobStateTerminated)
		assertProcessTokensEventuallyExact(t, child.Key, []processTokenExpectation{
			{elementID: "inner_fork", state: runtime.TokenStateCompleted},
			{elementID: "inner_waiting_task", state: runtime.TokenStateCanceled},
			{elementID: "inner_terminate_end", state: runtime.TokenStateCompleted},
		})

		// The parent leaves the sub process along its outgoing flow; its other branch is untouched.
		afterJob := waitForProcessInstanceActiveJobByElementId(t, instance.Key, "after_sub_process_task")
		assertProcessInstanceStaysActive(t, instance.Key)
		assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
			{elementID: "fork", state: runtime.TokenStateCompleted},
			{elementID: "after_sub_process_task", state: runtime.TokenStateWaiting},
			{elementID: "parent_sibling_task", state: runtime.TokenStateWaiting},
		})
		require.Equal(t, siblingJob.Key, waitForProcessInstanceActiveJobByElementId(t, instance.Key, "parent_sibling_task").Key)

		require.NoError(t, completeJob(t, siblingJob.Key, nil))
		require.NoError(t, completeJob(t, afterJob.Key, nil))

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
			{elementID: "fork", state: runtime.TokenStateCompleted},
			{elementID: "end_event", state: runtime.TokenStateCompleted},
			{elementID: "parent_sibling_end", state: runtime.TokenStateCompleted},
		})
		assertProcessInstanceHasNoActiveJobs(t, instance.Key)
	})

	t.Run("A terminate end event inside a called process ends only the called process", func(t *testing.T) {
		suffix := time.Now().UnixNano()
		calledProcessID := fmt.Sprintf("%s-%d", terminateCalledProcessID, suffix)
		_, err := deployTestDataDefinition(t, terminateEndEventCalledProcessPath, calledProcessID, nil, nil)
		require.NoError(t, err)
		parentDefinition, err := deployTestDataDefinition(
			t,
			terminateEndEventCallActivityParentPath,
			fmt.Sprintf("%s-%d", terminateCallActivityParentProcessID, suffix),
			nil,
			map[string]string{terminateCalledProcessID: calledProcessID},
		)
		require.NoError(t, err)
		instance := createProcessInstanceWithVariables(t, parentDefinition.ProcessDefinitionKey, map[string]any{})
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		called := waitForChildProcessInstance(t, instance.Key, 0)
		require.Equal(t, zenclient.ProcessInstanceProcessTypeCallActivity, called.ProcessType)
		waitForProcessInstanceActiveJobByElementId(t, called.Key, "called_waiting_task")
		siblingJob := waitForProcessInstanceActiveJobByElementId(t, instance.Key, "parent_sibling_task")

		completeJobForElementId(t, called.Key, "called_trigger_terminate", nil)

		waitForProcessInstanceState(t, called.Key, zenclient.ProcessInstanceStateCompleted)
		waitForProcessInstanceJobByElementId(t, called.Key, "called_waiting_task", public.JobStateTerminated)
		assertProcessTokensEventuallyExact(t, called.Key, []processTokenExpectation{
			{elementID: "called_fork", state: runtime.TokenStateCompleted},
			{elementID: "called_waiting_task", state: runtime.TokenStateCanceled},
			{elementID: "called_terminate_end", state: runtime.TokenStateCompleted},
		})

		afterJob := waitForProcessInstanceActiveJobByElementId(t, instance.Key, "after_call_activity_task")
		assertProcessInstanceStaysActive(t, instance.Key)
		assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
			{elementID: "fork", state: runtime.TokenStateCompleted},
			{elementID: "after_call_activity_task", state: runtime.TokenStateWaiting},
			{elementID: "parent_sibling_task", state: runtime.TokenStateWaiting},
		})

		require.NoError(t, completeJob(t, siblingJob.Key, nil))
		require.NoError(t, completeJob(t, afterJob.Key, nil))
		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessInstanceHasNoActiveJobs(t, instance.Key)
	})

	t.Run("A terminate end event inside a multi-instance sub process ends only its iteration", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, terminateEndEventInMultiInstanceSubProcessPath)
		instance := createProcessInstanceWithVariables(t, definitionKey, map[string]any{
			"items": []string{"first", "second"},
		})
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		multiInstance := waitForChildProcessInstance(t, instance.Key, 0)
		require.Equal(t, zenclient.ProcessInstanceProcessTypeMultiInstance, multiInstance.ProcessType)
		iterations := waitForChildProcessInstancesOfType(t, multiInstance.Key, zenclient.ProcessInstanceProcessTypeSubprocess, 2)
		first, second := iterations[0], iterations[1]
		for _, iteration := range iterations {
			waitForProcessInstanceActiveJobByElementId(t, iteration.Key, "iteration_waiting_task")
			waitForProcessInstanceActiveJobByElementId(t, iteration.Key, "iteration_trigger_terminate")
		}

		completeJobForElementId(t, first.Key, "iteration_trigger_terminate", nil)

		waitForProcessInstanceState(t, first.Key, zenclient.ProcessInstanceStateCompleted)
		waitForProcessInstanceJobByElementId(t, first.Key, "iteration_waiting_task", public.JobStateTerminated)
		assertProcessTokensEventuallyExact(t, first.Key, []processTokenExpectation{
			{elementID: "iteration_fork", state: runtime.TokenStateCompleted},
			{elementID: "iteration_waiting_task", state: runtime.TokenStateCanceled},
			{elementID: "iteration_terminate_end", state: runtime.TokenStateCompleted},
		})

		// The other iteration, the multi-instance body and the parent keep running.
		waitForProcessInstanceActiveJobByElementId(t, second.Key, "iteration_waiting_task")
		waitForProcessInstanceActiveJobByElementId(t, second.Key, "iteration_trigger_terminate")
		assertProcessInstanceStaysActive(t, second.Key)
		assertProcessInstanceStaysActive(t, multiInstance.Key)
		assertProcessInstanceStaysActive(t, instance.Key)
		assertProcessInstanceTokenState(t, instance.Key, "multi_instance_sub_process", runtime.TokenStateWaiting)
		assertProcessInstanceHasNoActiveJobByElementId(t, instance.Key, "after_multi_instance_task")

		// The last iteration ends at its terminate end event with no other token left in it.
		completeJobForElementId(t, second.Key, "iteration_waiting_task", nil)
		assertProcessInstanceTokenState(t, second.Key, "iteration_waiting_task_end", runtime.TokenStateCompleted)
		assertProcessInstanceStaysActive(t, second.Key)
		completeJobForElementId(t, second.Key, "iteration_trigger_terminate", nil)

		waitForProcessInstanceState(t, second.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessTokensEventuallyExact(t, second.Key, []processTokenExpectation{
			{elementID: "iteration_fork", state: runtime.TokenStateCompleted},
			{elementID: "iteration_waiting_task_end", state: runtime.TokenStateCompleted},
			{elementID: "iteration_terminate_end", state: runtime.TokenStateCompleted},
		})
		waitForProcessInstanceState(t, multiInstance.Key, zenclient.ProcessInstanceStateCompleted)
		completeJobForElementId(t, instance.Key, "after_multi_instance_task", nil)
		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessInstanceTokenState(t, instance.Key, "end_event", runtime.TokenStateCompleted)
		assertProcessInstanceHasNoActiveJobs(t, instance.Key)
	})
}

// terminateCleanupInstance is an instance of the cleanup fixture with every branch waiting, just before
// its terminate end event is reached.
type terminateCleanupInstance struct {
	instance       zenclient.ProcessInstance
	variables      map[string]any
	correlationKey string
	// child is the instance of the embedded sub process.
	child zenclient.ProcessInstancesSimple

	serviceJob    public.Job
	userJob       public.Job
	failingJob    public.Job
	messageEndJob public.Job
	childJob      public.Job

	// interrupted and childInterrupted are the active history entries the terminate end event interrupts,
	// as element ids by history entry key.
	interrupted      map[int64]string
	childInterrupted map[int64]string
}

// startTerminateCleanupInstance starts an instance of the cleanup fixture and waits until every kind of wait
// runs in its own branch: service, user and message end event jobs, a failed job with its incident, message
// and timer catch and boundary events, a receive task, an event-based gateway, armed event sub processes and
// an embedded sub process. The test then reaches the terminate end event by completing the trigger_terminate job.
func startTerminateCleanupInstance(t *testing.T) terminateCleanupInstance {
	t.Helper()

	correlationKey := uniqueEndEventCorrelationKey("terminate-cleanup")
	definitionKey := deployTestDataProcessDefinitionKey(t, terminateEndEventCleanupPath)
	variables := map[string]any{"correlationKey": correlationKey}
	instance := createProcessInstanceWithVariables(t, definitionKey, variables)
	t.Cleanup(func() {
		cleanupOwnedProcessInstance(t, instance.Key)
	})

	given := terminateCleanupInstance{
		instance:       instance,
		variables:      variables,
		correlationKey: correlationKey,
	}
	given.serviceJob = waitForProcessInstanceActiveJobByElementId(t, instance.Key, "pending_service_task")
	given.userJob = waitForProcessInstanceActiveJobByElementId(t, instance.Key, "pending_user_task")
	given.failingJob = waitForProcessInstanceActiveJobByElementId(t, instance.Key, "failing_task")
	given.messageEndJob = waitForProcessInstanceActiveJobByElementId(t, instance.Key, "waiting_message_end")
	given.child = waitForChildProcessInstance(t, instance.Key, 0)
	given.childJob = waitForProcessInstanceActiveJobByElementId(t, given.child.Key, "sub_process_pending_task")
	// A message boundary subscription is reported on the activity it is attached to.
	assertMessageSubscriptionState(t, instance.Key, "pending_service_task", zenclient.EventSubscriptionStateActive)
	assertMessageSubscriptionState(t, instance.Key, "waiting_message_catch", zenclient.EventSubscriptionStateActive)
	assertMessageSubscriptionState(t, instance.Key, "waiting_receive_task", zenclient.EventSubscriptionStateActive)
	assertMessageSubscriptionState(t, instance.Key, "gateway_message_catch", zenclient.EventSubscriptionStateActive)
	assertTimerSubscriptionState(t, instance.Key, "user_task_timer_boundary", zenclient.EventSubscriptionStateActive)
	assertTimerSubscriptionState(t, instance.Key, "waiting_timer_catch", zenclient.EventSubscriptionStateActive)
	assertTimerSubscriptionState(t, instance.Key, "gateway_timer_catch", zenclient.EventSubscriptionStateActive)
	assertProcessInstanceErrorSubscriptionCount(t, instance.Key, 1, 0)
	assertErrorSubscriptionState(t, instance.Key, "child_sub_process", zenclient.EventSubscriptionStateActive)
	// The event sub processes are armed, but not started.
	assertMessageSubscriptionState(t, instance.Key, "message_event_sub_process_start", zenclient.EventSubscriptionStateActive)
	assertTimerSubscriptionState(t, instance.Key, "timer_event_sub_process_start", zenclient.EventSubscriptionStateActive)

	// A job failed without retries left raises an incident and keeps its token waiting.
	failJob(t, given.failingJob.Key, nil, nil)
	waitForProcessInstanceJobByElementId(t, instance.Key, "failing_task", public.JobStateFailed)
	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		unresolved, err := getProcessInstanceIncidentsByState(t, instance.Key, string(zenclient.GetIncidentsParamsStateUnresolved))
		if assert.NoError(collect, err) {
			assert.Len(collect, unresolved, 1)
		}
	}, 5*time.Second, 100*time.Millisecond, "the failed job should raise one unresolved incident")
	waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateActive)

	given.interrupted = waitForActiveHistoryEntries(t, instance.Key,
		"pending_service_task",
		"pending_user_task",
		"waiting_message_catch",
		"waiting_timer_catch",
		"failing_task",
		"child_sub_process",
		"waiting_receive_task",
		"event_gateway",
		"waiting_message_end",
		"trigger_terminate",
	)
	given.childInterrupted = waitForActiveHistoryEntries(t, given.child.Key, "sub_process_pending_task")
	return given
}
