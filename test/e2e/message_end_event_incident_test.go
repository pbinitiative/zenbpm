package e2e

import (
	"testing"

	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/require"
)

func TestMessageEndEventIncident(t *testing.T) {
	t.Run("failing the message end event job creates an incident and keeps the token waiting", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, messageEndEventBasicPath)

		processInstance, err := createProcessInstance(t, &definitionKey, map[string]any{
			"instVar": "instVarValue",
		})
		require.NoError(t, err)
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, processInstance.Key)
		})

		waitForProcessInstanceActiveJobByElementId(t, processInstance.Key, "Event_11flm9z")
		waitForProcessInstanceState(t, processInstance.Key, zenclient.ProcessInstanceStateActive)
		assertProcessInstanceTokenState(t, processInstance.Key, "Event_11flm9z", runtime.TokenStateWaiting)
		assertProcessInstanceIncidentsLength(t, processInstance.Key, 0)

		failJobForElementId(t, processInstance.Key, "Event_11flm9z", nil, map[string]any{
			"sendError": "transport-unavailable",
		})

		waitForProcessInstanceJobByElementId(t, processInstance.Key, "Event_11flm9z", public.JobStateFailed)
		waitForProcessInstanceState(t, processInstance.Key, zenclient.ProcessInstanceStateActive)
		assertProcessInstanceTokenState(t, processInstance.Key, "Event_11flm9z", runtime.TokenStateWaiting)

		incidents, err := getProcessInstanceIncidents(t, processInstance.Key)
		require.NoError(t, err)
		require.Len(t, incidents, 1)
		require.Equal(t, "Event_11flm9z", incidents[0].ElementId)
		assertProcessInstanceVariables(t, processInstance.Key, map[string]any{
			"instVar": "instVarValue",
		})
	})
	t.Run("failing the message end event job with a caught error code leaves the sub process along the error boundary", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, messageEndEventErrorPath)
		processInstance := createProcessInstanceWithVariables(t, definitionKey, map[string]any{})
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, processInstance.Key)
		})

		child := waitForChildProcessInstance(t, processInstance.Key, 0)
		job := waitForProcessInstanceActiveJobByElementId(t, child.Key, messageEndEventElementID)
		assertProcessInstanceErrorSubscriptionCount(t, processInstance.Key, 1, 0)

		failJob(t, job.Key, new("SEND_FAILED"), nil)

		waitForProcessInstanceState(t, processInstance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessTokensEventuallyExact(t, processInstance.Key, []processTokenExpectation{
			{elementID: "send_failed_end", state: runtime.TokenStateCompleted},
		})
		waitForProcessInstanceState(t, child.Key, zenclient.ProcessInstanceStateTerminated)
		waitForProcessInstanceJobByElementId(t, child.Key, messageEndEventElementID, public.JobStateTerminated)
		assertJobCompletionRefused(t, job.Key, "already terminated")
		assertProcessInstanceErrorSubscriptionCount(t, processInstance.Key, 0, 1)
		assertProcessInstanceIncidentsLength(t, processInstance.Key, 0)
		assertProcessInstanceIncidentsLength(t, child.Key, 0)
		assertProcessInstanceHasNoActiveJobs(t, child.Key)
	})

	t.Run("failing the message end event job with an uncaught error code creates an incident and keeps the token waiting", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, messageEndEventErrorPath)
		processInstance := createProcessInstanceWithVariables(t, definitionKey, map[string]any{})
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, processInstance.Key)
		})

		child := waitForChildProcessInstance(t, processInstance.Key, 0)
		job := waitForProcessInstanceActiveJobByElementId(t, child.Key, messageEndEventElementID)

		// The job has retries left, so only the uncaught error code, not a spent attempt, raises the incident.
		failJob(t, job.Key, new("UNKNOWN_ERROR"), nil)

		waitForProcessInstanceJobByElementId(t, child.Key, messageEndEventElementID, public.JobStateFailed)
		assertProcessInstanceIncidentsLength(t, child.Key, 1)
		incidents, err := getProcessInstanceIncidents(t, child.Key)
		require.NoError(t, err)
		require.Len(t, incidents, 1)
		require.Equal(t, messageEndEventElementID, incidents[0].ElementId)
		require.NotNil(t, incidents[0].JobKey)
		require.Equal(t, job.Key, *incidents[0].JobKey)
		require.Contains(t, incidents[0].Message, "UNKNOWN_ERROR")
		waitForProcessInstanceState(t, processInstance.Key, zenclient.ProcessInstanceStateActive)
		assertProcessInstanceTokenState(t, child.Key, messageEndEventElementID, runtime.TokenStateWaiting)
		assertProcessInstanceErrorSubscriptionCount(t, processInstance.Key, 1, 0)
		assertProcessInstanceTokenState(t, processInstance.Key, "sending_sub_process", runtime.TokenStateWaiting)
	})
}
