package e2e

import (
	"testing"

	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/require"
)

func TestTerminateEndEvent(t *testing.T) {
	// Both branches of the parallel gateway start in the same step: one reaches the terminate end event
	// at once, the other one goes to a service task. Whichever the engine processes first, the waiting
	// branch is cancelled and the instance completes; its service task never stays waiting for a worker.
	// TestTerminateEndEventFlow covers jobs which were already waiting when the terminate end event was reached.
	t.Run("A terminate end event reached in the same step as a parallel branch cancels that branch and completes the instance", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, terminateEndEventParallelPath)
		instance := createProcessInstanceWithVariables(t, definitionKey, map[string]any{})
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessTokensEventuallyExact(t, instance.Key, []processTokenExpectation{
			{elementID: "fork", state: runtime.TokenStateCompleted},
			{elementID: "waiting_task", state: runtime.TokenStateCanceled},
			{elementID: "terminate_end", state: runtime.TokenStateCompleted},
		})
		assertProcessInstanceHasNoActiveJobByElementId(t, instance.Key, "waiting_task")
		jobs, err := getProcessInstanceJobs(t, instance.Key)
		require.NoError(t, err)
		for _, job := range jobs {
			require.Equal(t, public.JobStateTerminated, job.State, "a job created for the cancelled branch must be terminated")
		}
		assertProcessActiveElementInstancesEventuallyExact(t, instance.Key, nil)
		assertProcessInstanceHistoryFullyCompleted(t, instance.Key)
	})
}
