package e2e

import (
	"testing"

	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/zenclient"
)

func TestTerminateEndEvent(t *testing.T) {
	// One branch of the parallel gateway reaches the terminate end event at once, while the other one
	// waits on a service task. The terminate end event cancels the waiting branch and completes the instance.
	t.Run("A terminate end event on one parallel branch cancels the other branch and completes the instance", func(t *testing.T) {
		definitionKey := deployTestDataProcessDefinitionKey(t, terminateEndEventParallelPath)
		instance := createProcessInstanceWithVariables(t, definitionKey, map[string]any{})
		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, instance.Key)
		})

		waitForProcessInstanceState(t, instance.Key, zenclient.ProcessInstanceStateCompleted)
		assertProcessInstanceTokensExactly(t, instance.Key, map[string]runtime.TokenState{
			"fork":          runtime.TokenStateCompleted,
			"waiting_task":  runtime.TokenStateCanceled,
			"terminate_end": runtime.TokenStateCompleted,
		})
		waitForProcessInstanceJobByElementId(t, instance.Key, "waiting_task", public.JobStateTerminated)
		assertProcessInstanceHasNoActiveJobs(t, instance.Key)
		assertProcessInstanceHasNoActiveElementInstances(t, instance.Key)
		assertProcessInstanceHistoryFullyCompleted(t, instance.Key)
	})
}
