package e2e

import (
	"net/http"
	"strings"
	"testing"

	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/pbinitiative/zenbpm/pkg/ptr"
	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/require"
)

func TestUserTaskAssignment(t *testing.T) {

	t.Run("The user task assignee is mapped from the configured static value.", func(t *testing.T) {

		processInstance := deployAndCreateUniqueProcessDefinition(t, "testdata/user_task/user_tasks_with_static_assignment.bpmn", nil)

		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, processInstance.Key)
		})

		job := waitForProcessInstanceJobByElementId(t, processInstance.Key, "user_task_static", public.JobStateActive)
		require.Equal(t, "approval", job.Type)
		require.Equal(t, "john.doe", ptr.Deref(job.Assignee, ""))
	})

	t.Run("The user task assignee is mapped from a process instance variable value.", func(t *testing.T) {

		assignee := "mario"

		processInstance := deployAndCreateUniqueProcessDefinition(t, "testdata/user_task/user_tasks_with_dynamic_assignment.bpmn", map[string]any{
			"dynamic_assignee": assignee,
		})

		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, processInstance.Key)
		})

		job := waitForProcessInstanceJobByElementId(t, processInstance.Key, "user_task_dynamic", public.JobStateActive)
		require.Equal(t, assignee, ptr.Deref(job.Assignee, ""))
	})

	t.Run("A user task without assignment returns an empty assignee.", func(t *testing.T) {

		processInstance := deployAndCreateUniqueProcessDefinition(t, "testdata/user_task/user_task_minimal.bpmn", nil)

		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, processInstance.Key)
		})

		job := waitForProcessInstanceJobByElementId(t, processInstance.Key, "user_task", public.JobStateActive)
		require.NotNil(t, job.Assignee)
		require.Empty(t, *job.Assignee)
	})

	t.Run("A missing dynamic assignee is omitted from the jobs response.", func(t *testing.T) {

		processInstance := deployAndCreateUniqueProcessDefinition(t, "testdata/user_task/user_tasks_with_dynamic_assignment.bpmn", nil)

		t.Cleanup(func() {
			cleanupOwnedProcessInstance(t, processInstance.Key)
		})

		job := waitForProcessInstanceJobByElementId(t, processInstance.Key, "user_task_dynamic", public.JobStateActive)
		require.Nil(t, job.Assignee)

		state := zenclient.JobStateActive
		response, err := app.restClient.GetJobsWithResponse(t.Context(), &zenclient.GetJobsParams{
			ProcessInstanceKey: &processInstance.Key,
			State:              &state,
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode())
		require.NotContains(t, string(response.Body), `"assignee"`)
		require.NotContains(t, string(response.Body), "<nil>")
	})
}

// TestClearJobAssignee shows a user task is handed back by assigning its job to
// null or to an empty string, and can be taken again.
func TestClearJobAssignee(t *testing.T) {
	for name, clearAssignee := range map[string]func(jobKey int64) (*zenclient.AssignJobResponse, error){
		"null": func(jobKey int64) (*zenclient.AssignJobResponse, error) {
			return app.restClient.AssignJobWithBodyWithResponse(t.Context(), jobKey, "application/json", strings.NewReader(`{"assignee":null}`))
		},
		"empty string": func(jobKey int64) (*zenclient.AssignJobResponse, error) {
			return app.restClient.AssignJobWithResponse(t.Context(), jobKey, zenclient.AssignJobJSONRequestBody{Assignee: ""})
		},
	} {
		t.Run(name, func(t *testing.T) {
			processInstance := deployAndCreateUniqueProcessDefinition(t, "testdata/user_task/user_tasks_with_static_assignment.bpmn", nil)
			t.Cleanup(func() {
				cleanupOwnedProcessInstance(t, processInstance.Key)
			})
			job := waitForProcessInstanceJobByElementId(t, processInstance.Key, "user_task_static", public.JobStateActive)
			require.Equal(t, 1, countJobsAssignedTo(t, processInstance.Key, "john.doe"))

			response, err := clearAssignee(job.Key)
			require.NoError(t, err)
			require.Equal(t, http.StatusNoContent, response.StatusCode(), string(response.Body))

			cleared, err := app.restClient.GetJobWithResponse(t.Context(), job.Key)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, cleared.StatusCode())
			require.Nil(t, cleared.JSON200.Assignee)
			require.Equal(t, zenclient.JobStateActive, cleared.JSON200.State)
			require.Zero(t, countJobsAssignedTo(t, processInstance.Key, "john.doe"))

			response, err = app.restClient.AssignJobWithResponse(t.Context(), job.Key, zenclient.AssignJobJSONRequestBody{Assignee: "jane.doe"})
			require.NoError(t, err)
			require.Equal(t, http.StatusNoContent, response.StatusCode(), string(response.Body))
			require.Equal(t, 1, countJobsAssignedTo(t, processInstance.Key, "jane.doe"))
		})
	}
}

// TestAssignJobRequiresTheAssignee shows a request which leaves the assignee
// out does not clear it.
func TestAssignJobRequiresTheAssignee(t *testing.T) {
	processInstance := deployAndCreateUniqueProcessDefinition(t, "testdata/user_task/user_tasks_with_static_assignment.bpmn", nil)
	t.Cleanup(func() {
		cleanupOwnedProcessInstance(t, processInstance.Key)
	})
	job := waitForProcessInstanceJobByElementId(t, processInstance.Key, "user_task_static", public.JobStateActive)

	response, err := app.restClient.AssignJobWithBodyWithResponse(t.Context(), job.Key, "application/json", strings.NewReader(`{}`))
	require.NoError(t, err)

	require.Equal(t, http.StatusBadRequest, response.StatusCode(), string(response.Body))
	require.Equal(t, 1, countJobsAssignedTo(t, processInstance.Key, "john.doe"))
}

func countJobsAssignedTo(t *testing.T, processInstanceKey int64, assignee string) int {
	t.Helper()
	page, err := getJobs(t, zenclient.GetJobsParams{ProcessInstanceKey: &processInstanceKey, Assignee: &assignee})
	require.NoError(t, err)
	return page.TotalCount
}
