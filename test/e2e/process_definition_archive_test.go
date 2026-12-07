package e2e

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A process definition which has a process instance is not deleted through
// the API. Archived, it cancels its running instance and starts no new one,
// while the version before becomes the latest version of the process; a
// process definition without instances is deleted.
func TestRestApiArchiveAndDeleteProcessDefinition(t *testing.T) {
	processID := fmt.Sprintf("archived-process-definition-%d", time.Now().UnixNano())
	firstKey := deployDefinitionFromBytesExpectingStatus(t, deletableProcessDefinition(processID, "version 1"), http.StatusCreated)
	secondKey := deployDefinitionFromBytesExpectingStatus(t, deletableProcessDefinition(processID, "version 2"), http.StatusCreated)
	running := createProcessInstanceWithVariables(t, secondKey, map[string]any{})

	refused, err := app.restClient.DeleteProcessDefinitionWithResponse(t.Context(), secondKey)
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, refused.StatusCode(), string(refused.Body))
	require.NotNil(t, refused.JSON409)
	assert.Equal(t, "CONFLICT", refused.JSON409.Code)

	archived, err := app.restClient.ArchiveProcessDefinitionWithResponse(t.Context(), secondKey)
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, archived.StatusCode(), string(archived.Body))

	instance, err := app.restClient.GetProcessInstanceWithResponse(t.Context(), running.Key)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, instance.StatusCode(), string(instance.Body))
	assert.Equal(t, zenclient.ProcessInstanceStateTerminated, instance.JSON200.State, "the running instance of an archived definition is cancelled")
	archivedAt := processDefinitionArchivedAt(t, secondKey)
	require.NotNil(t, archivedAt, "an archived definition carries the moment it was archived")
	assert.Nil(t, processDefinitionArchivedAt(t, firstKey))
	versions := getProcessDefinitionVersions(t, processID, false)
	require.Len(t, versions, 2, "an archived definition is still listed")
	assert.Nil(t, versions[0].ArchivedAt)
	assert.NotNil(t, versions[1].ArchivedAt)

	byKey, err := app.restClient.CreateProcessInstanceWithResponse(t.Context(), zenclient.CreateProcessInstanceJSONRequestBody{
		ProcessDefinitionKey: &secondKey,
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, byKey.StatusCode(), "no new instance starts from an archived definition: %s", string(byKey.Body))
	require.NotNil(t, byKey.JSON409)
	assert.Equal(t, "CONFLICT", byKey.JSON409.Code)
	byProcessID, err := app.restClient.CreateProcessInstanceWithResponse(t.Context(), zenclient.CreateProcessInstanceJSONRequestBody{
		BpmnProcessId: &processID,
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, byProcessID.StatusCode(), string(byProcessID.Body))
	require.NotNil(t, byProcessID.JSON201)
	assert.Equal(t, firstKey, byProcessID.JSON201.ProcessDefinitionKey, "the version before is the latest version")
	cancelled, err := app.restClient.CancelProcessInstanceWithResponse(t.Context(), byProcessID.JSON201.Key)
	require.NoError(t, err)
	assert.Equal(t, http.StatusNoContent, cancelled.StatusCode(), string(cancelled.Body))

	again, err := app.restClient.ArchiveProcessDefinitionWithResponse(t.Context(), secondKey)
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, again.StatusCode(), string(again.Body))
	assert.True(t, archivedAt.Equal(*processDefinitionArchivedAt(t, secondKey)), "archiving again keeps the moment of the first archival")

	unusedKey := deployDefinitionFromBytesExpectingStatus(t, deletableProcessDefinition(processID, "version 3"), http.StatusCreated)
	deleted, err := app.restClient.DeleteProcessDefinitionWithResponse(t.Context(), unusedKey)
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, deleted.StatusCode(), string(deleted.Body))
	detail, err := app.restClient.GetProcessDefinitionWithResponse(t.Context(), unusedKey)
	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, detail.StatusCode(), "a deleted definition is not found")
	deletedAgain, err := app.restClient.DeleteProcessDefinitionWithResponse(t.Context(), unusedKey)
	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, deletedAgain.StatusCode(), "a deleted definition is not found any more")
	assert.Len(t, getProcessDefinitionVersions(t, processID, false), 2)

	for _, key := range []int64{999999999, 0} {
		t.Run(fmt.Sprintf("unknown key %d", key), func(t *testing.T) {
			expected := http.StatusNotFound
			if key == 0 {
				expected = http.StatusBadRequest
			}
			archive, err := app.restClient.ArchiveProcessDefinitionWithResponse(t.Context(), key)
			require.NoError(t, err)
			assert.Equal(t, expected, archive.StatusCode(), string(archive.Body))
			deletion, err := app.restClient.DeleteProcessDefinitionWithResponse(t.Context(), key)
			require.NoError(t, err)
			assert.Equal(t, expected, deletion.StatusCode(), string(deletion.Body))
		})
	}
}

func processDefinitionArchivedAt(t *testing.T, key int64) *time.Time {
	t.Helper()
	detail, err := app.restClient.GetProcessDefinitionWithResponse(t.Context(), key)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, detail.StatusCode(), string(detail.Body))
	return detail.JSON200.ArchivedAt
}

// deletableProcessDefinition is a process whose instances wait for the job of
// a service task; label tells versions of the same process apart.
func deletableProcessDefinition(processID string, label string) []byte {
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zenbpm="http://zenbpm.pbinitiative.org/1.0" id="defs-%[1]s">
  <bpmn:process id="%[1]s" name="%[2]s" isExecutable="true">
    <bpmn:startEvent id="start"><bpmn:outgoing>to-work</bpmn:outgoing></bpmn:startEvent>
    <bpmn:serviceTask id="work">
      <bpmn:extensionElements><zenbpm:taskDefinition type="work-%[1]s" /></bpmn:extensionElements>
      <bpmn:incoming>to-work</bpmn:incoming>
      <bpmn:outgoing>to-end</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:endEvent id="end"><bpmn:incoming>to-end</bpmn:incoming></bpmn:endEvent>
    <bpmn:sequenceFlow id="to-work" sourceRef="start" targetRef="work" />
    <bpmn:sequenceFlow id="to-end" sourceRef="work" targetRef="end" />
  </bpmn:process>
</bpmn:definitions>`, processID, label))
}
