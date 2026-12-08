package e2e

import (
	"bytes"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A process which has a process instance is not deleted through the API.
// Archived through the key of any of its versions, every version of it
// cancels its running instance and starts no new one, and the content of an
// archived version is not deployed again, while changed content is deployed
// as a new version which starts instances. A process without instances is
// deleted with all its versions.
func TestRestApiArchiveAndDeleteProcessDefinition(t *testing.T) {
	processID := fmt.Sprintf("archived-process-%d", time.Now().UnixNano())
	firstKey := deployDefinitionFromBytesExpectingStatus(t, deletableProcessDefinition(processID, "version 1"), http.StatusCreated)
	secondKey := deployDefinitionFromBytesExpectingStatus(t, deletableProcessDefinition(processID, "version 2"), http.StatusCreated)
	runningFirst := createProcessInstanceWithVariables(t, firstKey, map[string]any{})

	refused, err := app.restClient.DeleteProcessDefinitionWithResponse(t.Context(), secondKey)
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, refused.StatusCode(), "the instance of another version keeps the process: %s", string(refused.Body))
	require.NotNil(t, refused.JSON409)
	assert.Equal(t, "CONFLICT", refused.JSON409.Code)
	assert.Len(t, getProcessDefinitionVersions(t, processID, false), 2, "no version of a process which has instances is deleted")
	runningSecond := createProcessInstanceWithVariables(t, secondKey, map[string]any{})

	archived, err := app.restClient.ArchiveProcessDefinitionWithResponse(t.Context(), firstKey)
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, archived.StatusCode(), string(archived.Body))

	for _, running := range []int64{runningFirst.Key, runningSecond.Key} {
		instance, err := app.restClient.GetProcessInstanceWithResponse(t.Context(), running)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, instance.StatusCode(), string(instance.Body))
		assert.Equal(t, zenclient.ProcessInstanceStateTerminated, instance.JSON200.State, "the running instance of every version is cancelled")
	}
	archivedAt := processDefinitionArchivedAt(t, secondKey)
	require.NotNil(t, archivedAt, "every version carries the moment it was archived")
	require.NotNil(t, processDefinitionArchivedAt(t, firstKey))
	versions := getProcessDefinitionVersions(t, processID, false)
	require.Len(t, versions, 2, "archived versions are still listed")
	assert.NotNil(t, versions[0].ArchivedAt)
	assert.NotNil(t, versions[1].ArchivedAt)

	for _, key := range []int64{firstKey, secondKey} {
		byKey, err := app.restClient.CreateProcessInstanceWithResponse(t.Context(), zenclient.CreateProcessInstanceJSONRequestBody{
			ProcessDefinitionKey: &key,
		})
		require.NoError(t, err)
		require.Equal(t, http.StatusConflict, byKey.StatusCode(), "no new instance starts from an archived version: %s", string(byKey.Body))
		require.NotNil(t, byKey.JSON409)
		assert.Equal(t, "CONFLICT", byKey.JSON409.Code)
	}
	byProcessID, err := app.restClient.CreateProcessInstanceWithResponse(t.Context(), zenclient.CreateProcessInstanceJSONRequestBody{
		BpmnProcessId: &processID,
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, byProcessID.StatusCode(), "no new instance starts from an archived process: %s", string(byProcessID.Body))

	again, err := app.restClient.ArchiveProcessDefinitionWithResponse(t.Context(), secondKey)
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, again.StatusCode(), string(again.Body))
	assert.True(t, archivedAt.Equal(*processDefinitionArchivedAt(t, secondKey)), "archiving again keeps the moment of the first archival")

	redeployed, err := app.restClient.CreateProcessDefinitionWithBodyWithResponse(t.Context(), "application/octet-stream", bytes.NewReader(deletableProcessDefinition(processID, "version 2")))
	require.NoError(t, err)
	require.Equal(t, http.StatusConflict, redeployed.StatusCode(), "the content of an archived version is not deployed again: %s", string(redeployed.Body))
	require.NotNil(t, redeployed.JSON409)
	assert.Equal(t, "CONFLICT", redeployed.JSON409.Code)
	assert.NotNil(t, processDefinitionArchivedAt(t, secondKey), "archiving cannot be undone")

	thirdKey := deployDefinitionFromBytesExpectingStatus(t, deletableProcessDefinition(processID, "version 3"), http.StatusCreated)
	assert.Nil(t, processDefinitionArchivedAt(t, thirdKey), "changed content is a new version, which is not archived")
	newVersion, err := app.restClient.CreateProcessInstanceWithResponse(t.Context(), zenclient.CreateProcessInstanceJSONRequestBody{
		BpmnProcessId: &processID,
	})
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, newVersion.StatusCode(), string(newVersion.Body))
	assert.Equal(t, thirdKey, newVersion.JSON201.ProcessDefinitionKey, "the new version starts instances")

	unusedProcessID := processID + "-unused"
	unusedKeys := []int64{
		deployDefinitionFromBytesExpectingStatus(t, deletableProcessDefinition(unusedProcessID, "version 1"), http.StatusCreated),
		deployDefinitionFromBytesExpectingStatus(t, deletableProcessDefinition(unusedProcessID, "version 2"), http.StatusCreated),
	}
	deleted, err := app.restClient.DeleteProcessDefinitionWithResponse(t.Context(), unusedKeys[1])
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, deleted.StatusCode(), string(deleted.Body))
	for _, key := range unusedKeys {
		detail, err := app.restClient.GetProcessDefinitionWithResponse(t.Context(), key)
		require.NoError(t, err)
		assert.Equal(t, http.StatusNotFound, detail.StatusCode(), "every version of a deleted process is deleted")
	}
	assert.Empty(t, getProcessDefinitionVersions(t, unusedProcessID, false))
	deletedAgain, err := app.restClient.DeleteProcessDefinitionWithResponse(t.Context(), unusedKeys[0])
	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, deletedAgain.StatusCode(), "a deleted process is not found any more")
	assert.Len(t, getProcessDefinitionVersions(t, processID, false), 3, "another process is kept")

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

// A deleted process deployed again gets new versions: its content is a new
// version under a new key, numbered after the deleted one, and its version tag
// takes other content.
func TestRestApiRedeployingADeletedProcessDeploysNewVersions(t *testing.T) {
	processID := fmt.Sprintf("redeployed-process-%d", time.Now().UnixNano())
	deletedKey := deployDefinitionFromBytesExpectingStatus(t, taggedDeletableProcessDefinition(processID, "version 1", "1.0"), http.StatusCreated)
	deleteProcessDefinitionExpectingNoContent(t, deletedKey)

	sameContentKey := deployDefinitionFromBytesExpectingStatus(t, taggedDeletableProcessDefinition(processID, "version 1", "1.0"), http.StatusCreated)
	assert.NotEqual(t, deletedKey, sameContentKey, "the content of the deleted version is a new version")
	detail, err := app.restClient.GetProcessDefinitionWithResponse(t.Context(), deletedKey)
	require.NoError(t, err)
	assert.Equal(t, http.StatusNotFound, detail.StatusCode(), "the deleted version does not come back")
	versions := getProcessDefinitionVersions(t, processID, false)
	require.Len(t, versions, 1)
	assert.Equal(t, 2, versions[0].Version, "the version numbers continue after the deleted one")

	deleteProcessDefinitionExpectingNoContent(t, sameContentKey)
	retaggedKey := deployDefinitionFromBytesExpectingStatus(t, taggedDeletableProcessDefinition(processID, "changed", "1.0"), http.StatusCreated)
	versions = getProcessDefinitionVersions(t, processID, false)
	require.Len(t, versions, 1)
	assert.Equal(t, retaggedKey, versions[0].Key, "the version tag of a deleted version takes other content")
	require.NotNil(t, versions[0].VersionTag)
	assert.Equal(t, "1.0", *versions[0].VersionTag)
}

func deleteProcessDefinitionExpectingNoContent(t *testing.T, key int64) {
	t.Helper()
	deleted, err := app.restClient.DeleteProcessDefinitionWithResponse(t.Context(), key)
	require.NoError(t, err)
	require.Equal(t, http.StatusNoContent, deleted.StatusCode(), string(deleted.Body))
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
	return taggedDeletableProcessDefinition(processID, label, "")
}

// taggedDeletableProcessDefinition is deletableProcessDefinition carrying the
// version tag, none where it is empty.
func taggedDeletableProcessDefinition(processID string, label string, versionTag string) []byte {
	extension := ""
	if versionTag != "" {
		extension = `<bpmn:extensionElements><zenbpm:versionTag value="` + versionTag + `" /></bpmn:extensionElements>`
	}
	return []byte(fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zenbpm="http://zenbpm.pbinitiative.org/1.0" id="defs-%[1]s">
  <bpmn:process id="%[1]s" name="%[2]s" isExecutable="true">%[3]s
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
</bpmn:definitions>`, processID, label, extension))
}
