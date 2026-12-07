package e2e

import (
	"testing"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/zenclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	terminateEndEventParallelPath                  = "testdata/terminate_end_event/terminate_end_event_parallel.bpmn"
	terminateEndEventCleanupPath                   = "testdata/terminate_end_event/terminate_end_event_cleanup.bpmn"
	terminateEndEventChildInstancesPath            = "testdata/terminate_end_event/terminate_end_event_child_instances.bpmn"
	terminateEndEventInSubProcessPath              = "testdata/terminate_end_event/terminate_end_event_in_sub_process.bpmn"
	terminateEndEventInMultiInstanceSubProcessPath = "testdata/terminate_end_event/terminate_end_event_in_multi_instance_sub_process.bpmn"
	terminateEndEventCallActivityParentPath        = "testdata/terminate_end_event/terminate_end_event_call_activity_parent.bpmn"
	terminateEndEventCalledProcessPath             = "testdata/terminate_end_event/terminate_end_event_called_process.bpmn"

	// Process ids as written in the fixtures. Tests deploy them under a unique id each, and rewrite
	// the calledElement of the parent fixtures to the unique id of the called process.
	terminateCallActivityParentProcessID = "terminate_end_event_call_activity_parent"
	terminateChildInstancesProcessID     = "terminate_end_event_child_instances"
	terminateCalledProcessID             = "terminate_end_event_called_process"

	// Message names of the cleanup fixture; each instance subscribes with its own correlation key.
	terminateBoundaryMessageName        = "terminate-end-event-e2e-boundary"
	terminateCatchMessageName           = "terminate-end-event-e2e-catch"
	terminateReceiveMessageName         = "terminate-end-event-e2e-receive"
	terminateGatewayMessageName         = "terminate-end-event-e2e-gateway"
	terminateEventSubProcessMessageName = "terminate-end-event-e2e-event-sub-process"
)

// assertErrorSubscriptionState asserts the state the REST API reports for the error subscription of an element.
func assertErrorSubscriptionState(t testing.TB, processInstanceKey int64, elementID string, expectedState zenclient.EventSubscriptionState) {
	t.Helper()

	require.EventuallyWithT(t, func(collect *assert.CollectT) {
		response, err := app.restClient.GetProcessInstanceErrorSubscriptionsWithResponse(
			t.Context(),
			processInstanceKey,
			&zenclient.GetProcessInstanceErrorSubscriptionsParams{Size: new(int32(100))},
		)
		if !assert.NoError(collect, err) || !assert.NotNil(collect, response.JSON200) {
			return
		}
		found := false
		for _, subscription := range response.JSON200.Items {
			if subscription.ElementId == elementID {
				found = true
				assert.Equal(collect, expectedState, subscription.State)
			}
		}
		assert.Truef(collect, found, "error subscription %s should exist", elementID)
	}, 5*time.Second, 100*time.Millisecond, "error subscription %s should reach state %s", elementID, expectedState)
}
