package e2e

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
