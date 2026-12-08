package e2e

import (
	"fmt"
	"time"
)

const (
	endEventSingleFlowPath                   = "testdata/end_event/end_event_single_flow.bpmn"
	endEventParallelPath                     = "testdata/end_event/end_event_parallel.bpmn"
	endEventWithEventSubProcessesPath        = "testdata/end_event/end_event_with_event_sub_processes.bpmn"
	messageEndEventWithEventSubProcessesPath = "testdata/end_event/message_end_event_with_event_sub_processes.bpmn"
	endEventWithIgnoredMappingsPath          = "testdata/end_event/end_event_with_ignored_mappings.bpmn"

	// Each instance subscribes to this message with its own correlation key.
	endEventSubProcessMessageName = "end-event-e2e-event-sub-process"
)

func uniqueEndEventCorrelationKey(prefix string) string {
	return fmt.Sprintf("end-event-%s-%d", prefix, time.Now().UnixNano())
}
