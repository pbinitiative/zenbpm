package bpmn

import (
	"context"
	"fmt"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/bpmn20"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
)

// handleEventBasedGateway subscribes the token to the events of every branch
// of the gateway and leaves it waiting for the first of them.
//
// A timer branch whose timeCycle has no occurrence left creates no timer, and
// the gateway waits for its other events. Only when no branch is left to wait
// for is the token one which has nothing to go on by, as that of a catch event
// it arrived at is: a cycle an expression evaluated to is then an error, and
// so an incident to resolve (see createCycleTimer). The expression is not
// evaluated again for it.
func (engine *Engine) handleEventBasedGateway(ctx context.Context, batch *EngineBatch, instance runtime.ProcessInstance, element *bpmn20.TEventBasedGateway, currentToken runtime.ExecutionToken) ([]runtime.ExecutionToken, error) {
	outgoing := element.GetOutgoingAssociation()
	waitsForAnEvent := false
	// the error of the first branch whose cycle expression is over
	var cycleIsOver error
	for _, flow := range outgoing {
		switch targetElem := flow.GetTargetRef().(type) {
		case *bpmn20.TIntermediateCatchEvent:
			switch eventDefinition := targetElem.EventDefinition.(type) {
			case bpmn20.TMessageEventDefinition:
				token, err := engine.createMessageCatchEvent(ctx, batch, instance, eventDefinition, targetElem, currentToken)
				if err != nil {
					return []runtime.ExecutionToken{token}, fmt.Errorf("failed to handle IntermediateCatchEvent: %w", err)
				}
				currentToken = token
				waitsForAnEvent = true
			case bpmn20.TTimerEventDefinition:
				token, created, over, err := engine.createTimerOfCatchEvent(ctx, batch, instance, eventDefinition, targetElem, currentToken)
				if err != nil {
					return []runtime.ExecutionToken{token}, fmt.Errorf("failed to handle IntermediateCatchEvent: %w", err)
				}
				currentToken = token
				waitsForAnEvent = waitsForAnEvent || created
				if cycleIsOver == nil {
					cycleIsOver = over
				}
			default:
				return []runtime.ExecutionToken{currentToken}, fmt.Errorf("unsupported event definition after EventBasedGateway: id=%q, type=%T", targetElem.GetId(), targetElem.EventDefinition)
			}
		default:
			return []runtime.ExecutionToken{currentToken}, fmt.Errorf("unsupported element after EventBasedGateway: id=%q, type=%T", flow.GetTargetRef().GetId(), flow.GetTargetRef())
		}
	}
	if !waitsForAnEvent && cycleIsOver != nil {
		token, err := failedToCreateTimer(currentToken, cycleIsOver)
		return []runtime.ExecutionToken{token}, fmt.Errorf("failed to handle IntermediateCatchEvent: %w", err)
	}
	return []runtime.ExecutionToken{currentToken}, nil
}
