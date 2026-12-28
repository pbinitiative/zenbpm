package bpmn

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/bpmn20"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// PublishMessageOutcome tells what a published message did to the process instance its PublishMessageResult names.
type PublishMessageOutcome int

const (
	// PublishMessageOutcomeNone means that a message for an event sub process did not reach the instance: a
	// concurrent publication or the end of the instance took the subscription first, or the instance has no
	// active element left and starts no further event sub process.
	PublishMessageOutcomeNone PublishMessageOutcome = iota
	// PublishMessageOutcomeStarted means that the message started a new process instance.
	PublishMessageOutcomeStarted
	// PublishMessageOutcomeCorrelated means that the message consumed the subscription of a waiting process
	// instance. The instance may have raised an incident instead of going on.
	PublishMessageOutcomeCorrelated
)

// PublishMessageResult names the process instance a published message started or reached.
type PublishMessageResult struct {
	// ProcessInstanceKey is the key of the started instance, or of the instance which held the message
	// subscription. A sub process, an event sub process, a multi-instance body and a called process are
	// instances of their own, so that a message caught inside one names it and not its parent. Zero for
	// PublishMessageOutcomeNone.
	ProcessInstanceKey int64
	Outcome            PublishMessageOutcome
}

// PublishMessageByName publishes a message to the active subscription with the name and the correlation key.
func (engine *Engine) PublishMessageByName(ctx context.Context, name string, correlationKey *string, variables map[string]any) (PublishMessageResult, error) {
	message, err := engine.persistence.FindMessageSubscriptionByName(ctx, name, correlationKey, runtime.ActivityStateActive)
	if err != nil {
		engine.logger.Warn("failed to find active message subscription", "messageName", name, "err", err)
		engine.recordMessageCorrelationFailure(ctx, "unknown", "subscription_not_found")
		return PublishMessageResult{}, errors.Join(newEngineErrorf("failed to find active message subscription with name: %s", name), err)
	}
	return engine.PublishMessage(ctx, message, variables)
}

// PublishMessageByKey publishes a message to the active subscription with the key.
func (engine *Engine) PublishMessageByKey(ctx context.Context, subscriptionKey int64, variables map[string]any) (PublishMessageResult, error) {
	message, err := engine.persistence.FindMessageSubscriptionByKey(ctx, subscriptionKey, runtime.ActivityStateActive)
	if err != nil {
		engine.recordMessageCorrelationFailure(ctx, "unknown", "subscription_not_found")
		return PublishMessageResult{}, errors.Join(newEngineErrorf("failed to find active message subscription: %d", subscriptionKey), err)
	}
	return engine.PublishMessage(ctx, message, variables)
}

// recordMessageCorrelationFailure increments the failed message correlation
// counter. Only bounded values (names of deployed subscriptions or "unknown")
// may be passed as name to keep metric cardinality under control.
func (engine *Engine) recordMessageCorrelationFailure(ctx context.Context, name string, reason string) {
	if engine.metrics == nil || engine.metrics.MessageCorrelationFailed == nil {
		return
	}
	engine.metrics.MessageCorrelationFailed.Add(ctx, 1, metric.WithAttributes(
		attribute.String("message_name", name),
		attribute.String("reason", reason),
	))
}

// PublishMessage publishes a message to the subscription and adds the variables to the process instance which
// receives or starts with it. A subscription which is not active any more is an error, except for
// PublishMessageOutcomeNone where it starts an event sub process.
func (engine *Engine) PublishMessage(ctx context.Context, message runtime.MessageSubscription, variables map[string]interface{}) (result PublishMessageResult, retErr error) {
	defer func() {
		if engine.metrics == nil {
			return
		}
		// bounded cardinality: the name comes from a persisted subscription, i.e. from a deployed process definition
		name := message.MessageSubscription().Name
		if retErr != nil {
			engine.recordMessageCorrelationFailure(ctx, name, "publish_failed")
			return
		}
		if result.Outcome != PublishMessageOutcomeNone && engine.metrics.MessagesCorrelated != nil {
			engine.metrics.MessagesCorrelated.Add(ctx, 1, metric.WithAttributes(attribute.String("message_name", name)))
		}
	}()
	switch message := message.(type) {
	case *runtime.DefinitionMessageSubscription:
		instance, err := engine.publishMessageOnInstanceCreation(ctx, message, variables)
		if err != nil {
			return PublishMessageResult{}, fmt.Errorf("failed to process DefinitionMessageSubscription %+v: %w", message, err)
		}
		return PublishMessageResult{ProcessInstanceKey: instance.ProcessInstance().Key, Outcome: PublishMessageOutcomeStarted}, nil
	case *runtime.InstanceMessageSubscription:
		consumed, err := engine.publishMessageOnEventSubprocess(ctx, message, variables)
		if err != nil {
			return PublishMessageResult{}, fmt.Errorf("failed to process InstanceMessageSubscription %+v: %w", message, err)
		}
		if !consumed {
			return PublishMessageResult{}, nil
		}
		return PublishMessageResult{ProcessInstanceKey: message.ProcessInstanceKey, Outcome: PublishMessageOutcomeCorrelated}, nil
	case *runtime.TokenMessageSubscription:
		err := engine.PublishMessageOnToken(ctx, message, variables)
		if err != nil {
			return PublishMessageResult{}, fmt.Errorf("failed to process TokenMessageSubscription %+v: %w", message, err)
		}
		return PublishMessageResult{ProcessInstanceKey: message.ProcessInstanceKey, Outcome: PublishMessageOutcomeCorrelated}, nil
	default:
		return PublishMessageResult{}, fmt.Errorf("message type not supported")
	}
}

// receiveTaskOwnsSubscription reports whether the correlated subscription belongs to the receive task's own
// messageRef (as opposed to a message attached to one of its boundary message events). Boundary message
// subscriptions are registered against the receive task token, so the dispatcher must compare both message
// name and correlation key to route same-name messages correctly.
func (engine *Engine) receiveTaskOwnsSubscription(ctx context.Context, instance runtime.ProcessInstance, receiveTask *bpmn20.TReceiveTask, message *runtime.TokenMessageSubscription) (bool, error) {
	ownMessage, err := instance.ProcessInstance().Definition.Definitions.GetMessageByRef(receiveTask.MessageRef)
	if err != nil {
		return false, fmt.Errorf("failed to resolve message for receive task %s: %w", receiveTask.GetId(), err)
	}
	if ownMessage.Name != message.Name {
		return false, nil
	}

	flowElementInstance, err := engine.persistence.GetFlowElementInstanceByKey(ctx, message.Token.ElementInstanceKey)
	if err != nil {
		return false, fmt.Errorf("failed to load receive task flow element instance %d: %w", message.Token.ElementInstanceKey, err)
	}
	// Must stay non-nil: evaluateInputMappingsAgainstScope writes the mapped values back into it.
	localVars := make(map[string]interface{}, len(flowElementInstance.InputVariables))
	maps.Copy(localVars, flowElementInstance.InputVariables)
	if err := engine.evaluateInputMappingsAgainstScope(localVars, receiveTask.GetInputMapping()); err != nil {
		return false, fmt.Errorf("failed to evaluate input mappings for receive task %s: %w", receiveTask.GetId(), err)
	}

	correlationKey, err := engine.evaluateMessageCorrelationKey(*instance.ProcessInstance().Definition, localVars, bpmn20.TMessageEventDefinition{MessageRef: receiveTask.MessageRef})
	if err != nil {
		return false, fmt.Errorf("failed to evaluate correlation key for receive task %s: %w", receiveTask.GetId(), err)
	}
	return correlationKey == message.CorrelationKey, nil
}

func handleMessagePublicationError(ctx context.Context, batch *EngineBatch, message *runtime.TokenMessageSubscription, instance runtime.ProcessInstance, err error, fmtMsg string, args ...interface{}) error {
	message.State = runtime.ActivityStateFailed
	instance.ProcessInstance().State = runtime.ActivityStateFailed
	if incidentErr := batch.WriteMessageIncident(ctx, message, instance, err); incidentErr != nil {
		err = errors.Join(err, incidentErr)
	}
	flushErr := batch.Flush(ctx)
	if flushErr != nil {
		return errors.Join(newEngineErrorf("failed to flush and "+fmtMsg, args...), flushErr)
	}
	batch.engine.recordProcessInstanceEnd(ctx, instance)
	return errors.Join(newEngineErrorf(fmtMsg, args...), err)
}

func (engine *Engine) PublishMessageOnToken(ctx context.Context, message *runtime.TokenMessageSubscription, variables map[string]any) (retErr error) {
	instance, err := engine.persistence.FindProcessInstanceByKey(ctx, message.ProcessInstanceKey)
	if err != nil {
		return errors.Join(newEngineErrorf("no process instance with key: %d", message.ProcessInstanceKey), err)
	}

	batch, err := engine.NewEngineBatch(ctx, instance)
	if err != nil {
		return fmt.Errorf("failed to create engine batch: %w", err)
	}
	defer func() {
		if retErr != nil {
			batch.Clear(ctx)
		}
	}()
	if err := validateExternalTriggerInstanceState(instance, fmt.Sprintf("publish message %d", message.Key)); err != nil {
		return err
	}

	tokens, err := engine.applyMessageToTokenLocked(ctx, &batch, message, instance, variables)
	if err != nil {
		return err
	}
	return engine.RunProcessInstance(ctx, instance, tokens)
}

// applyMessageToTokenLocked applies a message to the token which waits for it, flushes the batch and returns
// the tokens the instance goes on with. The caller holds the lock of the instance, which the flush releases
// where the batch holds it.
func (engine *Engine) applyMessageToTokenLocked(ctx context.Context, batch *EngineBatch, message *runtime.TokenMessageSubscription, instance runtime.ProcessInstance, variables map[string]any) ([]runtime.ExecutionToken, error) {
	//refresh the subscription state inside the critical section
	messageSub, err := engine.persistence.FindMessageSubscriptionByKey(ctx, message.Key, runtime.ActivityStateActive)
	if err != nil {
		return nil, errors.Join(newEngineErrorf("failed to find active message subscription: %d", message.Key), err)
	}
	message, ok := messageSub.(*runtime.TokenMessageSubscription)
	if !ok {
		return nil, fmt.Errorf("message type after refresh not supported")
	}

	// Token points either to message listener or event based gateway.
	node := instance.ProcessInstance().Definition.Definitions.Process.GetFlowNodeById(message.Token.ElementId)
	switch nodeT := node.(type) {
	case *bpmn20.TEventBasedGateway:
		tokens, err := engine.publishEventOnEventGateway(ctx, batch, nodeT, message, instance, variables)
		if err != nil {
			return nil, fmt.Errorf("failed to publishEventOnEventGateway %+v: %w", message, err)
		}
		err = batch.saveTokensAndFlush(ctx, tokens)
		if err != nil {
			return nil, fmt.Errorf("failed to flush publish message b %+v: %w", message, err)
		}
		return tokens, nil
	case *bpmn20.TIntermediateCatchEvent:
		tokens, err := engine.publishMessageOnListener(ctx, batch, nodeT, message, instance, variables)
		if err != nil {
			return nil, handleMessagePublicationError(ctx, batch, message, instance, err,
				"failed to publish message %s to listener in instance %d. ", message.Name, message.ProcessInstanceKey)
		}
		err = batch.saveTokensAndFlush(ctx, tokens)
		if err != nil {
			return nil, fmt.Errorf("failed to flush publish message batch %+v: %w", message, err)
		}
		return tokens, nil
	case *bpmn20.TReceiveTask:
		ownMessage, err := engine.receiveTaskOwnsSubscription(ctx, instance, nodeT, message)
		if err != nil {
			return nil, handleMessagePublicationError(ctx, batch, message, instance, err,
				"failed to publish message %s to receive task in instance %d. ", message.Name, message.ProcessInstanceKey)
		}
		var tokens []runtime.ExecutionToken
		if ownMessage {
			tokens, err = engine.publishMessageOnReceiveTask(ctx, batch, nodeT, message, instance, variables)
		} else {
			tokens, err = engine.handleBoundaryMessage(ctx, batch, message, instance, variables)
		}
		if err != nil {
			return nil, handleMessagePublicationError(ctx, batch, message, instance, err,
				"failed to publish message %s to receive task in instance %d. ", message.Name, message.ProcessInstanceKey)
		}
		err = batch.saveTokensAndFlush(ctx, tokens)
		if err != nil {
			return nil, fmt.Errorf("failed to flush publish message batch %+v: %w", message, err)
		}
		return tokens, nil
	case *bpmn20.TServiceTask, *bpmn20.TSendTask, *bpmn20.TUserTask, *bpmn20.TBusinessRuleTask, *bpmn20.TCallActivity, *bpmn20.TSubProcess, *bpmn20.TManualTask:
		tokens, err := engine.handleBoundaryMessage(ctx, batch, message, instance, variables)
		if err != nil {
			return nil, handleMessagePublicationError(ctx, batch, message, instance, err,
				"failed to publish message %s to task %d. ", message.Name, message.ProcessInstanceKey)
		}
		err = batch.saveTokensAndFlush(ctx, tokens)
		if err != nil {
			return nil, fmt.Errorf("failed to flush publish message batch %+v: %w", message, err)
		}
		return tokens, nil
	default:
		msg := fmt.Sprintf("failed to publish message %s to instance %d. Unexpected node type %T", message.Name, message.ProcessInstanceKey, nodeT)
		engine.logger.Error(msg)
		return nil, &BpmnEngineError{Msg: msg}
	}
}
