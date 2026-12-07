package bpmn

import (
	"context"
	"errors"
	"fmt"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
)

// ErrProcessDefinitionInUse refuses the deletion of a process definition an
// instance of which is left.
var ErrProcessDefinitionInUse = errors.New("process definition has process instances")

// DeleteProcessDefinition deletes the process definition with its
// definition-level timers and message subscriptions. Only a definition none of
// whose instances, in whatever state, is left is deleted; otherwise nothing is
// and ErrProcessDefinitionInUse is reported. ArchiveProcessDefinition stops a
// definition which still has instances.
//
// ownsSubscriptions is set on the partition which owns the definition-level
// subscriptions of the process. There a deleted definition which was the latest
// version of its process hands them over to the version which is the latest
// now (handOverToLatestProcessDefinitionLocked).
//
// A key no definition has is reported with storage.ErrNotFound.
func (engine *Engine) DeleteProcessDefinition(ctx context.Context, processDefinitionKey int64, ownsSubscriptions bool) error {
	engine.definitionMu.Lock()
	defer engine.definitionMu.Unlock()
	definition, err := engine.persistence.FindProcessDefinitionByKey(ctx, processDefinitionKey)
	if err != nil {
		return fmt.Errorf("failed to find process definition %d to delete: %w", processDefinitionKey, err)
	}
	deleted, err := engine.persistence.DeleteProcessDefinition(ctx, processDefinitionKey)
	if err != nil {
		return fmt.Errorf("failed to delete process definition %d: %w", processDefinitionKey, err)
	}
	if !deleted {
		return errors.Join(newEngineErrorf("process definition %d (%s) is not deleted: it has process instances", processDefinitionKey, definition.BpmnProcessId), ErrProcessDefinitionInUse)
	}
	if !ownsSubscriptions {
		return nil
	}
	return engine.handOverToLatestProcessDefinitionLocked(ctx, definition)
}

// handOverToLatestProcessDefinitionLocked registers the definition-level
// subscriptions of the version which is the latest of the process of the
// definition now that the definition is deleted or archived. The latest version
// keeps the subscriptions it holds, so this registers something only where the
// definition was the latest version, as a deployment registers those of the
// version it deploys (RegisterProcessDefinitionSubscriptions). The caller holds
// definitionMu.
func (engine *Engine) handOverToLatestProcessDefinitionLocked(ctx context.Context, definition runtime.ProcessDefinition) error {
	latest, err := engine.persistence.FindLatestProcessDefinitionById(ctx, definition.BpmnProcessId)
	if errors.Is(err, storage.ErrNotFound) {
		// no version of the process which starts instances is left
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to find the latest version of process %s after definition %d: %w", definition.BpmnProcessId, definition.Key, err)
	}
	if err := engine.registerProcessDefinitionSubscriptionsLocked(ctx, latest.Key, nil); err != nil {
		// the definition is gone, so a repeated request does not get here: a
		// deployment of the content of the latest version registers them
		return fmt.Errorf("the subscriptions of definition %d, now the latest version of process %s, are not registered; deploy its content again to register them: %w", latest.Key, definition.BpmnProcessId, err)
	}
	return nil
}
