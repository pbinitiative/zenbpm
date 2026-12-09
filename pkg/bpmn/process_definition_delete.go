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

// ErrProcessDefinitionDeleted refuses a deployment under the key of a deleted
// process definition (DeployProcessDefinition). It is the error the storage
// refuses to store a definition under such a key with.
var ErrProcessDefinitionDeleted = storage.ErrProcessDefinitionDeleted

// DeleteProcessDefinition deletes the process definition with its
// definition-level timers and message subscriptions. Only a definition none of
// whose instances, in whatever state, is left is deleted; otherwise nothing is
// and ErrProcessDefinitionInUse is reported. ArchiveProcessDefinition stops a
// definition which still has instances.
//
// The storage records that the key is deleted, so that a deployment which the
// cluster allocated before the deletion does not store the definition again
// (see DeployProcessDefinition).
//
// ownsSubscriptions is set on the partition which owns the definition-level
// subscriptions of the process. There a deleted definition which was the latest
// version of its process hands them over to the version which is the latest
// now (handOverToLatestProcessDefinitionLocked). Where the hand-over fails, the
// definition is stored again, with its subscriptions, so that the deletion can
// be sent again.
//
// The deletion holds archivalMu, which the starts of new instances hold from
// the check of their definition until their instance is saved
// (admitInstance), so that no instance is saved between its check for
// instances and its delete, whether or not the storage enforces foreign keys.
//
// A key no definition has is reported with storage.ErrNotFound.
func (engine *Engine) DeleteProcessDefinition(ctx context.Context, processDefinitionKey int64, ownsSubscriptions bool) error {
	engine.definitionMu.Lock()
	defer engine.definitionMu.Unlock()
	definition, err := engine.persistence.FindProcessDefinitionByKey(ctx, processDefinitionKey)
	if err != nil {
		return fmt.Errorf("failed to find process definition %d to delete: %w", processDefinitionKey, err)
	}
	deleted, err := engine.deleteProcessDefinitionAdmissionLocked(ctx, processDefinitionKey)
	if err != nil {
		return fmt.Errorf("failed to delete process definition %d: %w", processDefinitionKey, err)
	}
	if !deleted {
		return &engineErrorWithCause{
			err:   newEngineErrorf("process definition %d (%s) is not deleted: it has process instances", processDefinitionKey, definition.BpmnProcessId),
			cause: ErrProcessDefinitionInUse,
		}
	}
	if !ownsSubscriptions {
		return nil
	}
	if handOverErr := engine.handOverToLatestProcessDefinitionLocked(ctx, definition); handOverErr != nil {
		if putBackErr := engine.putBackDeletedProcessDefinitionLocked(ctx, definition); putBackErr != nil {
			return fmt.Errorf("process definition %d is deleted, but %w; putting it back failed: %w", processDefinitionKey, handOverErr, putBackErr)
		}
		return fmt.Errorf("process definition %d is not deleted: %w; delete it again", processDefinitionKey, handOverErr)
	}
	return nil
}

// deleteProcessDefinitionAdmissionLocked deletes the definition, unless it has
// an instance, while no new instance is admitted (archivalMu).
func (engine *Engine) deleteProcessDefinitionAdmissionLocked(ctx context.Context, processDefinitionKey int64) (bool, error) {
	engine.archivalMu.Lock()
	defer engine.archivalMu.Unlock()
	return engine.persistence.DeleteProcessDefinition(ctx, processDefinitionKey)
}

// putBackDeletedProcessDefinitionLocked stores the deleted definition again,
// under its key and version and with its archival, and registers its
// definition-level subscriptions where it is the latest version of its process
// again. The caller holds definitionMu.
func (engine *Engine) putBackDeletedProcessDefinitionLocked(ctx context.Context, definition runtime.ProcessDefinition) error {
	others, err := engine.persistence.FindProcessDefinitionsById(ctx, definition.BpmnProcessId)
	if err != nil {
		return fmt.Errorf("failed to load processes by id %s: %w", definition.BpmnProcessId, err)
	}
	// the registration below retires the subscriptions of the older versions
	if _, err := engine.storeProcessDefinitionVersion(ctx, definition, others, definitionWrite{restoresDeleted: true}); err != nil {
		return fmt.Errorf("failed to store it again: %w", err)
	}
	if err := engine.registerProcessDefinitionSubscriptionsLocked(ctx, definition.Key, nil); err != nil {
		return fmt.Errorf("it is stored again without its subscriptions, delete it again: %w", err)
	}
	return nil
}

// handOverToLatestProcessDefinitionLocked registers the definition-level
// subscriptions of the version which is the latest of the process of the
// definition now that the definition is deleted or archived, where the
// definition was the latest version, as a deployment registers those of the
// version it deploys (RegisterProcessDefinitionSubscriptions). A newer version
// keeps the subscriptions it holds, so nothing is registered then: a
// registration of that version which fails, for instance because its message
// name is taken, does not stop the deletion or archival of an older version.
// The caller holds definitionMu.
func (engine *Engine) handOverToLatestProcessDefinitionLocked(ctx context.Context, definition runtime.ProcessDefinition) error {
	latest, err := engine.persistence.FindLatestProcessDefinitionById(ctx, definition.BpmnProcessId)
	if errors.Is(err, storage.ErrNotFound) {
		// no version of the process which starts instances is left
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to find the latest version of process %s after definition %d: %w", definition.BpmnProcessId, definition.Key, err)
	}
	if latest.Version > definition.Version {
		// the definition was not the latest version of the process
		return nil
	}
	if err := engine.registerProcessDefinitionSubscriptionsLocked(ctx, latest.Key, nil); err != nil {
		return fmt.Errorf("the subscriptions of definition %d, which takes the place of definition %d as the latest version of process %s, are not registered: %w", latest.Key, definition.Key, definition.BpmnProcessId, err)
	}
	return nil
}
