package bpmn

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
)

// ProcessDefinitionArchivedError refuses a new instance of an archived process
// definition.
var ProcessDefinitionArchivedError = fmt.Errorf("ProcessDefinitionArchivedError")

// processDefinitionArchiveBatchSize is how many instances of an archived
// definition ArchiveProcessDefinition looks up at once.
const processDefinitionArchiveBatchSize = 100

// ArchiveProcessDefinition archives the process definition: no new instance
// starts from it any more, and the instances it runs are cancelled.
//
// It marks the definition archived (ProcessDefinition.ArchivedAt) at
// archivedAt, and retires its definition-level subscriptions with the mark, so
// that its start events and instantiating receive tasks start no instance. A
// request to start an instance of it by its key, or a call activity bound to
// its version, is refused with ProcessDefinitionArchivedError; an instance
// started by the process id, or by a call activity bound to the latest version,
// takes the newest version of the process which is not archived. Then it
// cancels the active and failed root instances of the definition, as a request
// to cancel each would, together with the instances they started. An instance
// of the definition which a call activity of another definition started is not
// cancelled: it is part of an instance of that definition.
//
// ownsSubscriptions is set on the partition which owns the definition-level
// subscriptions of the process. There an archived definition which was the
// latest version of its process hands them over to the version which is the
// latest now.
//
// The definition keeps its instances and their history, and can be deleted
// (DeleteProcessDefinition) once none is left. A deployment of its content
// while it is the latest version of its process restores it.
//
// The call is idempotent; repeated, it keeps the moment of the first archival
// and cancels what the call before did not. A key no definition has is
// reported with storage.ErrNotFound.
func (engine *Engine) ArchiveProcessDefinition(ctx context.Context, processDefinitionKey int64, archivedAt time.Time, ownsSubscriptions bool) error {
	if err := engine.markProcessDefinitionArchived(ctx, processDefinitionKey, archivedAt, ownsSubscriptions); err != nil {
		return err
	}
	return engine.cancelProcessDefinitionInstances(ctx, processDefinitionKey)
}

// markProcessDefinitionArchived writes the archival mark of the definition and
// retires its definition-level subscriptions, in one batch, unless the
// definition is archived already, and hands its subscriptions over to the
// latest version where it owns them.
//
// It holds definitionMu, which deployments hold, and instantiatingRearmMu, so
// that an instance which ends meanwhile does not arm an instantiating receive
// task of the definition again (queueInstantiatingReceiveTaskRearm).
func (engine *Engine) markProcessDefinitionArchived(ctx context.Context, processDefinitionKey int64, archivedAt time.Time, ownsSubscriptions bool) error {
	engine.definitionMu.Lock()
	defer engine.definitionMu.Unlock()
	definition, err := engine.persistence.FindProcessDefinitionByKey(ctx, processDefinitionKey)
	if err != nil {
		return fmt.Errorf("failed to find process definition %d to archive: %w", processDefinitionKey, err)
	}
	if definition.ArchivedAt == nil {
		if err := engine.writeProcessDefinitionArchival(ctx, processDefinitionKey, archivedAt); err != nil {
			return err
		}
	}
	if !ownsSubscriptions {
		return nil
	}
	if err := engine.handOverToLatestProcessDefinitionLocked(ctx, definition); err != nil {
		return fmt.Errorf("process definition %d is archived, but %w", processDefinitionKey, err)
	}
	return nil
}

func (engine *Engine) writeProcessDefinitionArchival(ctx context.Context, processDefinitionKey int64, archivedAt time.Time) error {
	engine.instantiatingRearmMu.Lock()
	defer engine.instantiatingRearmMu.Unlock()
	batch := engine.persistence.NewBatch()
	if err := queueProcessDefinitionSubscriptionsRetirement(ctx, batch, processDefinitionKey); err != nil {
		return err
	}
	if err := batch.UpdateProcessDefinitionArchivedAt(ctx, processDefinitionKey, &archivedAt); err != nil {
		return fmt.Errorf("failed to mark process definition %d archived: %w", processDefinitionKey, err)
	}
	if err := batch.Flush(ctx); err != nil {
		return fmt.Errorf("failed to archive process definition %d: %w", processDefinitionKey, err)
	}
	return nil
}

// cancelProcessDefinitionInstances cancels the active and failed root
// instances of the definition, skipping an instance which ends meanwhile.
func (engine *Engine) cancelProcessDefinitionInstances(ctx context.Context, processDefinitionKey int64) error {
	afterKey := int64(0)
	for {
		keys, err := engine.persistence.FindCancellableRootProcessInstanceKeys(ctx, processDefinitionKey, afterKey, processDefinitionArchiveBatchSize)
		if err != nil {
			return fmt.Errorf("failed to find instances of archived process definition %d to cancel: %w", processDefinitionKey, err)
		}
		if len(keys) == 0 {
			return nil
		}
		for _, key := range keys {
			if err := engine.CancelInstanceByKey(ctx, key); err != nil && !errors.Is(err, InvalidStateError) {
				return fmt.Errorf("failed to cancel instance %d of archived process definition %d: %w", key, processDefinitionKey, err)
			}
		}
		afterKey = keys[len(keys)-1]
	}
}

// cancelIfProcessDefinitionArchived cancels the root instance just started and
// run if its definition was archived meanwhile, after the instance passed the
// check of the archival. ArchiveProcessDefinition writes the mark before it
// looks for the instances to cancel, so an instance whose definition this
// finds not archived had been run when it looked, and it cancels the instance.
//
// The instance is reported with ProcessDefinitionArchivedError where it is
// cancelled here.
func (engine *Engine) cancelIfProcessDefinitionArchived(ctx context.Context, instance runtime.ProcessInstance) error {
	data := instance.ProcessInstance()
	definition, err := engine.persistence.FindProcessDefinitionByKey(ctx, data.Definition.Key)
	if err != nil {
		engine.logger.Warn("failed to check the archival of the process definition of a started instance", "processInstance", data.Key, "processDefinition", data.Definition.Key, "err", err)
		return nil
	}
	if definition.ArchivedAt == nil {
		return nil
	}
	if err := engine.CancelInstanceByKey(ctx, data.Key); err != nil {
		if errors.Is(err, InvalidStateError) {
			// the instance ended already
			return nil
		}
		return fmt.Errorf("failed to cancel instance %d of process definition %d, which was archived while the instance started: %w", data.Key, definition.Key, err)
	}
	return errors.Join(newEngineErrorf("process definition %d (%s) was archived while instance %d started: the instance is cancelled", definition.Key, definition.BpmnProcessId, data.Key), ProcessDefinitionArchivedError)
}

// restoreArchivedProcessDefinition takes the archival mark of the definition
// back. A deployment of the content of an archived definition, while it is
// still the latest version the cluster allocated for its process, deploys that
// very definition (see DeployProcessDefinition), which is restored under its
// key and version. The callers hold definitionMu and register the
// subscriptions of the definition as for any deployment.
func (engine *Engine) restoreArchivedProcessDefinition(ctx context.Context, definition *runtime.ProcessDefinition) error {
	batch := engine.persistence.NewBatch()
	if err := batch.UpdateProcessDefinitionArchivedAt(ctx, definition.Key, nil); err != nil {
		return fmt.Errorf("failed to restore archived process definition %d: %w", definition.Key, err)
	}
	if err := batch.Flush(ctx); err != nil {
		return fmt.Errorf("failed to restore archived process definition %d: %w", definition.Key, err)
	}
	definition.ArchivedAt = nil
	return nil
}

// archivedProcessDefinitionError refuses a new instance of an archived
// definition.
func archivedProcessDefinitionError(definition runtime.ProcessDefinition) error {
	return errors.Join(newEngineErrorf("process definition %d (%s, version %d) is archived: no new instance starts from it", definition.Key, definition.BpmnProcessId, definition.Version), ProcessDefinitionArchivedError)
}
