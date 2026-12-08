package bpmn

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
)

// ErrProcessDefinitionArchived refuses a new instance of an archived process
// definition.
var ErrProcessDefinitionArchived = errors.New("process definition is archived")

// processDefinitionArchiveBatchSize is how many instances of an archived
// definition ArchiveProcessDefinition looks up at once.
const processDefinitionArchiveBatchSize = 100

// ArchiveProcessDefinition archives the process definition: no new instance
// starts from it any more, and the instances it runs are cancelled. The
// archival cannot be undone.
//
// It marks the definition archived (ProcessDefinition.ArchivedAt) at
// archivedAt, and retires its definition-level subscriptions with the mark, so
// that its start events and instantiating receive tasks start no instance. A
// request to start an instance of it by its key, or a call activity bound to
// its version, is refused with ErrProcessDefinitionArchived; an instance
// started by the process id, or by a call activity bound to the latest version,
// takes the newest version of the process which is not archived. Then it
// cancels the root instances of the definition which have not ended, as a
// request to cancel each would, together with the instances they started. An
// instance of the definition which a call activity of another definition
// started is not cancelled: it is part of an instance of that definition.
//
// ownsSubscriptions is set on the partition which owns the definition-level
// subscriptions of the process. There an archived definition which was the
// latest version of its process hands them over to the version which is the
// latest now. The instances are cancelled even where the hand-over fails.
//
// The definition keeps its instances and their history, and can be deleted
// (DeleteProcessDefinition) once none is left.
//
// The call is idempotent; repeated, it hands over and cancels what the call
// before did not. The definition keeps the earliest archivedAt it was sent, so
// that every partition ends with the same moment however the calls reach
// them. A key no definition has is reported with storage.ErrNotFound.
func (engine *Engine) ArchiveProcessDefinition(ctx context.Context, processDefinitionKey int64, archivedAt time.Time, ownsSubscriptions bool) error {
	definition, err := engine.markProcessDefinitionArchived(ctx, processDefinitionKey, archivedAt)
	if err != nil {
		return err
	}
	var handOverErr error
	if ownsSubscriptions {
		handOverErr = engine.handOverToLatestProcessDefinition(ctx, definition)
	}
	return errors.Join(handOverErr, engine.cancelProcessDefinitionInstances(ctx, processDefinitionKey))
}

// markProcessDefinitionArchived writes the archival mark of the definition and
// retires its definition-level subscriptions, in one batch, unless the
// definition is archived already; then it only moves the mark to an earlier
// archivedAt.
//
// It holds definitionMu, which deployments hold, and instantiatingRearmMu, so
// that an instance which ends meanwhile does not arm an instantiating receive
// task of the definition again (queueInstantiatingReceiveTaskRearm).
func (engine *Engine) markProcessDefinitionArchived(ctx context.Context, processDefinitionKey int64, archivedAt time.Time) (runtime.ProcessDefinition, error) {
	engine.definitionMu.Lock()
	defer engine.definitionMu.Unlock()
	definition, err := engine.persistence.FindProcessDefinitionByKey(ctx, processDefinitionKey)
	if err != nil {
		return runtime.ProcessDefinition{}, fmt.Errorf("failed to find process definition %d to archive: %w", processDefinitionKey, err)
	}
	if definition.ArchivedAt != nil && !archivedAt.Before(*definition.ArchivedAt) {
		return definition, nil
	}
	if err := engine.writeProcessDefinitionArchival(ctx, processDefinitionKey, archivedAt, definition.ArchivedAt == nil); err != nil {
		return runtime.ProcessDefinition{}, err
	}
	definition.ArchivedAt = &archivedAt
	return definition, nil
}

// writeProcessDefinitionArchival writes the archival mark, with the retirement
// of the definition-level subscriptions where retire is set.
func (engine *Engine) writeProcessDefinitionArchival(ctx context.Context, processDefinitionKey int64, archivedAt time.Time, retire bool) error {
	engine.instantiatingRearmMu.Lock()
	defer engine.instantiatingRearmMu.Unlock()
	batch := engine.persistence.NewBatch()
	if retire {
		if err := queueProcessDefinitionSubscriptionsRetirement(ctx, batch, processDefinitionKey); err != nil {
			return err
		}
	}
	if err := batch.UpdateProcessDefinitionArchivedAt(ctx, processDefinitionKey, &archivedAt); err != nil {
		return fmt.Errorf("failed to mark process definition %d archived: %w", processDefinitionKey, err)
	}
	if err := batch.Flush(ctx); err != nil {
		return fmt.Errorf("failed to archive process definition %d: %w", processDefinitionKey, err)
	}
	return nil
}

// handOverToLatestProcessDefinition hands the definition-level subscriptions of
// the archived definition over to the version which is the latest now.
func (engine *Engine) handOverToLatestProcessDefinition(ctx context.Context, archived runtime.ProcessDefinition) error {
	engine.definitionMu.Lock()
	defer engine.definitionMu.Unlock()
	if err := engine.handOverToLatestProcessDefinitionLocked(ctx, archived); err != nil {
		return fmt.Errorf("process definition %d is archived, but %w; archive it again to register them", archived.Key, err)
	}
	return nil
}

// cancelProcessDefinitionInstances cancels the root instances of the definition
// which have not ended, skipping an instance which ends meanwhile, or which the
// history TTL deletes after it ended.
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
			err := engine.CancelInstanceByKey(ctx, key)
			if err != nil && !instanceEnded(err) && !engine.instanceRemoved(ctx, key, err) {
				return fmt.Errorf("failed to cancel instance %d of archived process definition %d: %w", key, processDefinitionKey, err)
			}
		}
		afterKey = keys[len(keys)-1]
	}
}

// cancelReadyInstanceOfArchivedDefinitionLocked cancels a root instance which
// started, but has not run yet, where its definition is archived. The archival
// cancels such an instance it finds; this cancels one which was saved after
// the archival looked for the instances to cancel, and which its start did not
// run, as when the node stopped in between. The caller holds the lock of the
// instance.
func (engine *Engine) cancelReadyInstanceOfArchivedDefinitionLocked(ctx context.Context, instance runtime.ProcessInstance) (bool, error) {
	data := instance.ProcessInstance()
	if instance.Type() != runtime.ProcessTypeDefault {
		// part of an instance of another definition, see ArchiveProcessDefinition
		return false, nil
	}
	definition, err := engine.persistence.FindProcessDefinitionByKey(ctx, data.Definition.Key)
	if err != nil {
		return false, fmt.Errorf("failed to check the archival of process definition %d of instance %d: %w", data.Definition.Key, data.Key, err)
	}
	if definition.ArchivedAt == nil {
		return false, nil
	}
	batch, err := engine.NewEngineBatchClean()
	if err != nil {
		return false, err
	}
	if err := engine.cancelInstance(ctx, instance, &batch); err != nil {
		batch.Clear(ctx)
		return false, fmt.Errorf("failed to cancel instance %d of archived process definition %d: %w", data.Key, definition.Key, err)
	}
	if err := batch.Flush(ctx); err != nil {
		return false, fmt.Errorf("failed to cancel instance %d of archived process definition %d: %w", data.Key, definition.Key, err)
	}
	engine.logger.Info("cancelled an instance which had not run yet, as its process definition is archived", "processInstance", data.Key, "processDefinition", definition.Key)
	return true, nil
}

// instanceEnded tells whether a request to cancel an instance failed because
// the instance ended before.
func instanceEnded(cancelErr error) bool {
	return errors.Is(cancelErr, InvalidStateError) || errors.Is(cancelErr, ErrInstanceAlreadyTerminal)
}

// instanceRemoved tells whether a request to cancel the instance failed because
// the instance is not stored any more, as the history TTL deleted it after it
// ended. Another lookup which the cancellation did not find is no such case.
func (engine *Engine) instanceRemoved(ctx context.Context, instanceKey int64, cancelErr error) bool {
	if !errors.Is(cancelErr, storage.ErrNotFound) {
		return false
	}
	_, err := engine.persistence.FindProcessInstanceByKey(ctx, instanceKey)
	return errors.Is(err, storage.ErrNotFound)
}

// cancelIfProcessDefinitionArchived cancels the root instance just started and
// run if its definition was archived meanwhile, after the instance passed the
// check of the archival. ArchiveProcessDefinition writes the mark before it
// looks for the instances to cancel, so an instance whose definition this
// finds not archived had been run when it looked, and it cancels the instance.
//
// The instance is reported with ErrProcessDefinitionArchived where it is
// cancelled here.
func (engine *Engine) cancelIfProcessDefinitionArchived(ctx context.Context, instance runtime.ProcessInstance) error {
	data := instance.ProcessInstance()
	definition, err := engine.persistence.FindProcessDefinitionByKey(ctx, data.Definition.Key)
	if err != nil {
		// the instance started, and is reported so; an archival which missed it
		// cancels it when it is sent again
		engine.logger.Error("failed to check the archival of the process definition of a started instance; if the definition is archived, archive it again to cancel the instance", "processInstance", data.Key, "processDefinition", data.Definition.Key, "err", err)
		return nil
	}
	if definition.ArchivedAt == nil {
		return nil
	}
	if err := engine.CancelInstanceByKey(ctx, data.Key); err != nil {
		if instanceEnded(err) {
			// the instance ended already
			return nil
		}
		return fmt.Errorf("failed to cancel instance %d of process definition %d, which was archived while the instance started: %w", data.Key, definition.Key, err)
	}
	return errors.Join(newEngineErrorf("process definition %d (%s) was archived while instance %d started: the instance is cancelled", definition.Key, definition.BpmnProcessId, data.Key), ErrProcessDefinitionArchived)
}

// archivedProcessDefinitionError refuses a new instance of an archived
// definition.
func archivedProcessDefinitionError(definition runtime.ProcessDefinition) error {
	return errors.Join(newEngineErrorf("process definition %d (%s, version %d) is archived: no new instance starts from it", definition.Key, definition.BpmnProcessId, definition.Version), ErrProcessDefinitionArchived)
}

// findLatestProcessDefinitionToStart returns the newest version of the process
// which is not archived, as an instance started by the process id takes it.
// Where every version of the process is archived, the error wraps
// ErrProcessDefinitionArchived rather than storage.ErrNotFound, so that the
// caller learns why no instance starts.
func (engine *Engine) findLatestProcessDefinitionToStart(ctx context.Context, processID string) (runtime.ProcessDefinition, error) {
	latest, err := engine.persistence.FindLatestProcessDefinitionById(ctx, processID)
	if !errors.Is(err, storage.ErrNotFound) {
		return latest, err
	}
	versions, findErr := engine.persistence.FindProcessDefinitionsById(ctx, processID)
	if findErr != nil || len(versions) == 0 {
		return latest, err
	}
	return runtime.ProcessDefinition{}, errors.Join(newEngineErrorf("every version of process %s is archived: no new instance starts from it", processID), ErrProcessDefinitionArchived)
}

// archivedContentError refuses the deployment of the content of an archived
// definition, which deploys that very definition again: the archival cannot be
// undone.
func archivedContentError(definition runtime.ProcessDefinition) error {
	return errors.Join(newEngineErrorf("process definition %d (%s, version %d) of this content is archived: change the content or the version tag to deploy it as a new version", definition.Key, definition.BpmnProcessId, definition.Version), ErrProcessDefinitionArchived)
}
