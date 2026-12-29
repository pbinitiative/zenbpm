package bpmn

import (
	"context"
	"crypto/md5" // #nosec G501 -- MD5 is a content fingerprint for change detection, not a security primitive
	"encoding/xml"
	"errors"
	"fmt"
	"os"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/xmlutil"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/bpmn20"
)

// LoadFromFile loads a given BPMN file by filename into the engine
// and returns ProcessInfo details for the deployed workflow
func (engine *Engine) LoadFromFile(ctx context.Context, filename string) (*runtime.ProcessDefinition, error) {
	xmlData, err := os.ReadFile(filename)
	if err != nil {
		return nil, fmt.Errorf("failed to load from file: %w", err)
	}
	return engine.load(ctx, xmlData, engine.generateKey())
}

// LoadFromBytes loads a given BPMN file by xmlData byte array into the engine
// and returns ProcessInfo details for the deployed workflow.
//
// It stores the definition as the next version of its process and registers
// no definition-level subscriptions: those of the older versions are retired
// when the definition is stored, and the caller registers the new ones
// with RegisterProcessDefinitionSubscriptions. A registration which fails then
// leaves the process without start events until it is repeated, and it
// evaluates the expression of a timer start event again, after the check made
// here. A deployment whose key and version the cluster allocated has neither
// drawback: see DeployProcessDefinitionWithSubscriptions.
func (engine *Engine) LoadFromBytes(ctx context.Context, xmlData []byte, key int64) (*runtime.ProcessDefinition, error) {
	def, err := engine.load(ctx, xmlData, key)
	if err != nil {
		return nil, fmt.Errorf("failed to load from bytes: %w", err)
	}
	return def, nil
}

func (engine *Engine) load(ctx context.Context, xmlData []byte, key int64) (*runtime.ProcessDefinition, error) {
	processInfo, _, err := parseProcessDefinitionForDeployment(xmlData, key)
	if err != nil {
		return nil, err
	}
	stored, existing, err := engine.loadLocked(ctx, processInfo, xmlData)
	if err != nil {
		return nil, err
	}
	if !existing {
		engine.exportNewProcessEvent(*stored)
	}
	return stored, nil
}

// loadLocked stores the parsed definition as the next version of its process
// unless the latest version already has the same content, which is returned
// with existing=true; one which is archived is refused with
// ErrProcessDefinitionArchived. It holds definitionMu for the read-check-save.
func (engine *Engine) loadLocked(ctx context.Context, processInfo runtime.ProcessDefinition, xmlData []byte) (*runtime.ProcessDefinition, bool, error) {
	engine.definitionMu.Lock()
	defer engine.definitionMu.Unlock()
	processId := processInfo.Definitions.Process.Id
	processes, err := engine.persistence.FindProcessDefinitionsById(ctx, processId)
	if err != nil {
		return nil, false, fmt.Errorf("failed to load processes by id %s: %w", processId, err)
	}
	if latest := latestProcessDefinition(processes); latest != nil {
		sameContent, err := xmlutil.SameContent(
			latest.BpmnChecksum[:],
			processInfo.BpmnChecksum[:],
			[]byte(latest.BpmnData),
			xmlData,
		)
		if err != nil {
			return nil, false, fmt.Errorf("failed to compare BPMN content for process %s: %w", processId, err)
		}
		if sameContent {
			if latest.ArchivedAt != nil {
				return nil, false, archivedContentError(*latest)
			}
			return latest, true, nil
		}
		processInfo.Version = latest.Version + 1
	}
	stored, err := engine.storeProcessDefinitionVersion(ctx, processInfo, processes, definitionWrite{retirePrevious: true})
	if err != nil {
		return nil, false, err
	}
	return stored, false, nil
}

// DeployProcessDefinition stores xmlData under the key and version the
// cluster allocated for this deployment. Unlike LoadFromBytes the partition
// neither deduplicates content nor assigns a version: the cluster decided
// both once, so every partition ends up with the same (process id, version)
// → definition mapping regardless of the order deployments arrive in. The
// call is idempotent: a definition already stored under key is returned as is,
// which makes retries after partial failures and leader changes safe. One which
// was archived (ArchiveProcessDefinition) stays archived: the cluster refuses to
// deploy the content of an archived definition, and one archived since the
// cluster checked is archived after the deployment.
//
// A different definition of the same process that already holds the version
// (or the version tag) means the partition diverged from the cluster
// allocation; the deployment is refused with storage.ErrUniqueConstraint and
// nothing is written.
//
// When the deployed version becomes the newest one of its process, the
// definition-level subscriptions of the older versions are retired, as any
// deployment does. The subscriptions of the new version are not registered:
// only one partition owns them, which deploys with
// DeployProcessDefinitionWithSubscriptions instead.
//
// A key whose definition was deleted (DeleteProcessDefinition), and not put
// back or imported since, is refused with ErrProcessDefinitionDeleted and
// nothing is written: the cluster allocated the deployment before it deleted
// the process, and forgot the key since, so the deployment allocated again is
// a new version. The storage refuses the key in the write as well, so that a
// deletion on another node, which led the partition between the check of the
// key and the write, does not let the definition back.
//
// The timer expressions of the definition are not checked again: the cluster
// checked them before it allocated the key and version (see
// parseProcessDefinitionForAllocatedDeployment).
func (engine *Engine) DeployProcessDefinition(ctx context.Context, xmlData []byte, key int64, version int32) (*runtime.ProcessDefinition, error) {
	return engine.deployAllocated(ctx, xmlData, key, version, true)
}

// DeployProcessDefinitionWithSubscriptions is DeployProcessDefinition on the
// partition which owns the definition-level subscriptions of the process: it
// registers those of the deployed definition as well
// (RegisterProcessDefinitionSubscriptions).
//
// Here the subscriptions of the previously newest version are not retired when
// the definition is stored, but by the registration, in the batch which writes
// the new ones (handOverProcessDefinitionSubscriptions). A registration which
// fails, because a start event cannot be registered, as one whose timer value
// cannot be read, or because the storage refuses the write, therefore leaves
// the process the start events it had: its timers keep firing and its messages
// keep starting instances, of the previous version. The definition is stored
// all the same, as it is on every other partition, and the error says so. The
// call is idempotent; repeated, it completes the registration.
//
// startTimers is what the FEEL expressions of the timer start events of the
// process evaluated to when the deployment was checked
// (ProcessDefinitionIdentity.StartTimers). Their timers are created from it;
// an expression it does not cover is evaluated here.
func (engine *Engine) DeployProcessDefinitionWithSubscriptions(ctx context.Context, xmlData []byte, key int64, version int32, startTimers ...ResolvedStartTimer) (*runtime.ProcessDefinition, error) {
	stored, err := engine.deployAllocated(ctx, xmlData, key, version, false)
	if err != nil {
		return nil, err
	}
	if err := engine.registerProcessDefinitionSubscriptions(ctx, key, startTimers); err != nil {
		return nil, fmt.Errorf("process definition %d is stored, but its subscriptions are not registered: %w", key, err)
	}
	return stored, nil
}

// deployAllocated stores xmlData under the key and version the cluster
// allocated. retirePrevious tells whether the subscriptions of the previously
// newest version are retired with it, or left to the registration of the new
// ones (see DeployProcessDefinitionWithSubscriptions).
func (engine *Engine) deployAllocated(ctx context.Context, xmlData []byte, key int64, version int32, retirePrevious bool) (*runtime.ProcessDefinition, error) {
	if version < 1 {
		return nil, fmt.Errorf("failed to deploy process definition %d: version must be positive, got %d", key, version)
	}
	processInfo, err := parseProcessDefinitionForAllocatedDeployment(xmlData, key)
	if err != nil {
		return nil, fmt.Errorf("failed to deploy process definition %d: %w", key, err)
	}
	processInfo.Version = version
	stored, existing, err := engine.deployLocked(ctx, processInfo, retirePrevious)
	if err != nil {
		return nil, err
	}
	if !existing {
		engine.exportNewProcessEvent(*stored)
	}
	return stored, nil
}

// deployLocked stores the definition under the key and version it carries,
// or returns the definition already stored under its key with existing=true.
// A key whose definition was deleted is refused with
// ErrProcessDefinitionDeleted. It holds definitionMu for the read-check-save,
// which DeleteProcessDefinition holds as well. The mutex does not order it
// with a deletion on another node, which led the partition between the check
// and the save: the storage refuses the key in the save itself.
func (engine *Engine) deployLocked(ctx context.Context, processInfo runtime.ProcessDefinition, retirePrevious bool) (*runtime.ProcessDefinition, bool, error) {
	engine.definitionMu.Lock()
	defer engine.definitionMu.Unlock()
	processes, err := engine.persistence.FindProcessDefinitionsById(ctx, processInfo.BpmnProcessId)
	if err != nil {
		return nil, false, fmt.Errorf("failed to load processes by id %s: %w", processInfo.BpmnProcessId, err)
	}
	for i := range processes {
		if processes[i].Key == processInfo.Key {
			return &processes[i], true, nil
		}
	}
	// read after the definitions: a storage which no longer holds the key
	// deleted it in the transaction which recorded the deletion
	deleted, err := engine.persistence.IsProcessDefinitionDeleted(ctx, processInfo.Key)
	if err != nil {
		return nil, false, fmt.Errorf("failed to find the deletion of process definition %d: %w", processInfo.Key, err)
	}
	if deleted {
		return nil, false, errors.Join(newEngineErrorf("process definition %d (%s, version %d) is deleted: deploy the process again, which deploys it as a new version", processInfo.Key, processInfo.BpmnProcessId, processInfo.Version), ErrProcessDefinitionDeleted)
	}
	stored, err := engine.storeProcessDefinitionVersion(ctx, processInfo, processes, definitionWrite{retirePrevious: retirePrevious})
	if err != nil {
		return nil, false, err
	}
	return stored, false, nil
}

// definitionWrite says how storeProcessDefinitionVersion stores a definition.
type definitionWrite struct {
	// retirePrevious retires the definition-level subscriptions of the older
	// versions where the definition becomes the newest version of its process
	retirePrevious bool
	// restoresDeleted stores the definition under the key of a definition the
	// storage deleted as well, forgetting the deletion: a definition put back
	// after its deletion failed, or one a restore imports. Otherwise the
	// storage refuses such a key with ErrProcessDefinitionDeleted.
	restoresDeleted bool
}

// storeProcessDefinitionVersion saves definition under the key and version it
// carries, archived where it carries ArchivedAt, next to the existing
// definitions of the same process. Another
// definition holding the same version or version tag is refused with
// storage.ErrUniqueConstraint before anything is written. When the definition
// becomes the newest version of its process which is not archived, the
// definition-level subscriptions of every other one are retired with it, unless
// write.retirePrevious is false: the caller then registers the subscriptions
// of the new version, which retires them
// (handOverProcessDefinitionSubscriptions). A version before the previously
// newest one holds subscriptions when the registration of a version since
// failed. The key of a deleted definition is refused with
// ErrProcessDefinitionDeleted, unless write.restoresDeleted.
//
// The callers hold definitionMu. Reporting the deployment to the exporters is
// left to them, once the mutex is released: an exporter runs arbitrary code,
// which may call back into the engine (RegisterProcessDefinitionSubscriptions
// takes the same mutex).
func (engine *Engine) storeProcessDefinitionVersion(ctx context.Context, definition runtime.ProcessDefinition, existing []runtime.ProcessDefinition, write definitionWrite) (*runtime.ProcessDefinition, error) {
	for i := range existing {
		other := &existing[i]
		if other.Version == definition.Version {
			return nil, fmt.Errorf("process definition %d cannot be stored as version %d of %q: definition %d already holds that version: %w",
				definition.Key, definition.Version, definition.BpmnProcessId, other.Key, storage.ErrUniqueConstraint)
		}
		if definition.VersionTag != "" && other.VersionTag == definition.VersionTag {
			return nil, fmt.Errorf("process definition with id %q and version tag %q already exists: %w", definition.BpmnProcessId, definition.VersionTag, storage.ErrUniqueConstraint)
		}
	}
	// the retirement of the previous subscriptions and the save go in one
	// batch, so neither can land without the other
	batch := engine.persistence.NewBatch()
	// the subscriptions belong to the newest version which is not archived: a
	// newer version which is archived holds none
	newest := latestUnarchivedProcessDefinition(existing)
	if write.retirePrevious && len(existing) > 0 && (newest == nil || newest.Version < definition.Version) {
		// every stored version which is not archived is older than the new one
		olderKeys := make([]int64, 0, len(existing))
		for i := range existing {
			olderKeys = append(olderKeys, existing[i].Key)
		}
		if err := queueProcessDefinitionSubscriptionsRetirement(ctx, batch, olderKeys...); err != nil {
			return nil, err
		}
	}
	if write.restoresDeleted {
		if err := batch.ForgetProcessDefinitionDeletion(ctx, definition.Key); err != nil {
			return nil, fmt.Errorf("failed to save process definition: %w", err)
		}
	}
	if err := batch.SaveProcessDefinition(ctx, definition); err != nil {
		return nil, fmt.Errorf("failed to save process definition: %w", err)
	}
	if definition.ArchivedAt != nil {
		if err := batch.UpdateProcessDefinitionArchivedAt(ctx, definition.Key, definition.ArchivedAt); err != nil {
			return nil, fmt.Errorf("failed to save process definition: %w", err)
		}
	}
	if err := batch.Flush(ctx); err != nil {
		return nil, fmt.Errorf("failed to save process definition: %w", err)
	}
	return &definition, nil
}

// latestProcessDefinition returns the definition with the highest version,
// nil when there is none.
func latestProcessDefinition(definitions []runtime.ProcessDefinition) *runtime.ProcessDefinition {
	var latest *runtime.ProcessDefinition
	for i := range definitions {
		if latest == nil || latest.Version < definitions[i].Version {
			latest = &definitions[i]
		}
	}
	return latest
}

// ProcessDefinitionIdentity is what identifies a BPMN resource before it is
// deployed: the process id it declares, its version tag and the fingerprint
// of its raw bytes.
type ProcessDefinitionIdentity struct {
	ProcessId  string
	VersionTag string
	// Checksum is the MD5 of the raw BPMN bytes, the same fingerprint a
	// deployed definition stores.
	Checksum [16]byte
	// StartTimers is what the FEEL expressions of the timer start events of
	// the process evaluated to in this check; hand it to the partition which
	// registers the subscriptions (DeployProcessDefinitionWithSubscriptions).
	StartTimers []ResolvedStartTimer
}

// ParseProcessDefinitionIdentity reads the identity of a BPMN resource
// without touching storage. It is the first step of a deployment, so a
// resource a deployment must refuse is refused here already.
func ParseProcessDefinitionIdentity(xmlData []byte) (ProcessDefinitionIdentity, error) {
	definition, startTimers, err := parseProcessDefinitionForDeployment(xmlData, 0)
	if err != nil {
		return ProcessDefinitionIdentity{}, err
	}
	return ProcessDefinitionIdentity{
		ProcessId:   definition.BpmnProcessId,
		VersionTag:  definition.VersionTag,
		Checksum:    definition.BpmnChecksum,
		StartTimers: startTimers,
	}, nil
}

// parseProcessDefinitionForDeployment is parseProcessDefinition plus the checks
// only a new deployment has to pass. The import of a definition another engine
// stored (ImportProcessDefinition) parses without them: what is stored has to
// keep loading whatever a later engine would refuse. It also returns what the
// expressions of the timer start events of the process evaluated to.
func parseProcessDefinitionForDeployment(xmlData []byte, key int64) (runtime.ProcessDefinition, []ResolvedStartTimer, error) {
	definition, err := parseProcessDefinitionForAllocatedDeployment(xmlData, key)
	if err != nil {
		return runtime.ProcessDefinition{}, nil, err
	}
	startTimers, err := validateTimerExpressions(&definition.Definitions, standaloneFeel)
	if err != nil {
		return runtime.ProcessDefinition{}, nil, fmt.Errorf("failed to deploy process %s: %w", definition.BpmnProcessId, err)
	}
	return definition, startTimers, nil
}

// parseProcessDefinitionForAllocatedDeployment is parseProcessDefinitionForDeployment
// without the check of the timer expressions, for a deployment whose key and
// version the cluster allocated (DeployProcessDefinition). The cluster made
// that check where the deployment came in (ParseProcessDefinitionIdentity),
// before it allocated them. The check is held to a time limit, and it
// evaluates the expression of the start event of the process, which may read
// the clock: made again on a partition it may come out otherwise, after the
// version is taken, and fail the deployment with a technical error.
//
// What the expression of a timer start event evaluated to in that check
// travels with the deployment (ProcessDefinitionIdentity.StartTimers), and the
// partition which registers the start events creates the timer from it
// (DeployProcessDefinitionWithSubscriptions) rather than evaluate again. Only
// where nothing was handed on, as for a definition which is imported, or
// deployed by a node of an earlier version, does the partition evaluate the
// expression itself (createTimerStartEventTimers).
func parseProcessDefinitionForAllocatedDeployment(xmlData []byte, key int64) (runtime.ProcessDefinition, error) {
	definition, err := parseProcessDefinition(xmlData, key)
	if err != nil {
		return runtime.ProcessDefinition{}, err
	}
	if err := bpmn20.ValidateListenerPositions(xmlData); err != nil {
		return runtime.ProcessDefinition{}, fmt.Errorf("failed to deploy process %s: %w", definition.BpmnProcessId, err)
	}
	if err := definition.Definitions.ValidateForDeployment(); err != nil {
		return runtime.ProcessDefinition{}, fmt.Errorf("failed to deploy process %s: %w", definition.BpmnProcessId, err)
	}
	return definition, nil
}

// parseProcessDefinition builds the definition record for xmlData under the
// given key without touching storage. The version starts at 1; the caller
// decides whether to assign the next one (deployment) or keep a given one
// (import).
func parseProcessDefinition(xmlData []byte, key int64) (runtime.ProcessDefinition, error) {
	var definitions bpmn20.TDefinitions
	if err := xml.Unmarshal(xmlData, &definitions); err != nil {
		return runtime.ProcessDefinition{}, fmt.Errorf("failed to unmarshal xml data: %w", err)
	}
	versionTag, err := extractProcessVersionTag(xmlData)
	if err != nil {
		return runtime.ProcessDefinition{}, fmt.Errorf("failed to parse process version tag: %w", err)
	}
	return runtime.ProcessDefinition{
		Version:         1,
		BpmnProcessId:   definitions.Process.Id,
		BpmnProcessName: definitions.Process.Name,
		Key:             key,
		Definitions:     definitions,
		BpmnData:        string(xmlData),
		BpmnChecksum:    md5.Sum(xmlData), // #nosec G401 -- MD5 is a content fingerprint for change detection, not a security primitive
		VersionTag:      versionTag,
	}, nil
}

type processVersionTagDefinitions struct {
	Process processVersionTagProcess `xml:"process"`
}

type processVersionTagProcess struct {
	ExtensionElements processVersionTagExtensionElements `xml:"extensionElements"`
}

type processVersionTagExtensionElements struct {
	VersionTag processVersionTagElement `xml:"versionTag"`
}

type processVersionTagElement struct {
	Value string `xml:"value,attr"`
}

func extractProcessVersionTag(xmlData []byte) (string, error) {
	var definitions processVersionTagDefinitions
	if err := xml.Unmarshal(xmlData, &definitions); err != nil {
		return "", err
	}
	return definitions.Process.ExtensionElements.VersionTag.Value, nil
}

// queueProcessDefinitionSubscriptionsRetirement queues the removal of the
// definition-level subscriptions of the definitions on the batch.
func queueProcessDefinitionSubscriptionsRetirement(ctx context.Context, batch storage.Batch, definitionKeys ...int64) error {
	if len(definitionKeys) == 0 {
		return nil
	}
	if err := batch.DeleteProcessDefinitionsTimers(ctx, definitionKeys); err != nil {
		return fmt.Errorf("failed to delete process definitions timers: %w", err)
	}
	if err := batch.DeleteProcessDefinitionsMessageSubscriptions(ctx, definitionKeys); err != nil {
		return fmt.Errorf("failed to delete process definitions message subscriptions: %w", err)
	}
	return nil
}
