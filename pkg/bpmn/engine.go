package bpmn

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pbinitiative/zenbpm/internal/appcontext"
	"github.com/pbinitiative/zenbpm/pkg/script"
	"github.com/pbinitiative/zenbpm/pkg/script/feel"
	"github.com/pbinitiative/zenbpm/pkg/script/js"

	"github.com/pbinitiative/zenbpm/pkg/dmn"

	"github.com/hashicorp/go-hclog"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	otelPkg "github.com/pbinitiative/zenbpm/pkg/otel"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	"github.com/pbinitiative/zenbpm/pkg/bpmn/exporter"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/bpmn20"
)

// engineLifecycle owns the background managers started by an Engine. NewEngine
// returns Engine by value, so this state must be shared by every value copy.
type engineLifecycle struct {
	managerMu sync.Mutex

	timerManager atomic.Pointer[timerManager]

	reconciliationMu      sync.RWMutex
	reconciliationManager *reconciliationManager
}

// Engine holds the state of the bpmn engine.
// It interacts with the outside world using persistence storage interface and outside world interacts with it using public methods (message correlations, job updates, ...).
type Engine struct {
	context        context.Context
	contextCancel  context.CancelFunc
	taskhandlersMu *sync.RWMutex // we can probably remove this once we fix tests reuse same handler matchers
	taskHandlers   []*taskHandler
	exporters      []exporter.EventExporter
	persistence    storage.Storage
	logger         hclog.Logger
	tracer         trace.Tracer
	meter          metric.Meter
	metrics        *otelPkg.EngineMetrics
	lifecycle      *engineLifecycle
	dmnEngine      *dmn.ZenDmnEngine
	feelRuntime    script.FeelRuntime
	jsRuntime      script.JsRuntime

	// ownsFeelRuntime reports whether the engine created feelRuntime itself and is therefore responsible for stopping it.
	// Runtimes injected through EngineWithStorageAndFeel remain owned by the caller and are never stopped by the engine.
	ownsFeelRuntime bool

	// ownsJsRuntime reports whether the engine created jsRuntime itself and is therefore responsible for stopping it.
	// Runtimes injected through EngineWithJs remain owned by the caller and are never stopped by the engine.
	ownsJsRuntime bool

	// stopOnce guarantees that Stop releases engine-owned script pools (DMN engine, FEEL and JavaScript runtimes)
	// exactly once, even when Stop is called multiple times or from multiple goroutines. Background-manager shutdown
	// and context cancellation are intentionally NOT guarded by it (see Stop). It is a pointer because Engine values
	// are copied (NewEngine returns Engine by value).
	stopOnce *sync.Once

	// constructed is set once newEngine has finished applying options and creating default runtimes.
	// Runtime-injecting options consult it to reject being applied to an already constructed engine,
	// which would orphan an engine-owned runtime and swap the runtime under in-flight evaluations.
	constructed bool

	// pollTimerDelay is the interval between timer polling cycles.
	// Defaults to 10 seconds if not set via EngineWithPollTimerDelay.
	pollTimerDelay time.Duration

	// reconciliationInterval is the interval between bounded scans for
	// durable Running tokens whose foreground continuation was interrupted.
	reconciliationInterval time.Duration

	// reconciliationBatchSize limits how many Running tokens a single
	// recovery scan reads from persistence.
	reconciliationBatchSize int64

	// reconciliationGracePeriod reduces contention with foreground continuations
	// for recently active Running tokens. Correctness relies on reloading tokens
	// under the instance lock, including when the grace period has elapsed.
	reconciliationGracePeriod time.Duration
	// disablePeriodicReconciliation leaves startup recovery and explicit wakeups enabled.
	disablePeriodicReconciliation bool

	// maxProcessInstanceNestingDepth is the maximum allowed nesting depth of a process instance in the parent-child chain
	// (call activities, sub processes, multi-instance bodies). Creating a child instance deeper than this limit
	// stops execution and raises an incident, protecting the engine from infinite loops of recursively spawned
	// process instances. Values <= 0 disable the check. Defaults to DefaultMaxProcessInstanceNestingDepth.
	maxProcessInstanceNestingDepth int64

	// maxProcessInstanceFlowNodeCount is the maximum total number of flow node executions
	// allowed within one process instance (summed across all flow nodes). It guards against infinite
	// sequence-flow loops (e.g., an exclusive gateway looping back forever). Exceeding the limit fails
	// the token and raises an incident.
	// Values <= 0 disable the check. Defaults to DefaultMaxProcessInstanceFlowNodeCount.
	maxProcessInstanceFlowNodeCount int64

	// jobRetryLimits are the defaults and caps of the retries of jobs. Defaults to DefaultJobRetryLimits.
	jobRetryLimits JobRetryLimits

	// testMode allows the calls which exist for tests only, see EngineWithTestMode.
	testMode bool

	// cache that holds process instances being processed by the engine
	runningInstances *RunningInstancesCache

	// instantiatingRearmMu serializes the check-then-insert of process-definition-level message
	// subscriptions for instantiating receive tasks. It closes the TOCTOU window where two
	// concurrently-completing instances of the same definition would both observe "no active
	// definition subscription" and both insert one, leaving duplicate active subscriptions.
	instantiatingRearmMu *sync.Mutex
	// definitionMu serialises definition deployments and imports: the
	// read-check-save of a version must not interleave with another one, or
	// two identical deployments arriving together save the same key twice.
	definitionMu *sync.Mutex
	// archivalMu orders the admission of new process instances against the
	// archival of their definitions. A start holds it for reading from the
	// check of its stored definition until its instance is saved; an archival
	// holds it for writing while it writes the archival mark. The archival
	// therefore finds every instance admitted before the mark, and a start
	// after the mark finds the definition archived. Lock order: definitionMu,
	// archivalMu, instantiatingRearmMu.
	archivalMu *sync.RWMutex

	// recoverDefinitionSubscriptions reports whether this engine owns startup recovery of
	// process-definition-level subscriptions for the supplied definition. Standalone engines recover all
	// definitions; clustered partition engines use this to keep recovery on the deployment-selected owner
	// partition only.
	recoverDefinitionSubscriptions func(runtime.ProcessDefinition) bool
}

type EngineOption = func(*Engine)

type engineFactories struct {
	newFeelRuntime func() script.FeelRuntime
	newJsRuntime   func() script.JsRuntime
	newDmnEngine   func(storage.Storage, script.FeelRuntime) *dmn.ZenDmnEngine
}

// DefaultMaxProcessInstanceNestingDepth is the default maximum nesting depth of a process
// instance in the parent-child chain. It can be overridden via EngineWithMaxProcessInstanceNestingDepth.
const DefaultMaxProcessInstanceNestingDepth int64 = 100

// DefaultMaxProcessInstanceFlowNodeCount is the default maximum total number of flow element
// executions allowed within one process instance. It can be overridden via
// EngineWithMaxProcessInstanceFlowNodeCount.
// It is intentionally much larger than DefaultMaxProcessInstanceNestingDepth: legitimate loops may run
// thousands of iterations while legitimate nesting rarely exceeds double digits.
const DefaultMaxProcessInstanceFlowNodeCount int64 = 10000

const (
	defaultReconciliationInterval    = 60 * time.Second
	defaultReconciliationGracePeriod = 60 * time.Second
	defaultReconciliationBatchSize   = int64(256)
)

// NewEngine creates a new instance of the BPMN Engine;
func NewEngine(options ...EngineOption) Engine {
	return newEngine(engineFactories{
		newFeelRuntime: func() script.FeelRuntime {
			return feel.NewFeelinRuntime(1, 1)
		},
		newJsRuntime: func() script.JsRuntime {
			return js.NewJsRuntime(1, 1)
		},
		newDmnEngine: func(persistence storage.Storage, feelRuntime script.FeelRuntime) *dmn.ZenDmnEngine {
			return dmn.NewEngine(
				dmn.EngineWithStorage(persistence),
				dmn.EngineWithFeel(feelRuntime),
			)
		},
	}, options...)
}

func newEngine(factories engineFactories, options ...EngineOption) Engine {
	ctx, cancel := context.WithCancel(context.Background())
	logger := hclog.Default()
	meter := otel.GetMeterProvider().Meter("bpmn-engine")
	tracer := otel.GetTracerProvider().Tracer("bpmn-engine")
	metrics, err := otelPkg.NewMetrics(meter)
	if err != nil {
		logger.Error("Failed to initialize metrics for the engine", "err", err)
	}
	persistence := inmemory.NewStorage()

	engine := Engine{
		context:                         ctx,
		contextCancel:                   cancel,
		taskhandlersMu:                  &sync.RWMutex{},
		taskHandlers:                    []*taskHandler{},
		exporters:                       []exporter.EventExporter{},
		persistence:                     persistence,
		logger:                          logger,
		runningInstances:                newRunningInstanceCache(),
		instantiatingRearmMu:            &sync.Mutex{},
		definitionMu:                    &sync.Mutex{},
		archivalMu:                      &sync.RWMutex{},
		tracer:                          tracer,
		meter:                           meter,
		metrics:                         metrics,
		lifecycle:                       &engineLifecycle{},
		maxProcessInstanceNestingDepth:  DefaultMaxProcessInstanceNestingDepth,
		maxProcessInstanceFlowNodeCount: DefaultMaxProcessInstanceFlowNodeCount,
		jobRetryLimits:                  DefaultJobRetryLimits(),
		stopOnce:                        &sync.Once{},
	}

	for _, option := range options {
		option(&engine)
	}

	// Create default runtimes only when none were injected through options.
	// This avoids paying the pool startup cost (and leaving cleanup goroutines behind) for runtimes
	// that would immediately be replaced. Defaults created here are owned by the engine and stopped in Stop;
	// injected runtimes remain owned by their callers.
	if engine.feelRuntime == nil {
		engine.feelRuntime = factories.newFeelRuntime()
		engine.ownsFeelRuntime = true
	}
	if engine.jsRuntime == nil {
		engine.jsRuntime = factories.newJsRuntime()
		engine.ownsJsRuntime = true
	}
	// The DMN engine always reuses the BPMN engine's FEEL runtime and storage, so it never owns a FEEL pool of its own.
	engine.dmnEngine = factories.newDmnEngine(engine.persistence, engine.feelRuntime)
	engine.constructed = true

	return engine
}

func EngineWithExporter(exporter exporter.EventExporter) EngineOption {
	return func(engine *Engine) { engine.AddEventExporter(exporter) }
}

// EngineWithStorage sets the storage used by the BPMN engine and its embedded DMN engine.
// It is meant for construction time only (through NewEngine).
// The engine's FEEL runtime (default or injected) is reused for DMN evaluation, so no independent FEEL pool is created.
func EngineWithStorage(persistence storage.Storage) EngineOption {
	return func(engine *Engine) {
		engine.persistence = persistence
	}
}

// EngineWithStorageAndFeel sets the storage and the FEEL runtime used by the BPMN engine and its embedded DMN engine.
// The supplied runtime remains owned by the caller: the engine will never stop it.
// It must only be passed to NewEngine, where options are applied before any default runtime is created, so no
// engine-owned pool ever needs to be released here. Applying it to an already constructed engine panics: doing so
// would orphan the engine-owned runtime and replace the runtime underneath in-flight evaluations.
func EngineWithStorageAndFeel(persistence storage.Storage, feelRuntime script.FeelRuntime) EngineOption {
	return func(engine *Engine) {
		engine.mustBeUnderConstruction("EngineWithStorageAndFeel")
		engine.persistence = persistence
		engine.feelRuntime = feelRuntime
		engine.ownsFeelRuntime = false
	}
}

// EngineWithJs sets the JavaScript runtime used by the BPMN engine.
// The supplied runtime remains owned by the caller: the engine will never stop it.
// It must only be passed to NewEngine, where options are applied before any default runtime is created, so no
// engine-owned pool ever needs to be released here. Applying it to an already constructed engine panics: doing so
// would orphan the engine-owned runtime and replace the runtime underneath in-flight evaluations.
func EngineWithJs(jsRuntime script.JsRuntime) EngineOption {
	return func(engine *Engine) {
		engine.mustBeUnderConstruction("EngineWithJs")
		engine.jsRuntime = jsRuntime
		engine.ownsJsRuntime = false
	}
}

// mustBeUnderConstruction panics when a construction-only option is applied to an engine that newEngine has
// already finished building.
func (engine *Engine) mustBeUnderConstruction(option string) {
	if engine.constructed {
		panic(fmt.Sprintf("bpmn: %s must only be passed to NewEngine; applying it to a constructed engine is not supported", option))
	}
}

// stopOwnedFeelRuntime stops the FEEL runtime if the engine owns it and clears
// ownership so the runtime cannot be stopped a second time. It is only called from Stop.
func (engine *Engine) stopOwnedFeelRuntime() {
	if engine.ownsFeelRuntime && engine.feelRuntime != nil {
		engine.feelRuntime.Stop()
	}
	engine.ownsFeelRuntime = false
}

// stopOwnedJsRuntime stops the JavaScript runtime if the engine owns it and
// clears ownership so the runtime cannot be stopped a second time. It is only called from Stop.
func (engine *Engine) stopOwnedJsRuntime() {
	if engine.ownsJsRuntime && engine.jsRuntime != nil {
		engine.jsRuntime.Stop()
	}
	engine.ownsJsRuntime = false
}

func EngineWithLogger(logger hclog.Logger) EngineOption {
	return func(engine *Engine) {
		engine.logger = logger
	}
}

// EngineWithPollTimerDelay sets the interval between timer polling cycles.
// If not set, it defaults to 10 seconds. The value can also be overridden via the
// POLL_TIMER_DELAY_SECONDS environment variable.
func EngineWithPollTimerDelay(d time.Duration) EngineOption {
	return func(engine *Engine) {
		engine.pollTimerDelay = d
	}
}

// EngineWithReconciliation configures durable Running-token recovery. When scanEnabled
// is false, startup recovery and wakeups still run, but periodic scans do not.
func EngineWithReconciliation(interval, gracePeriod time.Duration, batchSize int64, scanEnabled bool) EngineOption {
	return func(engine *Engine) {
		engine.reconciliationInterval = interval
		engine.reconciliationGracePeriod = gracePeriod
		engine.reconciliationBatchSize = batchSize
		engine.disablePeriodicReconciliation = !scanEnabled
	}
}

func EngineWithDefinitionSubscriptionRecoveryFilter(filter func(runtime.ProcessDefinition) bool) EngineOption {
	return func(engine *Engine) {
		engine.recoverDefinitionSubscriptions = filter
	}
}

func EngineWithMaxProcessInstanceNestingDepth(maxNestingDepth int64) EngineOption {
	return func(engine *Engine) {
		engine.maxProcessInstanceNestingDepth = maxNestingDepth
	}
}

// EngineWithMaxProcessInstanceFlowNodeCount overrides the maximum total number of flow node executions
// allowed within one process instance. Values <= 0 disable the check.
func EngineWithMaxProcessInstanceFlowNodeCount(maxFlowNodeCount int64) EngineOption {
	return func(engine *Engine) {
		engine.maxProcessInstanceFlowNodeCount = maxFlowNodeCount
	}
}

func (engine *Engine) GetDmnEngine() *dmn.ZenDmnEngine {
	return engine.dmnEngine
}

func (engine *Engine) cancelInstance(ctx context.Context, instance runtime.ProcessInstance, batch *EngineBatch) error {
	if _, err := engine.handleProcessInstanceInnerCancel(ctx, instance, batch); err != nil {
		return fmt.Errorf("failed to cancel process instance %d: %w", instance.ProcessInstance().Key, err)
	}

	// Cancel process instance
	instance.ProcessInstance().State = runtime.ActivityStateTerminated
	err := batch.SaveProcessInstance(ctx, instance)
	if err != nil {
		return fmt.Errorf("failed to save changes to process instance %d: %w", instance.ProcessInstance().Key, err)
	}
	return nil
}

func (engine *Engine) handleProcessInstanceInnerCancel(ctx context.Context, instance runtime.ProcessInstance, batch *EngineBatch, omitTokenKeys ...int64,
) (terminatedTokens []runtime.ExecutionToken, err error) {
	// Cancel all message subscriptions
	if err := engine.terminateProcessInstanceMessageSubscriptions(ctx, batch, instance.ProcessInstance().GetInstanceKey()); err != nil {
		return nil, fmt.Errorf("failed to cancel message subscriptions for instance %d: %w", instance.ProcessInstance().Key, err)
	}

	// Cancel all error subscriptions
	errorSubscriptions, err := engine.persistence.FindProcessInstanceErrorSubscriptions(ctx, instance.ProcessInstance().Key, runtime.ErrorStateCreated)
	if err != nil {
		return nil, fmt.Errorf("failed to find error subscriptions for instance %d: %w", instance.ProcessInstance().Key, err)
	}
	for _, errorSubscription := range errorSubscriptions {
		errorSubscription.State = runtime.ErrorStateCancelled
		err = batch.SaveErrorSubscription(ctx, errorSubscription)
		if err != nil {
			return nil, fmt.Errorf("failed to save changes to error subscription %d: %w", errorSubscription.Key, err)
		}
	}

	// Cancel all timer subscriptions
	if err := engine.cancelProcessInstanceTimers(ctx, batch, instance.ProcessInstance().Key); err != nil {
		return nil, fmt.Errorf("failed to cancel timers for instance %d: %w", instance.ProcessInstance().Key, err)
	}

	// Cancel all jobs
	jobs, err := engine.persistence.FindPendingProcessInstanceJobs(ctx, instance.ProcessInstance().Key)
	if err != nil {
		return nil, fmt.Errorf("failed to find jobs for instance %d: %w", instance.ProcessInstance().Key, err)
	}

	for _, job := range jobs {
		job.State = runtime.ActivityStateTerminated
		err = batch.SaveJob(ctx, job)
		if err != nil {
			return nil, fmt.Errorf("failed to save changes to job %d: %w", job.Key, err)
		}
	}

	// Cancel all incidents

	incidents, err := engine.persistence.FindIncidentsByProcessInstanceKey(ctx, instance.ProcessInstance().Key)
	if err != nil {
		return nil, fmt.Errorf("failed to find incidents for instance %d: %w", instance.ProcessInstance().Key, err)
	}

	for _, incident := range incidents {
		incident.ResolvedAt = new(time.Now())
		err = batch.SaveIncident(ctx, incident)
		if err != nil {
			return nil, fmt.Errorf("failed to save changes to incident %d: %w", incident.Key, err)
		}
	}

	// Cancel all called processes

	tokens, err := engine.persistence.GetActiveTokensForProcessInstance(ctx, instance.ProcessInstance().Key)
	if err != nil {
		return nil, fmt.Errorf("failed to find tokens for instance %d: %w", instance.ProcessInstance().Key, err)
	}

	for _, token := range tokens {
		if slices.Contains(omitTokenKeys, token.Key) {
			continue
		}

		calledProcesses, err := engine.persistence.FindProcessInstancesByParentExecutionTokenKey(ctx, token.Key)
		if err != nil {
			return nil, fmt.Errorf("failed to find called process for token %d: %w", token.Key, err)
		}

		for _, calledProcess := range calledProcesses {
			err = engine.cancelSubProcessInstance(ctx, calledProcess, batch)
			if err != nil {
				return nil, fmt.Errorf("failed to cancel called process for token %d: %w", token.Key, err)
			}
		}
		if err := endInterruptedElementInstance(ctx, batch, instance, token); err != nil {
			return nil, err
		}
		token.State = runtime.TokenStateCanceled
		err = batch.SaveToken(ctx, token)
		if err != nil {
			return nil, fmt.Errorf("failed to save changes to token %d: %w", token.Key, err)
		}
		terminatedTokens = append(terminatedTokens, token)
	}

	return terminatedTokens, nil
}

func (engine *Engine) terminateExecutionTokens(
	ctx context.Context,
	batch *EngineBatch,
	elementInstanceKeysToTerminate []int64,
	instance runtime.ProcessInstance,
) ([]runtime.ExecutionToken, error) {
	processInstanceKey := instance.ProcessInstance().Key
	activeTokens, err := engine.persistence.GetActiveTokensForProcessInstance(ctx, processInstanceKey)
	if err != nil {
		return nil, fmt.Errorf("failed to find tokens for instance %d: %w", processInstanceKey, err)
	}

	keysToTerminate := make(map[int64]struct{}, len(elementInstanceKeysToTerminate))
	for _, key := range elementInstanceKeysToTerminate {
		keysToTerminate[key] = struct{}{}
	}

	activeTokensLeft := make([]runtime.ExecutionToken, 0, len(activeTokens))
	for _, activeToken := range activeTokens {
		if _, terminate := keysToTerminate[activeToken.ElementInstanceKey]; terminate {
			err = engine.terminateExecutionToken(ctx, batch, instance, activeToken)
			if err != nil {
				return nil, fmt.Errorf("failed to terminate execution token %d: %w", activeToken.Key, err)
			}
		} else {
			activeTokensLeft = append(activeTokensLeft, activeToken)
		}
	}

	return activeTokensLeft, nil
}

func (engine *Engine) terminateExecutionToken(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	activeToken runtime.ExecutionToken,
) error {

	err := engine.cancelBoundarySubscriptions(ctx, batch, instance.ProcessInstance().Key, activeToken)
	if err != nil {
		return fmt.Errorf("failed to cancel subscriptions for execution token %d: %w", activeToken.Key, err)
	}

	err = engine.terminateActiveJobsForToken(ctx, batch, activeToken.Key)
	if err != nil {
		return fmt.Errorf("failed to terminate jobs for execution token %d: %w", activeToken.Key, err)
	}

	err = engine.resolveIncidentsForToken(ctx, batch, activeToken.Key)
	if err != nil {
		return fmt.Errorf("failed to close incidents for execution token %d: %w", activeToken.Key, err)
	}

	// Cancel called processes
	// TODO: This can cause a deadlock
	// TODO: Fix THIS
	calledProcesses, err := engine.persistence.FindProcessInstancesByParentExecutionTokenKey(ctx, activeToken.Key)
	if err != nil {
		return fmt.Errorf("failed to find called process for token %d: %w", activeToken.Key, err)
	}
	for _, calledProcess := range calledProcesses {
		err = engine.cancelInstance(ctx, calledProcess, batch)
		if err != nil {
			return fmt.Errorf("failed to cancel called process for token %d: %w", activeToken.Key, err)
		}
	}

	if err := endInterruptedElementInstance(ctx, batch, instance, activeToken); err != nil {
		return err
	}
	activeToken.State = runtime.TokenStateCanceled
	err = batch.SaveToken(ctx, activeToken)
	if err != nil {
		return fmt.Errorf("failed to terminate execution activeToken %d: %w", activeToken.Key, err)
	}

	return nil
}

func (engine *Engine) startExecutionTokens(ctx context.Context, batch *EngineBatch, startingElementIds []string, processInstance runtime.ProcessInstance) ([]runtime.ExecutionToken, error) {
	executionTokens := make([]runtime.ExecutionToken, 0, 1)
	for _, elementId := range startingElementIds {
		var flowNode = processInstance.ProcessInstance().Definition.Definitions.Process.GetFlowNodeById(elementId)
		if flowNode == nil {
			return nil, fmt.Errorf("cannot start a token at element %q of process instance %d: the process has no flow node with that id",
				elementId, processInstance.ProcessInstance().Key)
		}
		executionToken := runtime.ExecutionToken{
			Key:                engine.generateKey(),
			ElementInstanceKey: engine.generateKey(),
			ElementId:          flowNode.GetId(),
			ProcessInstanceKey: processInstance.ProcessInstance().Key,
			State:              runtime.TokenStateRunning,
			CreatedAt:          time.Now(),
		}
		executionTokens = append(executionTokens, executionToken)
		err := batch.SaveToken(ctx, executionToken)
		if err != nil {
			return nil, fmt.Errorf("failed to start execution token starting at %s for process instance %d: %w", flowNode.GetId(), processInstance.ProcessInstance().Key, err)
		}
	}

	return executionTokens, nil
}

// resolveHistoryTTL ensures the instance carries a history TTL in memory.
// Child instances have already been seeded with their parent's TTL at the
// creation site, so they are left untouched (a nil parent TTL must not be
// overridden by the resuming request's context). Root instances take the TTL
// from the request context that started them.
func resolveHistoryTTL(ctx context.Context, instance runtime.ProcessInstance) {
	if instance.GetParentProcessInstanceKey() != nil || instance.ProcessInstance().HistoryTTLSec != nil {
		return
	}
	if ttl, ok := appcontext.HistoryTTLFromContext(ctx); ok {
		instance.ProcessInstance().HistoryTTLSec = new(int64(ttl.Seconds()))
	}
}

// resolveRootBusinessKey stores the request business key on the runtime object.
// Child instances receive their resolved key explicitly at their creation site.
func resolveRootBusinessKey(ctx context.Context, instance runtime.ProcessInstance) {
	if instance.GetParentProcessInstanceKey() != nil || instance.ProcessInstance().BusinessKey != nil {
		return
	}
	if businessKey, ok := appcontext.BusinessKeyFromContext(ctx); ok {
		instance.ProcessInstance().BusinessKey = &businessKey
	}
}

// newChildProcessInstanceData keeps inherited process-instance metadata consistent
// across all child-scope creation paths.
func newChildProcessInstanceData(parent runtime.ProcessInstance, businessKey *string) runtime.ProcessInstanceData {
	return runtime.ProcessInstanceData{
		BusinessKey:   businessKey,
		HistoryTTLSec: parent.ProcessInstance().HistoryTTLSec,
		NestingDepth:  parent.ProcessInstance().NestingDepth + 1,
	}
}

// ErrMaxProcessInstanceNestingDepthExceeded is wrapped into the error returned by validateProcessInstanceNestingDepth when a child process instance
// would exceed the configured maximum nesting depth. Callers that trigger child-instance creation outside of
// token processing (e.g. message/timer event subprocess activation) use it to translate the failure into an incident.
var ErrMaxProcessInstanceNestingDepthExceeded = errors.New("maximum process instance nesting depth exceeded")

// validateProcessInstanceNestingDepth guards every child-instance creation path against potential infinite loops
// of process instances recursively spawning child instances (e.g. a call activity calling its own process).
// The returned error wraps ErrMaxProcessInstanceNestingDepthExceeded.
func (engine *Engine) validateProcessInstanceNestingDepth(instance runtime.ProcessInstance) error {
	return engine.validateProcessInstanceNestingDepthValue(
		instance.ProcessInstance().NestingDepth,
		instance.ProcessInstance().Definition.BpmnProcessId,
	)
}

// validateChildProcessInstanceNestingDepth checks a prospective child before callers mutate its parent scope.
func (engine *Engine) validateChildProcessInstanceNestingDepth(parent runtime.ProcessInstance) error {
	return engine.validateProcessInstanceNestingDepthValue(
		parent.ProcessInstance().NestingDepth+1,
		parent.ProcessInstance().Definition.BpmnProcessId,
	)
}

func (engine *Engine) validateProcessInstanceNestingDepthValue(nestingDepth int64, bpmnProcessID string) error {
	if engine.maxProcessInstanceNestingDepth <= 0 {
		return nil
	}
	if nestingDepth > engine.maxProcessInstanceNestingDepth {
		return fmt.Errorf(
			"potential infinite loop detected: creating process instance of process %s would exceed the maximum allowed process instance nesting depth of %d; check the process model for recursively called processes or raise the configured limit: %w",
			bpmnProcessID, engine.maxProcessInstanceNestingDepth, ErrMaxProcessInstanceNestingDepthExceeded,
		)
	}
	return nil
}

// ErrMaxProcessInstanceFlowNodeCountExceeded is wrapped into the error returned by
// validateAndIncrementFlowNodeCount when the total number of flow node executions within a
// single process instance exceeds the configured maximum. RunProcessInstance uses it to translate
// the failure into an incident instead of aborting the run with an engine error.
var ErrMaxProcessInstanceFlowNodeCountExceeded = errors.New("maximum process instance total flow node count exceeded")

// flowNodeRunCount caches the process instance's total flow node execution counter for the
// duration of one RunProcessInstance call. It starts from the refreshed process-instance snapshot,
// and all later increments are tracked in memory because batch increments are not visible until flush.
type flowNodeRunCount struct {
	cached bool
	count  int64
}

// validateAndIncrementFlowNodeCount guards token processing against infinite sequence-flow
// loops within a single process instance (e.g., an exclusive gateway looping back forever).
//
// It increments the persisted total flow node execution counter of the process instance (queued into
// batch so the write rides the same storage flush as the rest of the token processing) and returns
// an error wrapping ErrMaxProcessInstanceFlowNodeCountExceeded when the limit is breached. A limit <= 0
// disables the check entirely (no reads, no writes).
//
// The counter counts the flow nodes a token enters. A token which goes on in an element it waited
// in, behind the job of an execution listener, enters nothing (entersElement is false): it is
// neither counted nor checked, so an element counts one however many listeners it carries.
func (engine *Engine) validateAndIncrementFlowNodeCount(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	token runtime.ExecutionToken,
	runCount *flowNodeRunCount,
	entersElement bool,
) error {
	if engine.maxProcessInstanceFlowNodeCount <= 0 {
		return nil
	}
	if !runCount.cached {
		runCount.count = instance.ProcessInstance().FlowNodeCount
		runCount.cached = true
	}
	if !entersElement {
		return nil
	}
	runCount.count++
	if err := batch.IncrementFlowNodeCount(ctx, instance.ProcessInstance().Key); err != nil {
		return fmt.Errorf("failed to increment flow node count of process instance %d: %w",
			instance.ProcessInstance().Key, err)
	}
	if runCount.count > engine.maxProcessInstanceFlowNodeCount {
		// The tripping activation itself is discarded (the incident write replaces the batch that
		// carried its increment), so the executed and persisted count is runCount.count-1.
		return fmt.Errorf(
			"potential infinite loop detected: process instance %d has executed %d flow nodes and activating element %s would exceed the maximum allowed process instance flow node count of %d; check the process model for sequence-flow loops without a reachable exit condition or raise the configured limit: %w",
			instance.ProcessInstance().Key, runCount.count-1, token.ElementId, engine.maxProcessInstanceFlowNodeCount, ErrMaxProcessInstanceFlowNodeCountExceeded,
		)
	}
	return nil
}

// createInstance creates a process instance for a given process definition and returns it.
// Also returns execution tokens for plain StartEvent
func (engine *Engine) createInstance(
	ctx context.Context,
	batch storage.Batch,
	process *runtime.ProcessDefinition,
	variableHolder runtime.VariableHolder,
	instance runtime.ProcessInstance,
) (output runtime.ProcessInstance, outputTokens []runtime.ExecutionToken, err error) {
	if process.ArchivedAt != nil {
		return nil, nil, archivedProcessDefinitionError(*process)
	}
	instance.ProcessInstance().Definition = process
	instance.ProcessInstance().Key = engine.generateKey()
	instance.ProcessInstance().VariableHolder = variableHolder
	instance.ProcessInstance().CreatedAt = time.Now()
	instance.ProcessInstance().State = runtime.ActivityStateReady
	resolveHistoryTTL(ctx, instance)
	resolveRootBusinessKey(ctx, instance)
	if err := engine.validateProcessInstanceNestingDepth(instance); err != nil {
		return nil, nil, err
	}

	ctx, createSpan := engine.tracer.Start(ctx, fmt.Sprintf("create-instance:%s", instance.ProcessInstance().Definition.BpmnProcessId), trace.WithAttributes(
		attribute.Int64(otelPkg.AttributeProcessInstanceKey, instance.ProcessInstance().Key),
		attribute.String(otelPkg.AttributeProcessID, instance.ProcessInstance().Definition.BpmnProcessId),
		attribute.Int64(otelPkg.AttributeProcessDefinitionKey, instance.ProcessInstance().Definition.Key),
	))
	defer func() {
		if err != nil {
			createSpan.RecordError(err)
			createSpan.SetStatus(codes.Error, err.Error())
		}
		createSpan.End()
	}()

	err = batch.SaveProcessInstance(ctx, instance)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to save changes to process instance %d: %w", instance.ProcessInstance().Key, err)
	}

	executionTokens := make([]runtime.ExecutionToken, 0, 1)
	for _, startEvent := range process.Definitions.Process.StartEvents {
		if len(startEvent.EventDefinitions) > 0 {
			continue
		}
		var be bpmn20.FlowNode = &startEvent
		token := runtime.ExecutionToken{
			Key:                engine.generateKey(),
			ElementInstanceKey: engine.generateKey(),
			ElementId:          be.GetId(),
			ProcessInstanceKey: instance.ProcessInstance().Key,
			State:              runtime.TokenStateRunning,
		}
		executionTokens = append(executionTokens, token)
		if err := batch.SaveToken(ctx, token); err != nil {
			return nil, nil, fmt.Errorf("failed to start execution token starting at %s for process instance %d: %w", be.GetId(), instance.ProcessInstance().Key, err)
		}
	}

	// Fallback for manual process instance creation: process has no plain start events but does have event-driven start events (message/timer/...)
	if len(executionTokens) == 0 && len(process.Definitions.Process.StartEvents) > 0 {
		for _, startEvent := range process.Definitions.Process.StartEvents {
			if len(startEvent.EventDefinitions) == 0 {
				continue
			}
			var be bpmn20.FlowNode = &startEvent
			token := runtime.ExecutionToken{
				Key:                engine.generateKey(),
				ElementInstanceKey: engine.generateKey(),
				ElementId:          be.GetId(),
				ProcessInstanceKey: instance.ProcessInstance().Key,
				State:              runtime.TokenStateRunning,
			}
			executionTokens = append(executionTokens, token)
			if err := batch.SaveToken(ctx, token); err != nil {
				return nil, nil, fmt.Errorf("failed to start execution token starting at %s for process instance %d: %w", be.GetId(), instance.ProcessInstance().Key, err)
			}
			break
		}
	}

	// Create event sub process subscriptions for event subprocesses of the process instance
	err = engine.createEventSubProcessSubscriptions(ctx, batch, instance, &process.Definitions.Process.TFlowElementsContainer)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to create event subprocess subscriptions: %w", err)
	}

	return instance, executionTokens, nil
}

func (engine *Engine) createInstanceWithStartingElements(
	ctx context.Context,
	batch storage.Batch,
	processDefinition *runtime.ProcessDefinition,
	startingFlowNodes []bpmn20.FlowNode,
	variableHolder runtime.VariableHolder,
	instance runtime.ProcessInstance,
) (output runtime.ProcessInstance, outputTokens []runtime.ExecutionToken, err error) {
	instance.ProcessInstance().Definition = processDefinition
	instance.ProcessInstance().Key = engine.generateKey()
	instance.ProcessInstance().VariableHolder = variableHolder
	instance.ProcessInstance().CreatedAt = time.Now()
	instance.ProcessInstance().State = runtime.ActivityStateReady
	resolveHistoryTTL(ctx, instance)
	resolveRootBusinessKey(ctx, instance)
	if err := engine.validateProcessInstanceNestingDepth(instance); err != nil {
		return nil, nil, err
	}

	startNodeIds := make([]string, 0, len(startingFlowNodes))
	for _, startNode := range startingFlowNodes {
		startNodeIds = append(startNodeIds, startNode.GetId())
	}
	if len(startNodeIds) == 1 {
		instance.ProcessInstance().StartElementId = new(startNodeIds[0])
	}
	ctx, createSpan := engine.tracer.Start(ctx, fmt.Sprintf("start-instance-on-elements: %s %s", instance.ProcessInstance().Definition.BpmnProcessId, startNodeIds), trace.WithAttributes(
		attribute.Int64(otelPkg.AttributeProcessInstanceKey, instance.ProcessInstance().Key),
		attribute.String(otelPkg.AttributeProcessID, instance.ProcessInstance().Definition.BpmnProcessId),
		attribute.Int64(otelPkg.AttributeProcessDefinitionKey, instance.ProcessInstance().Definition.Key),
	))
	defer func() {
		if err != nil {
			createSpan.RecordError(err)
			createSpan.SetStatus(codes.Error, err.Error())
		}
		createSpan.End()
	}()

	err = batch.SaveProcessInstance(ctx, instance)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to save changes to process instance %d: %w", instance.ProcessInstance().Key, err)
	}

	executionTokens := make([]runtime.ExecutionToken, 0, len(startingFlowNodes))
	for _, startNode := range startingFlowNodes {
		token := runtime.ExecutionToken{
			Key:                engine.generateKey(),
			ElementInstanceKey: engine.generateKey(),
			ElementId:          startNode.GetId(),
			ProcessInstanceKey: instance.ProcessInstance().Key,
			State:              runtime.TokenStateRunning,
		}
		executionTokens = append(executionTokens, token)
		if err := batch.SaveToken(ctx, token); err != nil {
			return nil, nil, fmt.Errorf("failed to start execution token starting at %s for process instance %d: %w", startNode.GetId(), instance.ProcessInstance().Key, err)
		}
	}

	return instance, executionTokens, nil
}

var errRecoverableEventSubprocessSubscription = errors.New("recoverable event subprocess subscription creation failure")

// recoverableEventSubprocessSubscriptionError marks its cause as
// errRecoverableEventSubprocessSubscription without adding to its text, which
// becomes the message of the incident.
type recoverableEventSubprocessSubscriptionError struct {
	cause error
}

func (e recoverableEventSubprocessSubscriptionError) Error() string { return e.cause.Error() }

func (e recoverableEventSubprocessSubscriptionError) Unwrap() error { return e.cause }

func (e recoverableEventSubprocessSubscriptionError) Is(target error) bool {
	return target == errRecoverableEventSubprocessSubscription
}

// createEventSubProcessSubscriptions scans the given flow elements container for event subprocesses(ones with TriggeredByEvent=true).
// For each event subprocess that has only 1 StartEvent it creates a subscription to start that event sub process
func (engine *Engine) createEventSubProcessSubscriptions(
	ctx context.Context,
	batch storage.Batch,
	instance runtime.ProcessInstance,
	container *bpmn20.TFlowElementsContainer,
) error {
	eventSubProcesses := bpmn20.FindEventSubProcesses(container)
	for _, eventSubProcess := range eventSubProcesses {
		if len(eventSubProcess.StartEvents) != 1 { // event sub process must have exactly one start event according the bpmn 2.0 spec
			continue
		}
		err := engine.createStartEventSubscriptions(
			ctx,
			batch,
			eventSubProcess.TProcess,
			*instance.ProcessInstance().Definition,
			&instance,
			nil,
		)
		if err != nil {
			if !errors.Is(err, errRecoverableEventSubprocessSubscription) {
				return fmt.Errorf("failed to start event subscriptions for event subprocess %s: %w", eventSubProcess.GetId(), err)
			}
			engine.logger.Warn("failed to create event subprocess subscription, recording incident",
				"eventSubProcess", eventSubProcess.GetId(),
				"processInstance", instance.ProcessInstance().Key,
				"err", err,
			)
			if incidentErr := engine.recordEventSubprocessSubscriptionIncident(ctx, batch, instance, eventSubProcess, err); incidentErr != nil {
				return fmt.Errorf("failed to record incident for event subprocess %s: %w", eventSubProcess.GetId(), incidentErr)
			}
			continue
		}
	}
	return nil
}

// recordEventSubprocessSubscriptionIncident persists an incident against the failing event subprocess
// start event (or the event subprocess itself when its start event cannot be identified)
func (engine *Engine) recordEventSubprocessSubscriptionIncident(
	ctx context.Context,
	batch storage.Batch,
	instance runtime.ProcessInstance,
	eventSubProcess *bpmn20.TSubProcess,
	cause error,
) error {
	elementId := eventSubProcess.GetId()
	if len(eventSubProcess.StartEvents) == 1 {
		elementId = eventSubProcess.StartEvents[0].GetId()
	}
	incident := runtime.Incident{
		Key:                engine.generateKey(),
		ElementInstanceKey: engine.generateKey(),
		ElementId:          elementId,
		ProcessInstanceKey: instance.ProcessInstance().Key,
		Message:            cause.Error(),
		CreatedAt:          time.Now(),
		ResolvedAt:         nil,
		// No execution token exists yet for this event subprocess start event; leave zero-value.
	}
	if err := batch.SaveIncident(ctx, incident); err != nil {
		return err
	}
	if _, viaEngineBatch := batch.(*EngineBatch); !viaEngineBatch {
		batch.AddPostFlushAction(ctx, func() {
			engine.recordIncidentMetric(ctx, incident)
		})
	}
	return nil
}

/*
Creates subscriptions for:

  - StartEvents of the main process definition. Those subscriptions are created when the process definition is deployed or
    when the engine starts up, and they are responsible for creation and starting process instances when they fire.

  - StartEvents of event sub processes. Those subscriptions are created when a process instance is created, and
    they are responsible for starting an event sub process instance when they fire.

startTimers is what the FEEL expressions of the timer start events of the main process evaluated to when its
deployment was checked (ResolvedStartTimer); nil where nothing was handed on, and for an event sub process.
*/
func (engine *Engine) createStartEventSubscriptions(
	ctx context.Context,
	batch storage.Batch,
	process bpmn20.TProcess,
	processDefinition runtime.ProcessDefinition,
	processInstance *runtime.ProcessInstance,
	startTimers []ResolvedStartTimer,
) error {
	for _, startEvent := range process.StartEvents {
		for _, startEventDefinition := range startEvent.EventDefinitions {
			err := engine.createTimerStartEventTimers(ctx, batch, startEventDefinition, startEvent, processDefinition.Key, processInstance, nil,
				resolvedStartTimerOf(startTimers, startEvent.GetId()))
			if err != nil {
				err = fmt.Errorf("failed to create timers for timer start event %s of definition %d: %w", startEvent.GetId(), processDefinition.Key, err)
				// The timer expression of an event subprocess start event which does
				// not evaluate against the variables of the instance is an incident
				// to resolve once the variables are corrected, as a correlation key
				// which does not evaluate is.
				if processInstance != nil && isTimerExpressionError(err) {
					return recoverableEventSubprocessSubscriptionError{cause: err}
				}
				return err
			}
			err = engine.createMessageStartEventMessageSubscriptions(ctx, batch, startEventDefinition, startEvent, processDefinition, processInstance)
			if err != nil {
				return fmt.Errorf("failed to create message subscriptions for message start event %s of definition %d: %w", startEvent.GetId(), processDefinition.Key, err)
			}
		}
	}
	return nil
}

func (engine *Engine) createTimerStartEventTimers(
	ctx context.Context,
	batch storage.Batch,
	startEventDefinition bpmn20.EventDefinition,
	startEvent bpmn20.TStartEvent,
	processDefinitionKey int64,
	processInstance *runtime.ProcessInstance,
	inFlightTriggeredCycleTimerKey *int64,
	resolved *ResolvedStartTimer,
) error {
	timerStartEventDefinition, ok := startEventDefinition.(bpmn20.TTimerEventDefinition)
	if !ok {
		return nil
	}
	if resolved == nil {
		// nothing was handed on: an expression is evaluated here
		resolved = &ResolvedStartTimer{}
	}
	var processInstanceKey *int64
	// The start event of the process itself has no instance to take variables
	// from: its expression is evaluated against none.
	variables := map[string]any{}
	if processInstance != nil {
		key := (*processInstance).ProcessInstance().Key
		processInstanceKey = &key
		variables = timerVariables(*processInstance)
	}
	var timer *runtime.Timer
	switch {
	case timerStartEventDefinition.TimeDate != nil:
		var startTime time.Time
		if resolved.DueAt != nil && timerStartEventDefinition.TimeDate.IsExpression() {
			// what the check of the deployment evaluated the expression to is
			// taken as it is: evaluated again, it could come out otherwise.
			// The node which checked held it to the years of a timer by its
			// own time zone; this one, which keeps the timer and writes its
			// moment, may be in another.
			startTime = *resolved.DueAt
			if err := checkTimerMoment(startTime); err != nil {
				return unusableTimerResult(timerKindDate, startEvent.GetId(), timerStartEventDefinition.TimeDate,
					startTime.Local().Format(time.RFC3339), err)
			}
		} else {
			var err error
			startTime, err = engine.timeDateOf(timerStartEventDefinition, startEvent.GetId(), variables)
			if err != nil {
				if isTimerExpressionError(err) {
					return err
				}
				return fmt.Errorf("error parsing 'timeDate' value for element %s of definition %d: %w",
					startEvent.GetId(), processDefinitionKey, err)
			}
		}
		now := time.Now()
		t := runtime.Timer{
			ElementId:            startEvent.GetId(),
			Key:                  engine.generateKey(),
			ElementInstanceKey:   nil,
			ProcessDefinitionKey: processDefinitionKey,
			ProcessInstanceKey:   processInstanceKey,
			TimerState:           runtime.TimerStateCreated,
			CreatedAt:            now,
			DueAt:                startTime,
			Duration:             startTime.Sub(now),
			Token:                nil,
		}
		timer = &t
	case timerStartEventDefinition.TimeDuration != nil:
		if processInstance == nil {
			return fmt.Errorf("missing processInstanceKey for timer start event with duration. processDefinitionKey=%d, startEventId=%s",
				processDefinitionKey, startEvent.GetId())
		}
		t, err := engine.createDurationTimer(*processInstance, timerStartEventDefinition, startEvent.GetId(), nil)
		if err != nil {
			// the error of an expression names the element itself, and the
			// caller names the start event and the definition
			if isTimerExpressionError(err) {
				return err
			}
			return fmt.Errorf("failed to create duration timer for timer start event %s of definition %d: %w",
				startEvent.GetId(), processDefinitionKey, err)
		}
		timer = t
	case timerStartEventDefinition.TimeCycle != nil:
		t, err := engine.createCycleStartTimer(ctx, processDefinitionKey, processInstanceKey, startEvent.GetId(), timerStartEventDefinition, inFlightTriggeredCycleTimerKey, variables, resolved.Cycle)
		if err != nil {
			if isTimerExpressionError(err) {
				return err
			}
			return fmt.Errorf("failed to create cycle timer for timer start event %s of definition %d: %w",
				startEvent.GetId(), processDefinitionKey, err)
		}
		if t == nil { // Cycle has been exhausted (or a Created timer already exists) — nothing to do.
			return nil
		}
		timer = t
	}
	if timer == nil {
		return nil
	}
	if err := batch.SaveTimer(ctx, *timer); err != nil {
		return fmt.Errorf("failed to save timer for timer start event %s of definition %d: %w",
			startEvent.GetId(), processDefinitionKey, err)
	}
	saved := *timer
	_, viaEngineBatch := batch.(*EngineBatch)
	batch.AddPostFlushAction(ctx, func() {
		// Definition reconciliation during restore uses an engine that is never
		// started. Persist the timer now; the real engine's timer manager will
		// discover it when maintenance mode ends.
		if timerManager := engine.currentTimerManager(); timerManager != nil {
			timerManager.registerTimer(saved)
		}
		if !viaEngineBatch {
			engine.recordTimerMetric(ctx, saved)
		}
	})
	return nil
}

func (engine *Engine) createMessageStartEventMessageSubscriptions(
	ctx context.Context,
	batch storage.Batch,
	startEventDefinition bpmn20.EventDefinition,
	startEvent bpmn20.TStartEvent,
	processDefinition runtime.ProcessDefinition,
	processInstance *runtime.ProcessInstance,
) error {
	if messageStartEventDefinition, ok := startEventDefinition.(bpmn20.TMessageEventDefinition); ok {
		messageName, err := engine.getMessageName(processDefinition, messageStartEventDefinition)
		if err != nil {
			return fmt.Errorf("failed to get message name: %w", err)
		}
		var subscription runtime.MessageSubscription
		if processInstance != nil {
			correlationKey, err := engine.getMessageCorrelationKey(processDefinition, processInstance, messageStartEventDefinition)
			if err != nil {
				return fmt.Errorf("%w: failed to evaluate message correlation key: %w", errRecoverableEventSubprocessSubscription, err)
			}
			subscription = &runtime.InstanceMessageSubscription{
				ProcessInstanceKey: (*processInstance).ProcessInstance().Key,
				CorrelationKey:     correlationKey,
				MessageSubscriptionData: runtime.MessageSubscriptionData{
					Key:                  engine.generateKey(),
					ElementId:            startEvent.GetId(),
					Name:                 messageName,
					State:                runtime.ActivityStateActive,
					ProcessDefinitionKey: processDefinition.Key,
					CreatedAt:            time.Now(),
				},
			}
		} else {
			subscription = &runtime.DefinitionMessageSubscription{
				MessageSubscriptionData: runtime.MessageSubscriptionData{
					Key:                  engine.generateKey(),
					ElementId:            startEvent.GetId(),
					Name:                 messageName,
					State:                runtime.ActivityStateActive,
					ProcessDefinitionKey: processDefinition.Key,
					CreatedAt:            time.Now(),
				},
			}
		}
		err = batch.SaveMessageSubscription(ctx, subscription)
		if err != nil {
			return fmt.Errorf("failed to save new messageStartEvent message subscriptions: %w", err)
		}
	}
	return nil
}

func (engine *Engine) getExecutionTokenActivity(
	ctx context.Context,
	instance runtime.ProcessInstance,
	token runtime.ExecutionToken,
) (*elementActivity, error) {
	var currentFlowNode bpmn20.FlowNode
	switch instance.(type) {
	case *runtime.DefaultProcessInstance, *runtime.CallActivityInstance, *runtime.MultiInstanceInstance:
		currentFlowNode = instance.ProcessInstance().Definition.Definitions.Process.GetFlowNodeById(token.ElementId)
	case *runtime.SubProcessInstance:
		// Resolve through the parent sub-process to preserve execution scope.
		subProcessInstance := instance.(*runtime.SubProcessInstance)
		rootProcess := &instance.ProcessInstance().Definition.Definitions.Process
		parentActivityDefinition := rootProcess.GetFlowNodeById(subProcessInstance.ParentProcessTargetElementId)
		parentSubProcess, ok := parentActivityDefinition.(*bpmn20.TSubProcess)
		if !ok {
			return nil, fmt.Errorf("failed to find sub-process activity %s for execution token in process definition", subProcessInstance.ParentProcessTargetElementId)
		}
		currentFlowNode = parentSubProcess.GetFlowNodeById(token.ElementId)
	default:
		return nil, errors.New("invalid instance type")
	}
	if currentFlowNode == nil {
		return nil, fmt.Errorf("failed to find flow node %s for execution token in process definition", token.ElementId)
	}
	activity := &elementActivity{
		key:     engine.generateKey(),
		state:   runtime.ActivityStateReady,
		element: currentFlowNode,
	}
	return activity, nil
}

// processFlowNode handles the activation of the activity.
// If the activity is waiting for external input it returns token updated in waiting state.
// If the activity is completed returns an array of tokens that need to be processed by the engine in next stage.
func (engine *Engine) processFlowNode(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	activity *elementActivity,
	currentToken runtime.ExecutionToken,
) (tokens []runtime.ExecutionToken, err error) {
	ctx, flowNodeSpan := engine.tracer.Start(ctx, fmt.Sprintf("flow-node:%s", activity.element.GetId()), trace.WithAttributes(
		attribute.Int64(otelPkg.AttributeElementKey, activity.GetKey()),
		attribute.String(otelPkg.AttributeElementName, activity.Element().GetName()),
		attribute.String(otelPkg.AttributeElementType, string(activity.Element().GetType())),
	))
	defer func() {
		if err != nil {
			flowNodeSpan.RecordError(err)
			flowNodeSpan.SetStatus(codes.Error, err.Error())
		}
		flowNodeSpan.End()
	}()

	// start events and the elements whose own work is one job are entered, run
	// and left by the element lifecycle, with execution listeners or without
	if runsThroughElementLifecycle(instance, activity.Element()) {
		return engine.runElementLifecycle(ctx, batch, instance, activity.Element(), currentToken, activity.scope)
	}

	if !flowNodeOwnsHistory(activity.Element()) {
		err := batch.SaveFlowElementInstance(ctx, runtime.FlowElementInstance{
			Key:                currentToken.ElementInstanceKey,
			ProcessInstanceKey: instance.ProcessInstance().Key,
			ElementId:          activity.Element().GetId(),
			ElementType:        string(activity.Element().GetType()),
			CreatedAt:          time.Now(),
			ExecutionTokenKey:  currentToken.Key,
			InputVariables:     nil,
			OutputVariables:    nil,
		})
		if err != nil {
			return nil, fmt.Errorf("failed to save flow element instance %d: %w", activity.GetKey(), err)
		}
	}

	switch element := activity.Element().(type) {
	case *bpmn20.TEndEvent:
		tokens, err := engine.handleEndEvent(ctx, batch, instance, element, currentToken)
		if err != nil {
			return nil, fmt.Errorf("failed to process EndEvent %d: %w", activity.GetKey(), err)
		}
		return tokens, nil
	case *bpmn20.TServiceTask, *bpmn20.TUserTask, *bpmn20.TCallActivity, *bpmn20.TBusinessRuleTask, *bpmn20.TSendTask, *bpmn20.TSubProcess, *bpmn20.TManualTask:
		if element, ok := element.(bpmn20.Activity); ok && element.GetMultiInstance() != nil {
			tokens, err := engine.handleMultiInstanceActivity(ctx, batch, instance, element, activity, currentToken)
			if err != nil {
				return nil, fmt.Errorf("failed to process MultiInstance%d: %w", activity.GetKey(), err)
			}
			return tokens, nil
		}
		return engine.handleActivity(ctx, batch, instance, activity, currentToken, activity.Element())
	case *bpmn20.TReceiveTask:
		if element.GetMultiInstance() != nil {
			tokens, err := engine.handleMultiInstanceActivity(ctx, batch, instance, element, activity, currentToken)
			if err != nil {
				return nil, fmt.Errorf("failed to process MultiInstance%d: %w", activity.GetKey(), err)
			}
			return tokens, nil
		}
		tokens, err := engine.handleReceiveTask(ctx, batch, instance, element, currentToken)
		if err != nil {
			return nil, fmt.Errorf("failed to process ReceiveTask %d: %w", activity.GetKey(), err)
		}
		return tokens, nil
	case *bpmn20.TIntermediateCatchEvent:
		// intermediate catch events following event based gateway are handled in event based gateway
		tokens, err := engine.createIntermediateCatchEvent(ctx, batch, instance, element, currentToken)
		if err != nil {
			return nil, fmt.Errorf("failed to process IntermediateCatchEvent %d: %w", activity.GetKey(), err)
		}
		return tokens, nil
	case *bpmn20.TIntermediateThrowEvent:
		tokens, err := engine.handleIntermediateThrowEvent(ctx, batch, instance, element, currentToken)
		if err != nil {
			return nil, fmt.Errorf("failed to process IntermediateThrowEvent %d: %w", activity.GetKey(), err)
		}
		return tokens, nil
	case *bpmn20.TExclusiveGateway:
		tokens, err := engine.handleExclusiveGateway(ctx, batch, instance, element, currentToken)
		if err != nil {
			return nil, fmt.Errorf("failed to process ExclusiveGateway %d: %w", activity.GetKey(), err)
		}
		return tokens, nil
	case *bpmn20.TInclusiveGateway:
		tokens, err := engine.handleInclusiveGateway(ctx, batch, instance, element, currentToken)
		if err != nil {
			return nil, fmt.Errorf("failed to process InclusiveGateway %d: %w", activity.GetKey(), err)
		}
		return tokens, nil
	case *bpmn20.TEventBasedGateway:
		// handle subscriptions in handle func
		tokens, err := engine.handleEventBasedGateway(ctx, batch, instance, element, currentToken)
		if err != nil {
			return nil, fmt.Errorf("failed to process EventBasedGateway %d: %w", activity.GetKey(), err)
		}
		return tokens, nil
	case *bpmn20.TParallelGateway:
		tokens, err := engine.handleParallelGateway(ctx, batch, instance, element, currentToken)
		if err != nil {
			return nil, fmt.Errorf("failed to process EventBasedGateway %d: %w", activity.GetKey(), err)
		}
		return tokens, nil
	default:
		return nil, fmt.Errorf("unsupported element: id=%s, type=%s", activity.Element().GetId(), activity.Element().GetType())
	}
}

func flowNodeOwnsHistory(element bpmn20.FlowNode) bool {
	if activity, ok := element.(bpmn20.Activity); ok && activity.GetMultiInstance() != nil {
		// Multi-instance history is written by startSequentialMultiInstance /
		// startParallelMultiInstance in the parent process and by each iteration inside
		// the multi-instance instance, so every create path of an activity that can carry
		// loop characteristics must persist its own row.
		//
		// Returning false here would do more than add a stray row: the final control pass
		// reuses the last iteration's ElementInstanceKey, and SaveFlowElementInstance is
		// an upsert, so the generic save would overwrite that iteration's input variables
		// with nil and break the output collection built from them.
		return true
	}

	switch element.(type) {
	case *bpmn20.TParallelGateway, *bpmn20.TInclusiveGateway:
		// Synchronizing gateway cycles consume multiple tokens but produce one
		// flow-element instance, so their handlers create and complete it.
		return true
	default:
		return false
	}
}

// saveFlowElementOutputs writes the outputs of the element's history row, and
// completes the row when completedAt is not nil.
func saveFlowElementOutputs(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	element bpmn20.FlowNode,
	token runtime.ExecutionToken,
	outputVariables map[string]any,
	completedAt *time.Time,
) error {
	return batch.UpdateOutputFlowElementInstance(ctx, runtime.FlowElementInstance{
		Key:                token.ElementInstanceKey,
		ProcessInstanceKey: instance.ProcessInstance().GetInstanceKey(),
		ElementId:          element.GetId(),
		ElementType:        string(element.GetType()),
		ExecutionTokenKey:  token.Key,
		OutputVariables:    outputVariables,
		CompletedAt:        completedAt,
	})
}

func (engine *Engine) applyStartEventOutputMappings(instance runtime.ProcessInstance, element *bpmn20.TStartEvent) (map[string]any, error) {
	if instance.Type() != runtime.ProcessTypeDefault || len(element.GetOutputMapping()) == 0 {
		return nil, nil
	}

	// Message-start output mappings are evaluated before the process instance is created,
	// so its root variables already contain exactly the mapped payload. Do not evaluate
	// them a second time when the new instance executes its start-event token.
	if isMessageStartEvent(element) {
		return maps.Clone(instance.ProcessInstance().VariableHolder.LocalVariables()), nil
	}

	// A none (or timer) start event has no trigger-local scope. Evaluate its output
	// mappings against the variables already present on the root process instance and
	// propagate the mapped values back into that root scope before the outgoing flow runs.
	startEventVariables := runtime.NewVariableHolder(&instance.ProcessInstance().VariableHolder, nil)
	return startEventVariables.PropagateMappedOutputsOrAll(
		element.GetOutputMapping(),
		nil,
		engine.evaluateExpression,
	)
}

// completeFlowElementInstance updates the history row keyed by token.ElementInstanceKey.
// Handlers that merge tokens must first assign every participating token the selected
// synchronization cycle's key.
func (engine *Engine) completeFlowElementInstance(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	element bpmn20.FlowNode,
	token runtime.ExecutionToken,
) error {
	return batch.UpdateOutputFlowElementInstance(ctx, runtime.FlowElementInstance{
		Key:                token.ElementInstanceKey,
		ProcessInstanceKey: instance.ProcessInstance().GetInstanceKey(),
		ElementId:          element.GetId(),
		ElementType:        string(element.GetType()),
		ExecutionTokenKey:  token.Key,
		CompletedAt:        new(time.Now()),
	})
}

// endInterruptedElementInstance ends the element instance of a token which is
// taken out of its element instead of leaving it by its outgoing flows: by an
// interrupting boundary event, a BPMN error, a cancellation or a
// modification. Its history row is completed, and the scope it kept while its
// listeners ran, if any, is deleted: nothing goes on from it any more. The
// instance is the one the token runs in, which tells whether its element keeps
// a scope at all (mayKeepScope).
func endInterruptedElementInstance(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	token runtime.ExecutionToken,
) error {
	if err := batch.CompleteFlowElementInstance(ctx, token.ElementInstanceKey, time.Now()); err != nil {
		return fmt.Errorf("failed to complete flow element instance %d for token %d: %w", token.ElementInstanceKey, token.Key, err)
	}
	if !mayKeepScope(instance, token) {
		return nil
	}
	if err := batch.DeleteElementScope(ctx, token.ElementInstanceKey); err != nil {
		return fmt.Errorf("failed to delete the scope of element instance %d for token %d: %w", token.ElementInstanceKey, token.Key, err)
	}
	return nil
}

func (engine *Engine) handleActivity(ctx context.Context, batch *EngineBatch, instance runtime.ProcessInstance, activity runtime.Activity, currentToken runtime.ExecutionToken, element bpmn20.FlowNode) ([]runtime.ExecutionToken, error) {
	var activityResult runtime.ActivityState
	var err error

	variableHolder := runtime.NewVariableHolder(&instance.ProcessInstance().VariableHolder, nil)
	// an activity whose own work is one job never comes here: the element
	// lifecycle runs it (see runsThroughElementLifecycle)
	switch element := activity.Element().(type) {
	case *bpmn20.TCallActivity:
		activityResult, err = engine.createCallActivity(ctx, batch, instance, element, currentToken, variableHolder)
		// we created process instance and it's running in separate goroutine
	case *bpmn20.TSubProcess:
		activityResult, err = engine.createSubProcess(ctx, batch, instance, element, currentToken, variableHolder)
		// we created process instance and it's running in separate goroutine
	case *bpmn20.TBusinessRuleTask:
		activityResult, err = engine.createBusinessRuleTask(ctx, batch, instance, element, currentToken, variableHolder)
	case *bpmn20.TManualTask:
		activityResult, err = engine.completeManualTask(ctx, batch, instance, element, currentToken, variableHolder)
	default:
		return nil, fmt.Errorf("unsupported element type '%T' with id '%s': element is not supported by the engine", activity.Element(), activity.Element().GetId())
	}

	// Now check whether the activity ended right away and the process can move on or it needs to wait for external event
	switch activityResult {
	case runtime.ActivityStateActive:
		currentToken.State = runtime.TokenStateWaiting
		// TODO: we are in waiting state so we instantiate boundary event subscriptions
		err := engine.createBoundaryEventSubscriptions(ctx, batch, currentToken, instance, activity.Element())
		if err != nil {
			return nil, fmt.Errorf("failed to process boundary events for %s %d: %w", element.GetType(), activity.GetKey(), err)
		}
		return []runtime.ExecutionToken{currentToken}, nil
	case runtime.ActivityStateCompleted:
		tokens, err := engine.handleElementTransition(ctx, batch, instance, activity.Element(), currentToken)
		if err != nil {
			return nil, fmt.Errorf("failed to process %s flow transition %d: %w", element.GetType(), activity.GetKey(), err)
		}
		return tokens, nil
	case runtime.ActivityStateFailed:
		currentToken.State = runtime.TokenStateFailed
		return []runtime.ExecutionToken{currentToken}, fmt.Errorf("failed to process %s %d: %w", element.GetType(), activity.GetKey(), err)
	default:
		return []runtime.ExecutionToken{}, fmt.Errorf("unsupported activity state: %s", activityResult)
	}
}

func (engine *Engine) createBoundaryEventSubscriptions(ctx context.Context, batch *EngineBatch, currentToken runtime.ExecutionToken, instance runtime.ProcessInstance, element bpmn20.FlowNode) error {
	bes := bpmn20.FindBoundaryEventsForActivity(&instance.ProcessInstance().Definition.Definitions.Process.TFlowElementsContainer, element.GetId())
	for _, be := range bes {
		switch be.EventDefinition.(type) {
		case bpmn20.TMessageEventDefinition:
			_, err := engine.createMessageCatchEvent(ctx, batch, instance, be.EventDefinition.(bpmn20.TMessageEventDefinition), element, currentToken)
			if err != nil {
				return err
			}
		case bpmn20.TTimerEventDefinition:
			// Persist the boundary event's own id as the timer's ElementId so that cycle repetition counting (cycleTimerStats)
			// does not aggregate independent timer boundary events that happen to be attached to the same activity.
			boundaryEvent := be
			_, err := engine.createTimerCatchEvent(ctx, batch, instance, be.EventDefinition.(bpmn20.TTimerEventDefinition), &boundaryEvent, currentToken, false)
			if err != nil {
				return err
			}
		case bpmn20.TErrorEventDefinition:
			_, err := engine.createErrorCatchEvent(ctx, batch, instance, be.EventDefinition.(bpmn20.TErrorEventDefinition), element, currentToken)
			if err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported boundary event definition type %T for boundary event %q attached to element %q", be.EventDefinition, be.GetId(), be.AttachedToRef)
		}
	}

	return nil
}

func (engine *Engine) createBusinessRuleTask(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	element *bpmn20.TBusinessRuleTask,
	currentToken runtime.ExecutionToken,
	businessRuleVarHolder runtime.VariableHolder,
) (runtime.ActivityState, error) {
	var activityResult runtime.ActivityState
	var err error

	switch element.Implementation.(type) {
	case *bpmn20.TBusinessRuleTaskLocal:
		activityResult, err = engine.handleLocalBusinessRuleTask(ctx, batch, instance, element, element.Implementation.(*bpmn20.TBusinessRuleTaskLocal),
			currentToken, businessRuleVarHolder)
	case *bpmn20.TBusinessRuleTaskExternal:
		activityResult, err = engine.createExternalBusinessRuleTask(ctx, batch, instance, element, currentToken,
			businessRuleVarHolder)
	default:
		return runtime.ActivityStateFailed, fmt.Errorf("unsupported BusinessRuleTask Implementation %s", element.Implementation)
	}

	if err != nil {
		return activityResult, err
	}

	return activityResult, nil
}

func (engine *Engine) handleLocalBusinessRuleTask(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	element *bpmn20.TBusinessRuleTask,
	implementation *bpmn20.TBusinessRuleTaskLocal,
	currentToken runtime.ExecutionToken,
	localBusinessRuleVarHolder runtime.VariableHolder,
) (runtime.ActivityState, error) {
	flowElementInput := localBusinessRuleVarHolder.ExecutionScopeSnapshot()
	if err := localBusinessRuleVarHolder.EvaluateAndSetMappingsToLocalVariables(element.GetInputMapping(), engine.evaluateExpression); err != nil {
		instance.ProcessInstance().State = runtime.ActivityStateFailed
		return runtime.ActivityStateFailed, fmt.Errorf("failed to evaluate local variables for business rule %s: %w", element.TTask.Id, err)
	}

	err := batch.SaveFlowElementInstance(ctx,
		runtime.FlowElementInstance{
			Key:                currentToken.ElementInstanceKey,
			ProcessInstanceKey: instance.ProcessInstance().GetInstanceKey(),
			ElementId:          element.GetId(),
			ElementType:        string(element.GetType()),
			CreatedAt:          time.Now(),
			ExecutionTokenKey:  currentToken.Key,
			InputVariables:     flowElementInput,
			OutputVariables:    nil,
		},
	)
	if err != nil {
		instance.ProcessInstance().State = runtime.ActivityStateFailed
		return runtime.ActivityStateFailed, fmt.Errorf("failed to persist business rule flow elemnt instance %s: %w", element.GetId(), err)
	}

	ctx = appcontext.WithProcessInstanceKey(ctx, instance.ProcessInstance().Key)
	ctx = appcontext.WithElementInstanceKey(ctx, currentToken.ElementInstanceKey)

	result, err := engine.dmnEngine.FindAndEvaluateDRD(
		ctx,
		implementation.CalledDecision.BindingType,
		implementation.CalledDecision.DecisionId,
		implementation.CalledDecision.VersionTag,
		localBusinessRuleVarHolder.LocalVariables(),
	)
	if err != nil {
		instance.ProcessInstance().State = runtime.ActivityStateFailed
		return runtime.ActivityStateFailed, fmt.Errorf("failed to evaluate business rule %s: %w", element.TTask.Id, err)
	}

	// TODO persist relation between result.DecisionInstanceKey and flow_element_instance

	outputVariables, err := localBusinessRuleVarHolder.PropagateOnlyMappedOutputs(
		element.GetOutputMapping(),
		map[string]any{implementation.CalledDecision.ResultVariable: result.DecisionOutput},
		engine.evaluateExpression,
	)
	if err != nil {
		instance.ProcessInstance().State = runtime.ActivityStateFailed
		return runtime.ActivityStateFailed, fmt.Errorf("failed to propagate variables back to parent for business rule %s : %w", element.TTask.Id, err)
	}
	if err := batch.UpdateOutputFlowElementInstance(ctx,
		runtime.FlowElementInstance{
			Key:                currentToken.ElementInstanceKey,
			ProcessInstanceKey: instance.ProcessInstance().GetInstanceKey(),
			ElementId:          element.GetId(),
			ElementType:        string(element.GetType()),
			ExecutionTokenKey:  currentToken.Key,
			OutputVariables:    outputVariables,
			CompletedAt:        new(time.Now()),
		},
	); err != nil {
		instance.ProcessInstance().State = runtime.ActivityStateFailed
		return runtime.ActivityStateFailed, fmt.Errorf("failed to update flow element instance for business rule %s: %w", element.GetId(), err)
	}

	return runtime.ActivityStateCompleted, nil
}

// TODO: Implement Headers as worker parameters
func (engine *Engine) createExternalBusinessRuleTask(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	element *bpmn20.TBusinessRuleTask,
	currentToken runtime.ExecutionToken,
	localBusinessRuleVarHolder runtime.VariableHolder,
) (runtime.ActivityState, error) {
	activityState, err := engine.createInternalTask(ctx, batch, instance, element, currentToken, localBusinessRuleVarHolder)
	if err != nil {
		instance.ProcessInstance().State = runtime.ActivityStateFailed
		return runtime.ActivityStateFailed, fmt.Errorf("failed to create internal task for business rule %s : %w", element.TTask.Id, err)
	}
	return activityState, nil
}

// TODO: check each use of this method and add change to how variables are added to process instance
func (engine *Engine) handleElementTransition(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	element bpmn20.FlowNode,
	currentToken runtime.ExecutionToken,
) ([]runtime.ExecutionToken, error) {
	switch inst := instance.(type) {
	case *runtime.DefaultProcessInstance, *runtime.SubProcessInstance, *runtime.CallActivityInstance:
		return engine.handleDefaultElementTransition(ctx, batch, inst, element, currentToken)
	case *runtime.MultiInstanceInstance:
		return engine.calculateMultiInstanceElementTransition(ctx, inst, element, currentToken)
	default:
		return nil, fmt.Errorf("unsupported instance type: %T", instance)
	}
}

func (engine *Engine) handleDefaultElementTransition(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	element bpmn20.FlowNode,
	currentToken runtime.ExecutionToken,
) ([]runtime.ExecutionToken, error) {
	var resTokens = []runtime.ExecutionToken{currentToken}

	// No outgoing associations
	if len(element.GetOutgoingAssociation()) == 0 {
		if element.GetType() != bpmn20.ElementTypeEndEvent {
			return nil, fmt.Errorf("flow node %s of type %s does not have outgoing associations but is not an end event", element.GetId(), element.GetType())
		}
		resTokens[0].State = runtime.TokenStateCompleted
	}

	for i, flow := range element.GetOutgoingAssociation() {
		// TODO: handle condition expressions
		seqFlowKey := engine.generateKey()
		if i == 0 {
			resTokens[0].ElementId = flow.GetTargetRef().GetId()
			resTokens[0].ElementInstanceKey = engine.generateKey()
			resTokens[0].State = runtime.TokenStateRunning
		} else {
			resTokens = append(resTokens, runtime.ExecutionToken{
				Key:                engine.generateKey(),
				ElementInstanceKey: engine.generateKey(),
				ElementId:          flow.GetTargetRef().GetId(),
				ProcessInstanceKey: instance.ProcessInstance().Key,
				State:              runtime.TokenStateRunning,
			})
		}

		//this saves only transitions between nodes
		err := batch.SaveFlowElementInstance(ctx,
			runtime.FlowElementInstance{
				Key:                seqFlowKey,
				ProcessInstanceKey: instance.ProcessInstance().GetInstanceKey(),
				ElementId:          flow.GetId(),
				ElementType:        string(bpmn20.ElementTypeSequenceFlow),
				CreatedAt:          time.Now(),
				ExecutionTokenKey:  resTokens[i].Key,
				InputVariables:     nil,
				OutputVariables:    nil,
				CompletedAt:        new(time.Now()),
			},
		)

		if err != nil {
			return nil, fmt.Errorf("failed to save flow element instance %s: %w", flow.GetId(), err)
		}
	}
	return resTokens, nil
}

func (engine *Engine) handleReceiveTask(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	element *bpmn20.TReceiveTask,
	currentToken runtime.ExecutionToken,
) ([]runtime.ExecutionToken, error) {
	variableHolder := runtime.NewVariableHolder(&instance.ProcessInstance().VariableHolder, nil)
	token, err := engine.createReceiveTaskSubscription(ctx, batch, instance, element, currentToken, variableHolder)
	if err != nil {
		return []runtime.ExecutionToken{token}, fmt.Errorf("failed to create message subscription for receive task %s: %w", element.GetId(), err)
	}

	// The receive task is now waiting for the message; subscribe to its boundary events (e.g. timers).
	err = engine.createBoundaryEventSubscriptions(ctx, batch, token, instance, element)
	if err != nil {
		return nil, fmt.Errorf("failed to create boundary event subscriptions for receive task %s: %w", element.GetId(), err)
	}

	return []runtime.ExecutionToken{token}, nil
}

func (engine *Engine) createReceiveTaskSubscription(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	element *bpmn20.TReceiveTask,
	currentToken runtime.ExecutionToken,
	variableHolder runtime.VariableHolder,
) (runtime.ExecutionToken, error) {
	flowElementInput := variableHolder.ExecutionScopeSnapshot()
	if err := variableHolder.EvaluateAndSetMappingsToLocalVariables(element.GetInputMapping(), engine.evaluateExpression); err != nil {
		currentToken.State = runtime.TokenStateFailed
		return currentToken, fmt.Errorf("failed to evaluate receive task input variables for %s: %w", element.GetId(), err)
	}

	err := batch.SaveFlowElementInstance(ctx, runtime.FlowElementInstance{
		Key:                currentToken.ElementInstanceKey,
		ProcessInstanceKey: instance.ProcessInstance().Key,
		ElementId:          element.GetId(),
		ElementType:        string(element.GetType()),
		CreatedAt:          time.Now(),
		ExecutionTokenKey:  currentToken.Key,
		InputVariables:     flowElementInput,
		OutputVariables:    nil,
	})
	if err != nil {
		currentToken.State = runtime.TokenStateFailed
		return currentToken, fmt.Errorf("failed to save receive task flow element instance %s: %w", element.GetId(), err)
	}

	messageDef := bpmn20.TMessageEventDefinition{MessageRef: element.MessageRef}
	correlationContext := make(map[string]interface{})
	for key, value := range instance.ProcessInstance().VariableHolder.LocalVariables() {
		correlationContext[key] = value
	}
	for key, value := range variableHolder.LocalVariables() {
		correlationContext[key] = value
	}
	correlationKey, err := engine.evaluateMessageCorrelationKey(*instance.ProcessInstance().Definition, correlationContext, messageDef)
	if err != nil {
		currentToken.State = runtime.TokenStateFailed
		return currentToken, fmt.Errorf("failed to evaluate receive task correlation key %s: %w", element.GetId(), err)
	}
	messageName, err := engine.getMessageName(*instance.ProcessInstance().Definition, messageDef)
	if err != nil {
		currentToken.State = runtime.TokenStateFailed
		return currentToken, fmt.Errorf("failed to evaluate receive task message name %s: %w", element.GetId(), err)
	}

	currentToken.State = runtime.TokenStateWaiting
	subscription := &runtime.TokenMessageSubscription{
		Token:              currentToken,
		ProcessInstanceKey: instance.ProcessInstance().Key,
		CorrelationKey:     correlationKey,
		MessageSubscriptionData: runtime.MessageSubscriptionData{
			Key:                  engine.generateKey(),
			ElementInstanceKey:   new(currentToken.ElementInstanceKey),
			ElementId:            element.GetId(),
			Name:                 messageName,
			State:                runtime.ActivityStateActive,
			ProcessDefinitionKey: instance.ProcessInstance().Definition.Key,
			CreatedAt:            time.Now(),
		},
	}
	if err = batch.SaveMessageSubscription(ctx, subscription); err != nil {
		currentToken.State = runtime.TokenStateFailed
		return currentToken, fmt.Errorf("failed to save receive task message subscription %s: %w", element.GetId(), err)
	}
	return currentToken, nil
}

func (engine *Engine) createMultiInstanceReceiveTask(
	ctx context.Context,
	batch *EngineBatch,
	instance runtime.ProcessInstance,
	element *bpmn20.TReceiveTask,
	currentToken runtime.ExecutionToken,
	variableHolder runtime.VariableHolder,
) (runtime.ActivityState, error) {
	updatedToken, err := engine.createReceiveTaskSubscription(ctx, batch, instance, element, currentToken, variableHolder)
	if err != nil {
		return runtime.ActivityStateFailed, fmt.Errorf("failed to save message subscription for multi instance receive task %s: %w", element.GetId(), err)
	}
	if err := batch.SaveToken(ctx, updatedToken); err != nil {
		return runtime.ActivityStateFailed, fmt.Errorf("failed to save token for multi instance receive task %s: %w", element.GetId(), err)
	}
	return runtime.ActivityStateActive, nil
}

func (engine *Engine) createIntermediateCatchEvent(ctx context.Context, batch *EngineBatch, instance runtime.ProcessInstance, ice *bpmn20.TIntermediateCatchEvent, currentToken runtime.ExecutionToken) ([]runtime.ExecutionToken, error) {
	switch ice.EventDefinition.(type) {
	case bpmn20.TMessageEventDefinition:
		token, err := engine.createMessageCatchEvent(ctx, batch, instance, ice.EventDefinition.(bpmn20.TMessageEventDefinition), ice, currentToken)
		return []runtime.ExecutionToken{token}, err
	case bpmn20.TTimerEventDefinition:
		token, err := engine.createTimerCatchEvent(ctx, batch, instance, ice.EventDefinition.(bpmn20.TTimerEventDefinition), ice, currentToken, true)
		return []runtime.ExecutionToken{token}, err
	case bpmn20.TLinkEventDefinition:
		variableHolder := runtime.NewVariableHolder(&instance.ProcessInstance().VariableHolder, nil)
		outputVariables, err := variableHolder.PropagateMappedOutputsOrAll(ice.Output, nil, engine.evaluateExpression)
		if err != nil {
			return nil, &ExpressionEvaluationError{
				Msg: fmt.Sprintf("Can't evaluate expression in element id=%s name=%s", ice.Id, ice.Name),
				Err: err,
			}
		}
		if err := batch.SaveProcessInstance(ctx, instance); err != nil {
			return nil, fmt.Errorf("failed to save intermediate link catch event variables for process %d: %w", instance.ProcessInstance().Key, err)
		}
		tokens, err := engine.handleElementTransition(ctx, batch, instance, ice, currentToken)
		if err != nil {
			return nil, err
		}
		if err := batch.UpdateOutputFlowElementInstance(ctx, runtime.FlowElementInstance{
			Key:                currentToken.ElementInstanceKey,
			ProcessInstanceKey: instance.ProcessInstance().GetInstanceKey(),
			ElementId:          ice.GetId(),
			ElementType:        string(ice.GetType()),
			ExecutionTokenKey:  currentToken.Key,
			OutputVariables:    outputVariables,
			CompletedAt:        new(time.Now()),
		}); err != nil {
			return nil, fmt.Errorf("failed to complete intermediate link catch event history %s: %w", ice.GetId(), err)
		}
		return tokens, nil
	default:
		return nil, fmt.Errorf("unsupported IntermediateCatchEvent definition type %T for element %q", ice.EventDefinition, ice.GetId())
	}
}

func (engine *Engine) handleEndEvent(ctx context.Context, batch *EngineBatch, instance runtime.ProcessInstance, endEvent *bpmn20.TEndEvent, currentToken runtime.ExecutionToken) ([]runtime.ExecutionToken, error) {
	updatedTokens := make([]runtime.ExecutionToken, 0)
	processPlainEvent := true
	if len(endEvent.EventDefinitions) > 0 {
		for _, endEventDefinition := range endEvent.EventDefinitions {
			switch endEventDefinition.(type) {
			case bpmn20.TTerminateEventDefinition:
				currentToken.State = runtime.TokenStateCompleted
				tokens, err := engine.handleTerminateEndEvent(ctx, batch, instance, currentToken)
				if err != nil {
					return nil, fmt.Errorf("failed to process terminateEndEvent: %w", err)
				}
				if err := engine.completeFlowElementInstance(ctx, batch, instance, endEvent, currentToken); err != nil {
					return nil, fmt.Errorf("failed to complete terminateEndEvent history %s: %w", endEvent.GetId(), err)
				}
				updatedTokens = append(updatedTokens, tokens...)
				processPlainEvent = false
			case bpmn20.TMessageEventDefinition:
				tokens, err := engine.handleMessageEndEvent(ctx, batch, instance, endEvent, currentToken)
				if err != nil {
					return nil, fmt.Errorf("failed to process messageEndEvent: %w", err)
				}
				updatedTokens = append(updatedTokens, tokens...)
				processPlainEvent = false
			case bpmn20.TErrorEventDefinition:
				tokens, err := engine.handleEndErrorEvent(ctx, batch, instance, endEvent, currentToken)
				if err != nil {
					return nil, fmt.Errorf("failed to process errorEndEvent: %w", err)
				}
				if err := engine.completeFlowElementInstance(ctx, batch, instance, endEvent, currentToken); err != nil {
					return nil, fmt.Errorf("failed to complete errorEndEvent history %s: %w", endEvent.GetId(), err)
				}
				updatedTokens = append(updatedTokens, tokens...)
				processPlainEvent = false
			default:
				return nil, fmt.Errorf("unsupported end event definition %T", endEventDefinition)
			}
		}
	}
	if processPlainEvent { // additionally processing of plain end event might make sense only for future non terminate end events
		currentToken.State = runtime.TokenStateCompleted
		err := engine.handlePlainEndEvent(ctx, batch, instance, false)
		if err != nil {
			return nil, fmt.Errorf("failed to process EndEvent: %w", err)
		}
		updatedTokens = append(updatedTokens, currentToken)

		err = batch.UpdateOutputFlowElementInstance(ctx, runtime.FlowElementInstance{
			Key:                currentToken.ElementInstanceKey,
			ProcessInstanceKey: instance.ProcessInstance().GetInstanceKey(),
			ElementId:          endEvent.GetId(),
			ElementType:        string(endEvent.GetType()),
			ExecutionTokenKey:  currentToken.Key,
			CompletedAt:        new(time.Now()),
		})
		if err != nil {
			return nil, fmt.Errorf("failed to update flow element instance for plain end event %s: %w", endEvent.GetId(), err)
		}
	}
	return updatedTokens, nil
}

func (engine *Engine) handleTerminateEndEvent(ctx context.Context, batch *EngineBatch, instance runtime.ProcessInstance, currentToken runtime.ExecutionToken) (tokens []runtime.ExecutionToken, err error) {
	tokens, err = engine.handleProcessInstanceInnerCancel(ctx, instance, batch, currentToken.Key)
	instance.ProcessInstance().State = runtime.ActivityStateCompleted
	tokens = append(tokens, currentToken)
	return tokens, nil
}

func (engine *Engine) handlePlainEndEvent(ctx context.Context, batch *EngineBatch, instance runtime.ProcessInstance, onJobCompletion bool) error {
	activeSubscriptions := false

	activeSubs, err := engine.persistence.FindProcessInstanceMessageSubscriptions(ctx, instance.ProcessInstance().Key, runtime.ActivityStateActive)
	if err != nil {
		return errors.Join(newEngineErrorf("failed to load active subscriptions"), err)
	}
	// Only TokenMessageSubscriptions can keep the process instance alive at a plain end event:
	for _, sub := range activeSubs {
		if _, isTokenMessageSubscription := sub.(*runtime.TokenMessageSubscription); isTokenMessageSubscription {
			activeSubscriptions = true
			break
		}
	}

	jobs, err := engine.persistence.FindPendingProcessInstanceJobs(ctx, instance.ProcessInstance().Key)
	if err != nil {
		return errors.Join(newEngineErrorf("failed to load pending process instance jobs for key: %d", instance.ProcessInstance().Key), err)
	}
	if onJobCompletion {
		if len(jobs) > 1 {
			activeSubscriptions = true
		}
	} else {
		if len(jobs) > 0 {
			activeSubscriptions = true
		}
	}

	tokens, err := engine.persistence.GetActiveTokensForProcessInstance(ctx, instance.ProcessInstance().Key)
	if err != nil {
		return errors.Join(newEngineErrorf("failed to load active tokens for key: %d", instance.ProcessInstance().Key), err)
	}
	if len(tokens) > 1 {
		activeSubscriptions = true
	}

	if !activeSubscriptions {
		// Check if there are any active sub-process instance whose parent execution token belongs to this process instance
		hasActiveSubProcess, err := engine.hasActiveSubProcessInstance(ctx, instance.ProcessInstance().Key)
		if err != nil {
			return errors.Join(newEngineErrorf("failed to check active sub-process instances for key: %d", instance.ProcessInstance().Key), err)
		}
		if !hasActiveSubProcess {
			// Cancel all active timers for this process instance
			if err := engine.cancelProcessInstanceTimers(ctx, batch, instance.ProcessInstance().Key); err != nil {
				return errors.Join(newEngineErrorf("failed to cancel timers for process instance key: %d", instance.ProcessInstance().Key), err)
			}

			// Cancel all active message subscriptions for this process instance
			if err := engine.terminateProcessInstanceMessageSubscriptions(ctx, batch, instance.ProcessInstance().Key); err != nil {
				return errors.Join(newEngineErrorf("failed to cancel message subscriptions for process instance key: %d", instance.ProcessInstance().Key), err)
			}

			instance.ProcessInstance().State = runtime.ActivityStateCompleted
		}
	}
	return nil
}

// hasActiveSubProcessInstance checks whether the process instance has any
// active sub-process instances whose parentProcessExecutionToken belongs to it.
// The check is not recursive because the inner child process instance will not be completed due to same reasons,
// so it's enough to make a check only for 1 level deep
func (engine *Engine) hasActiveSubProcessInstance(ctx context.Context, processInstanceKey int64) (bool, error) {
	return engine.persistence.HasActiveSubProcessInstance(ctx, processInstanceKey)
}

func (engine *Engine) handleMessageEndEvent(
	ctx context.Context, batch *EngineBatch, instance runtime.ProcessInstance,
	endEvent *bpmn20.TEndEvent, currentToken runtime.ExecutionToken,
) (tokens []runtime.ExecutionToken, err error) {
	activityResult, err := engine.createInternalTask(ctx, batch, instance, endEvent, currentToken,
		runtime.NewVariableHolder(&instance.ProcessInstance().VariableHolder, nil))
	if err != nil {
		currentToken.State = runtime.TokenStateFailed
		return []runtime.ExecutionToken{currentToken}, fmt.Errorf("failed to process MessageEndEvent %d: %w", currentToken.ElementInstanceKey, err)
	}
	switch activityResult {
	case runtime.ActivityStateActive:
		currentToken.State = runtime.TokenStateWaiting
		return []runtime.ExecutionToken{currentToken}, nil
	case runtime.ActivityStateCompleted:
		tokens, err := engine.handleElementTransition(ctx, batch, instance, endEvent, currentToken)
		if err != nil {
			return []runtime.ExecutionToken{currentToken}, fmt.Errorf("failed to process MessageEndEvent flow transition %d: %w", currentToken.ElementInstanceKey, err)
		}
		return tokens, nil
	default:
		err = fmt.Errorf("unexpected activity state '%s' when handling MessageEndEvent for currentToken.ElementInstanceKey=%d", activityResult, currentToken.ElementInstanceKey)
	}
	return nil, err
}

func (engine *Engine) handleExternalEndEventContinuation(ctx context.Context, batch *EngineBatch, instance runtime.ProcessInstance,
	endEvent *bpmn20.TEndEvent, jobToken runtime.ExecutionToken, tokens []runtime.ExecutionToken,
) (updatedTokens []runtime.ExecutionToken, err error) {
	for _, endEventDefinition := range endEvent.EventDefinitions {
		switch endEventDefinition.(type) {
		// Only TMessageEndEventDefinition is supported on job completion as we don't want to blindly handle different
		// end event definitions completions twice on continuation
		case bpmn20.TMessageEventDefinition:
			err = engine.handlePlainEndEvent(ctx, batch, instance, true)
			if err != nil {
				return nil, fmt.Errorf("failed to handle plain EndEvent: %w", err)
			}
			for i := range tokens {
				if tokens[i].Key == jobToken.Key {
					tokens[i].State = runtime.TokenStateCompleted
				}
			}
			return tokens, nil
		}
	}
	return tokens, nil
}
