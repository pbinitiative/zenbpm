package dmn

import (
	"context"
	"crypto/md5" // #nosec G501 -- MD5 is a content fingerprint for change detection, not a security primitive
	"encoding/json"
	"encoding/xml"
	"fmt"
	"maps"
	"os"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/dop251/goja"
	"github.com/hashicorp/go-hclog"
	"github.com/pbinitiative/zenbpm/pkg/dmn/model/dmn"
	"github.com/pbinitiative/zenbpm/pkg/dmn/runtime"
	otelPkg "github.com/pbinitiative/zenbpm/pkg/otel"
	"github.com/pbinitiative/zenbpm/pkg/script"
	"github.com/pbinitiative/zenbpm/pkg/script/feel"
	"github.com/pbinitiative/zenbpm/pkg/storage"
	"github.com/pbinitiative/zenbpm/pkg/storage/inmemory"
	"github.com/pbinitiative/zenbpm/pkg/xmlutil"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const dmnEngineName = "dmn-engine"

type ZenDmnEngine struct {
	persistence     storage.DecisionStorage
	feelRuntime     script.FeelRuntime
	runtimeMu       sync.Mutex
	ownsFeelRuntime bool

	// constructed is set once NewEngine has finished applying options and creating default runtimes.
	// Runtime-injecting options consult it to reject being applied to an already constructed engine,
	// which would orphan an engine-owned runtime and swap the runtime under in-flight evaluations.
	constructed bool

	tracer             trace.Tracer
	evaluationsTotal   metric.Int64Counter
	evaluationDuration metric.Float64Histogram
}

type EngineOption = func(*ZenDmnEngine)

type feelRuntimeFactory func() script.FeelRuntime

// NewEngine creates a new instance of the DMN Engine;
func NewEngine(options ...EngineOption) *ZenDmnEngine {
	return newEngine(func() script.FeelRuntime {
		return feel.NewFeelinRuntime(1, 1)
	}, options...)
}

func newEngine(newFeelRuntime feelRuntimeFactory, options ...EngineOption) *ZenDmnEngine {
	engine := ZenDmnEngine{
		persistence: inmemory.NewStorage(),
		tracer:      otel.GetTracerProvider().Tracer(dmnEngineName),
	}
	meter := otel.GetMeterProvider().Meter(dmnEngineName)
	var err error
	engine.evaluationsTotal, err = meter.Int64Counter("dmn_evaluations", metric.WithDescription("Number of DMN decision evaluations"))
	if err != nil {
		hclog.Default().Named(dmnEngineName).Error("Failed to create dmn_evaluations instrument", "err", err)
	}
	engine.evaluationDuration, err = meter.Float64Histogram("dmn_evaluation_duration",
		metric.WithUnit("ms"),
		metric.WithDescription("Duration of DMN decision evaluations, milliseconds"),
		metric.WithExplicitBucketBoundaries(otelPkg.LatencyBucketsMs()...),
	)
	if err != nil {
		hclog.Default().Named(dmnEngineName).Error("Failed to create dmn_evaluation_duration instrument", "err", err)
	}

	for _, option := range options {
		option(&engine)
	}
	if engine.feelRuntime == nil {
		engine.feelRuntime = newFeelRuntime()
		engine.ownsFeelRuntime = true
	}
	engine.constructed = true

	return &engine
}

func EngineWithStorage(persistence storage.DecisionStorage) EngineOption {
	return func(engine *ZenDmnEngine) {
		engine.persistence = persistence
	}
}

// EngineWithFeel sets the FEEL runtime used for expression evaluation. The
// supplied runtime remains owned by the caller: the engine will never stop it.
// DMN decision tables require the supplied runtime to implement
// script.DmnFeelRuntime; incomplete runtimes are rejected during deployment and
// evaluation. It must only be passed to NewEngine, where it is applied before
// any default runtime is created, so no engine-owned pool ever needs to be
// released here. Applying it to an already constructed engine panics: doing so
// would orphan the engine-owned runtime and replace the runtime underneath
// in-flight evaluations.
func EngineWithFeel(feel script.FeelRuntime) EngineOption {
	return func(engine *ZenDmnEngine) {
		engine.mustBeUnderConstruction("EngineWithFeel")
		engine.runtimeMu.Lock()
		defer engine.runtimeMu.Unlock()
		engine.feelRuntime = feel
		engine.ownsFeelRuntime = false
	}
}

// mustBeUnderConstruction panics when a construction-only option is applied to
// an engine that NewEngine has already finished building.
func (engine *ZenDmnEngine) mustBeUnderConstruction(option string) {
	if engine.constructed {
		panic(fmt.Sprintf("dmn: %s must only be passed to NewEngine; applying it to a constructed engine is not supported", option))
	}
}

func (engine *ZenDmnEngine) decisionTableFeelRuntime() (script.DmnFeelRuntime, error) {
	feelRuntime, ok := engine.feelRuntime.(script.DmnFeelRuntime)
	if !ok {
		return nil, fmt.Errorf(
			"configured FEEL runtime %T does not support DMN decision tables: it must implement UnaryTestStrict, ValidateExpression, and ValidateUnaryTest",
			engine.feelRuntime,
		)
	}
	return feelRuntime, nil
}

// Stop releases resources created and owned by the DMN engine. A runtime
// supplied through EngineWithFeel remains owned by the caller.
// Stop is safe to call multiple times and from multiple goroutines: the owned
// runtime is stopped exactly once, and every caller returns only after that
// shutdown has completed (concurrent callers block on runtimeMu until the
// first one has finished releasing the runtime).
func (engine *ZenDmnEngine) Stop() {
	engine.runtimeMu.Lock()
	defer engine.runtimeMu.Unlock()
	if !engine.ownsFeelRuntime || engine.feelRuntime == nil {
		return
	}
	engine.ownsFeelRuntime = false
	engine.feelRuntime.Stop()
}

func (engine *ZenDmnEngine) ParseDmnFromFile(filename string) (*dmn.TDefinitions, []byte, error) {
	xmlData, err := os.ReadFile(filename)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to load dmn definition from file: %v, %w", filename, err)
	}
	definition, err := engine.ParseDmnFromBytes("", xmlData)
	if err != nil {
		return nil, xmlData, err
	}
	return definition, xmlData, nil
}

func (engine *ZenDmnEngine) ParseDmnFromBytes(resourceName string, xmlData []byte) (*dmn.TDefinitions, error) {
	var definition dmn.TDefinitions
	err := xml.Unmarshal(xmlData, &definition)
	if err != nil {
		return nil, fmt.Errorf("failed to parse dmn resource definition from bytes: %v, %w", resourceName, err)
	}
	return &definition, nil
}

func (engine *ZenDmnEngine) SaveDmnResourceDefinition(
	ctx context.Context,
	definition *dmn.TDefinitions,
	xmlData []byte,
	key int64,
) (*runtime.DmnResourceDefinition, []runtime.DecisionDefinition, error) {
	md5sum := md5.Sum(xmlData) // #nosec G401 -- MD5 is a content fingerprint for change detection, not a security primitive
	dmnResourceDefinition := runtime.DmnResourceDefinition{
		Version:           1,
		Id:                definition.Id,
		Key:               key,
		Definitions:       *definition,
		DmnData:           xmlData,
		DmnChecksum:       md5sum,
		DmnDefinitionName: definition.Name,
	}
	if err := engine.Validate(ctx, &dmnResourceDefinition); err != nil {
		return nil, nil, err
	}

	decisionDefinitions := make([]runtime.DecisionDefinition, 0)
	for _, definition := range definition.Decisions {
		decisionDefinition := runtime.DecisionDefinition{
			Key:                      engine.generateKey(),
			Version:                  1,
			Id:                       definition.Id,
			VersionTag:               definition.VersionTag.Value,
			DmnResourceDefinitionId:  dmnResourceDefinition.Id,
			DmnResourceDefinitionKey: dmnResourceDefinition.Key,
		}
		decisionDefinitions = append(decisionDefinitions, decisionDefinition)
	}
	return engine.saveDmnResourceDefinition(ctx, dmnResourceDefinition, decisionDefinitions)
}

// ImportDmnResourceDefinition stores a DMN resource under the key and version
// it already has elsewhere (another partition of the same cluster), together
// with its decision definitions at the versions given per decision id. It is
// the cluster restore reconciliation path and differs from
// SaveDmnResourceDefinition on purpose: versions are copied, not assigned, so
// a historical resource never becomes the latest one. A decision missing
// from decisionVersions gets the next version, as a deployment would assign.
// A resource already stored under key is left alone.
//
// A different resource (or decision) of the same id that already holds the
// version means the version histories diverged; the import is refused with
// storage.ErrUniqueConstraint and nothing is written. The resource and its
// decision definitions are written as one batch, so a failure never leaves
// a resource behind without its decisions: a retry finds either everything
// or nothing under key.
func (engine *ZenDmnEngine) ImportDmnResourceDefinition(
	ctx context.Context,
	definition *dmn.TDefinitions,
	xmlData []byte,
	key int64,
	version int64,
	decisionVersions map[string]int64,
) (*runtime.DmnResourceDefinition, []runtime.DecisionDefinition, error) {
	if version < 1 {
		return nil, nil, fmt.Errorf("failed to import dmn resource definition %d: version must be positive, got %d", key, version)
	}
	resource := runtime.DmnResourceDefinition{
		Version:           version,
		Id:                definition.Id,
		Key:               key,
		Definitions:       *definition,
		DmnData:           xmlData,
		DmnChecksum:       md5.Sum(xmlData), // #nosec G401 -- MD5 is a content fingerprint for change detection, not a security primitive
		DmnDefinitionName: definition.Name,
	}
	if err := engine.Validate(ctx, &resource); err != nil {
		return nil, nil, err
	}
	existing, err := engine.persistence.FindDmnResourceDefinitionsById(ctx, resource.Id)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to load dmn resource definitions by id %s: %w", resource.Id, err)
	}
	for i := range existing {
		if existing[i].Key == key {
			return &existing[i], nil, nil
		}
		if existing[i].Version == version {
			return nil, nil, fmt.Errorf("dmn resource definition %d cannot be imported as version %d of %q: definition %d already holds that version: %w",
				key, version, resource.Id, existing[i].Key, storage.ErrUniqueConstraint)
		}
	}

	// every conflict is detected before anything is written
	decisions := make([]runtime.DecisionDefinition, 0, len(definition.Decisions))
	for _, decision := range definition.Decisions {
		others, err := engine.persistence.GetDecisionDefinitionsById(ctx, decision.Id)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to load decision definitions by id %s: %w", decision.Id, err)
		}
		decisionVersion, given := decisionVersions[decision.Id]
		if !given {
			decisionVersion = 1
			for i := range others {
				decisionVersion = max(decisionVersion, others[i].Version+1)
			}
		}
		for i := range others {
			if others[i].Version == decisionVersion {
				return nil, nil, fmt.Errorf("decision definition %q of dmn resource definition %d cannot be imported as version %d: decision definition %d already holds that version: %w",
					decision.Id, key, decisionVersion, others[i].Key, storage.ErrUniqueConstraint)
			}
		}
		decisions = append(decisions, runtime.DecisionDefinition{
			Key:                      engine.generateKey(),
			Version:                  decisionVersion,
			Id:                       decision.Id,
			VersionTag:               decision.VersionTag.Value,
			DmnResourceDefinitionId:  resource.Id,
			DmnResourceDefinitionKey: resource.Key,
		})
	}

	batch := engine.persistence.NewBatch()
	if err := batch.SaveDmnResourceDefinition(ctx, resource); err != nil {
		return nil, nil, fmt.Errorf("failed to save imported dmn resource definition %d: %w", key, err)
	}
	for _, decision := range decisions {
		if err := batch.SaveDecisionDefinition(ctx, decision); err != nil {
			return nil, nil, fmt.Errorf("failed to save decision definition %q of imported dmn resource definition %d: %w", decision.Id, key, err)
		}
	}
	if err := batch.Flush(ctx); err != nil {
		return nil, nil, fmt.Errorf("failed to save imported dmn resource definition %d with its decision definitions: %w", key, err)
	}
	return &resource, decisions, nil
}

func (engine *ZenDmnEngine) saveDmnResourceDefinition(
	ctx context.Context,
	dmnResourceDefinition runtime.DmnResourceDefinition,
	decisionDefinitions []runtime.DecisionDefinition,
) (*runtime.DmnResourceDefinition, []runtime.DecisionDefinition, error) {
	dmnResourceDefinitions, err := engine.persistence.FindDmnResourceDefinitionsById(ctx, dmnResourceDefinition.Id)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to saveDmnResourceDefinition dmnResourceDefinition by id %s: %w", dmnResourceDefinition.Id, err)
	}
	if len(dmnResourceDefinitions) > 0 {
		var latest = &dmnResourceDefinitions[0]
		for i := range dmnResourceDefinitions {
			if dmnResourceDefinitions[i].Key == dmnResourceDefinition.Key {
				// this very deployment, sent again after it was stored: also
				// when another version of the resource was deployed since
				return &dmnResourceDefinitions[i], nil, nil
			}
			if latest.Version < dmnResourceDefinitions[i].Version {
				latest = &dmnResourceDefinitions[i]
			}
		}

		sameContent, err := xmlutil.SameContent(
			latest.DmnChecksum[:],
			dmnResourceDefinition.DmnChecksum[:],
			latest.DmnData,
			dmnResourceDefinition.DmnData,
		)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to compare DMN content for resource %s: %w", dmnResourceDefinition.Id, err)
		}
		if sameContent {
			return latest, nil, nil
		}
		dmnResourceDefinition.Version = latest.Version + 1
	}

	resultDecisions := make([]runtime.DecisionDefinition, 0, len(decisionDefinitions))
	// the versions given out below, which the storage does not hold yet: a
	// resource may name a decision id more than once
	assignedVersions := make(map[string]int64, len(decisionDefinitions))
	for _, decisionDefinition := range decisionDefinitions {
		existingDefinitions, err := engine.persistence.GetDecisionDefinitionsById(ctx, decisionDefinition.Id)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to save decisionDefinition in dmn resource definition %s by id %s: %w", dmnResourceDefinition.Id, decisionDefinition.Id, err)
		}

		if len(existingDefinitions) > 0 {
			var latest = &existingDefinitions[0]
			for i := range existingDefinitions {
				if latest.Version < existingDefinitions[i].Version {
					latest = &existingDefinitions[i]
				}
			}
			decisionDefinition.Version = latest.Version + 1
		}
		if assigned, ok := assignedVersions[decisionDefinition.Id]; ok {
			decisionDefinition.Version = assigned + 1
		}
		assignedVersions[decisionDefinition.Id] = decisionDefinition.Version
		resultDecisions = append(resultDecisions, decisionDefinition)
	}

	// The resource and its decisions are written as one: a resource which is
	// stored says its decisions are, which is what lets a deployment that is
	// sent again (see sameContent above) be answered without writing anything.
	batch := engine.persistence.NewBatch()
	if err := batch.SaveDmnResourceDefinition(ctx, dmnResourceDefinition); err != nil {
		return nil, nil, fmt.Errorf("failed to save decisionDefinition definition by id %s: %w", dmnResourceDefinition.Id, err)
	}
	for _, decisionDefinition := range resultDecisions {
		if err := batch.SaveDecisionDefinition(ctx, decisionDefinition); err != nil {
			return nil, nil, fmt.Errorf("failed to save decisionDefinition in decisionDefinition definition %s by id %s: %w", dmnResourceDefinition.Id, decisionDefinition.Id, err)
		}
	}
	if err := batch.Flush(ctx); err != nil {
		return nil, nil, fmt.Errorf("failed to save dmn resource definition %s with its decision definitions: %w", dmnResourceDefinition.Id, err)
	}

	return &dmnResourceDefinition, resultDecisions, nil
}

func (engine *ZenDmnEngine) generateKey() int64 {
	return engine.persistence.GenerateId()
}

// TODO: improve tests
func (engine *ZenDmnEngine) FindAndEvaluateDRD(
	ctx context.Context,
	bindingType string,
	decisionId string,
	versionTag string,
	inputVariableContext map[string]interface{},
) (*EvaluatedDRDResult, error) {
	var decisionDefinition runtime.DecisionDefinition
	var dmnResourceDefinition runtime.DmnResourceDefinition
	var err error

	switch bindingType {
	case "", "latest":
		decisionPath := strings.Split(decisionId, ".")
		switch len(decisionPath) {
		case 1:
			decisionId = decisionPath[0]
			decisionDefinition, err = engine.persistence.GetLatestDecisionDefinitionById(ctx, decisionId)
			if err != nil {
				return nil, fmt.Errorf("failed to find decisionDefinition %s : %w", decisionId, err)
			}
			dmnResourceDefinition, err = engine.persistence.FindDmnResourceDefinitionByKey(ctx, decisionDefinition.DmnResourceDefinitionKey)
			if err != nil {
				return nil, fmt.Errorf("failed to find dmnResourceDefinition %s:%d contaning decisionDefinition %s : %w",
					decisionDefinition.DmnResourceDefinitionId,
					decisionDefinition.DmnResourceDefinitionKey,
					decisionDefinition.Id,
					err,
				)
			}
		case 2:
			dmnResourceDefinitionId := decisionPath[0]
			decisionId = decisionPath[1]
			decisionDefinition, err = engine.persistence.GetLatestDecisionDefinitionByIdAndDmnResourceDefinitionId(ctx, decisionId, dmnResourceDefinitionId)
			if err != nil {
				return nil, fmt.Errorf("failed to find decisionDefinition %s stored in dmnResourceDefinition %s : %w", decisionId, dmnResourceDefinitionId, err)
			}
			dmnResourceDefinition, err = engine.persistence.FindDmnResourceDefinitionByKey(ctx, decisionDefinition.DmnResourceDefinitionKey)
			if err != nil {
				return nil, fmt.Errorf("failed to find dmnResourceDefinition %s:%d containing decisionDefinition %s : %w",
					decisionDefinition.DmnResourceDefinitionId,
					decisionDefinition.DmnResourceDefinitionKey,
					decisionDefinition.Id,
					err,
				)
			}
		default:
			return nil, fmt.Errorf("failed to process decisionDefinition %s : DecisionId has wrong format", decisionPath)
		}
	case "deployment":
		//TODO: Implement binding type deployment
		return nil, fmt.Errorf("failed to process decisionDefinition %s : bindingType \"deployment\" unsupported", decisionId)
	case "versionTag":
		decisionDefinition, err = engine.persistence.GetLatestDecisionDefinitionByIdAndVersionTag(ctx, decisionId, versionTag)
		if err != nil {
			return nil, fmt.Errorf("failed to find decisionDefinition %s with versionTag %s : %w", decisionId, versionTag, err)
		}
		dmnResourceDefinition, err = engine.persistence.FindDmnResourceDefinitionByKey(ctx, decisionDefinition.DmnResourceDefinitionKey)
		if err != nil {
			return nil, fmt.Errorf("failed to find dmnResourceDefinition %s:%d containing decisionDefinition %s : %w",
				decisionDefinition.DmnResourceDefinitionId,
				decisionDefinition.DmnResourceDefinitionKey,
				decisionDefinition.Id,
				err,
			)
		}
	default:
		return nil, fmt.Errorf("failed to process Decision %s: BindingType \"%s\" unsupported", decisionId, bindingType)
	}

	result, err := engine.evaluateDRD(
		ctx,
		&dmnResourceDefinition,
		&decisionDefinition,
		inputVariableContext,
	)
	if err != nil {
		return nil, err
	}

	return result, nil
}

func (engine *ZenDmnEngine) evaluateDRD(
	ctx context.Context,
	dmnResourceDefinition *runtime.DmnResourceDefinition,
	decisionDefinition *runtime.DecisionDefinition,
	inputVariableContext map[string]interface{},
) (_ *EvaluatedDRDResult, retErr error) {
	start := time.Now()
	// stable span name keeps the tracing backend operation index bounded;
	// the decision id is carried by the zenbpm.decision.id attribute
	ctx, evalSpan := engine.tracer.Start(ctx, "dmn.evaluate-decision", trace.WithAttributes(
		attribute.String(otelPkg.AttributeDecisionID, decisionDefinition.Id),
		attribute.Int64(otelPkg.AttributeDecisionKey, decisionDefinition.Key),
		attribute.String(otelPkg.AttributeDrdID, dmnResourceDefinition.Id),
	))
	defer func() {
		outcome := "success"
		if retErr != nil {
			outcome = "error"
			evalSpan.RecordError(retErr)
			evalSpan.SetStatus(codes.Error, retErr.Error())
		}
		if engine.evaluationsTotal != nil {
			engine.evaluationsTotal.Add(ctx, 1, metric.WithAttributes(
				attribute.String("decision_id", decisionDefinition.Id),
				attribute.String("outcome", outcome),
			))
		}
		if engine.evaluationDuration != nil {
			engine.evaluationDuration.Record(ctx, float64(time.Since(start))/float64(time.Millisecond), metric.WithAttributes(
				attribute.String("decision_id", decisionDefinition.Id),
			))
		}
		evalSpan.End()
	}()

	result, dependencies, err := engine.evaluateDecision(ctx, dmnResourceDefinition, decisionDefinition.Id, inputVariableContext)
	if err != nil {
		return nil, fmt.Errorf("failed to evaluate DecisionDefinition %s in DmnResourceDefinition %s:%d: %w",
			decisionDefinition.Id,
			dmnResourceDefinition.Id,
			dmnResourceDefinition.Key,
			err)
	}

	evaluatedDecisions := append([]EvaluatedDecisionResult{result}, dependencies...)
	var decisionOutput interface{}
	for _, value := range result.DecisionOutput {
		decisionOutput = value
	}

	// TODO save here to decision_instance

	outputVariables, err := json.Marshal(decisionOutput)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal business rule output variables: %w", err)
	}
	evaluatedDecisionsJson, err := json.Marshal(evaluatedDecisions)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal business rule evaluated decisions: %w", err)
	}
	decisionInstanceKey := engine.generateKey()
	err = engine.persistence.SaveDecisionInstance(ctx, runtime.DecisionInstance{
		Key:                      decisionInstanceKey,
		DecisionId:               decisionDefinition.Id,
		CreatedAt:                time.Now(),
		OutputVariables:          string(outputVariables),
		EvaluatedDecisions:       string(evaluatedDecisionsJson),
		DmnResourceDefinitionKey: dmnResourceDefinition.Key,
		DecisionDefinitionKey:    decisionDefinition.Key,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to save business rule: %w", err)
	}

	return &EvaluatedDRDResult{
		EvaluatedDecisions:  evaluatedDecisions,
		DecisionOutput:      decisionOutput,
		DecisionInstanceKey: decisionInstanceKey,
	}, nil
}

// EvaluateDecision TODO: better error report
func (engine *ZenDmnEngine) evaluateDecision(
	ctx context.Context,
	dmnResourceDefinition *runtime.DmnResourceDefinition,
	decisionId string,
	inputVariableContext map[string]interface{},
) (EvaluatedDecisionResult, []EvaluatedDecisionResult, error) {
	foundDecision := findDecisionDefinition(dmnResourceDefinition, decisionId)
	if foundDecision == nil {
		return EvaluatedDecisionResult{}, nil, &DecisionNotFoundError{DecisionID: decisionId}
	}
	return engine.evaluateResolvedDecision(ctx, dmnResourceDefinition, foundDecision, inputVariableContext)
}

func (engine *ZenDmnEngine) evaluateResolvedDecision(
	ctx context.Context,
	dmnResourceDefinition *runtime.DmnResourceDefinition,
	foundDecision *dmn.TDecision,
	inputVariableContext map[string]interface{},
) (EvaluatedDecisionResult, []EvaluatedDecisionResult, error) {
	evaluatedDependencies := make([]EvaluatedDecisionResult, 0)

	localVariableContext := make(map[string]interface{})
	for key, value := range inputVariableContext {
		localVariableContext[key] = value
	}

	for _, requirement := range foundDecision.InformationRequirement {
		switch requirement.RequiredResource.(type) {
		case dmn.TRequiredDecision:
			requiredDecisionRef := requirement.RequiredResource.(dmn.TRequiredDecision).Href

			requiredDecisionId := strings.TrimPrefix(requiredDecisionRef, "#")
			requiredDecision := findDecisionDefinition(dmnResourceDefinition, requiredDecisionId)
			if requiredDecision == nil {
				return EvaluatedDecisionResult{}, nil, &DecisionNotFoundError{DecisionID: requiredDecisionId}
			}
			result, dependencies, err := engine.evaluateResolvedDecision(ctx, dmnResourceDefinition, requiredDecision, inputVariableContext)
			if err != nil {
				return EvaluatedDecisionResult{}, nil, err
			}
			// DecisionOutput is always keyed by the decision id, regardless of decision type.
			requiredDecisionValue := result.DecisionOutput[requiredDecision.Id]
			requiredDecisionVariableName := requiredDecisionId
			if requiredDecision.LiteralExpression != nil {
				requiredDecisionVariableName = requiredDecision.Variable.Name
			}
			localVariableContext[requiredDecisionVariableName] = requiredDecisionValue
			evaluatedDependencies = append(evaluatedDependencies, result)
			evaluatedDependencies = append(evaluatedDependencies, dependencies...)
		case dmn.TRequiredInput:
			requiredInputRef := requirement.RequiredResource.(dmn.TRequiredInput).Href

			requiredInputId := strings.TrimPrefix(requiredInputRef, "#")
			foundRequiredInput := false

			for _, input := range dmnResourceDefinition.Definitions.InputData {
				if input.Id == requiredInputId {
					foundRequiredInput = true
					requiredInputName := input.Variable.Name
					if requiredInputName == "" {
						requiredInputName = input.Name
					}
					if _, ok := inputVariableContext[requiredInputName]; !ok {
						return EvaluatedDecisionResult{}, nil, fmt.Errorf("required input missing for %s", requiredInputName)
					}
					break
				}
			}
			if !foundRequiredInput {
				return EvaluatedDecisionResult{}, nil, fmt.Errorf("required input %s not found", requiredInputId)
			}
		default:
			return EvaluatedDecisionResult{}, nil, fmt.Errorf("unsupported information requirement resource type: %T", requirement.RequiredResource)
		}
	}

	var decisionOutput map[string]interface{}
	var matchedRules []EvaluatedRule
	var evaluatedInputs []EvaluatedInput
	var err error

	// The top-level DecisionOutput is always keyed by the decision id, regardless
	// of decision type, so requiring decisions and API consumers can rely on a
	// single, uniform keying convention.
	var decisionType dmn.EvaluatedDecisionType
	if foundDecision.DecisionTable != nil {
		decisionOutput, matchedRules, evaluatedInputs, err = engine.evaluateDecisionTable(foundDecision.DecisionTable, foundDecision.Id, localVariableContext)
		if err != nil {
			return EvaluatedDecisionResult{}, nil, err
		}
		decisionType = dmn.DecisionTable
	} else if foundDecision.LiteralExpression != nil {
		literalOutput, err := engine.evaluateLiteralExpression(foundDecision.LiteralExpression, foundDecision.Variable, foundDecision.Id, localVariableContext)
		if err != nil {
			return EvaluatedDecisionResult{}, nil, err
		}
		decisionOutput = map[string]interface{}{foundDecision.Id: literalOutput[foundDecision.Variable.Name]}
		decisionType = dmn.LiteralExpression
	} else if foundDecision.Context != nil {
		decisionOutput, err = engine.evaluateContext(foundDecision.Context, foundDecision.Id, localVariableContext)
		if err != nil {
			return EvaluatedDecisionResult{}, nil, err
		}
		decisionType = dmn.Context
	} else {
		return EvaluatedDecisionResult{}, nil, fmt.Errorf("decision type unsupported on decision id %s", foundDecision.Id)
	}

	return EvaluatedDecisionResult{
		DecisionId:                foundDecision.Id,
		DecisionName:              foundDecision.Name,
		DecisionType:              string(decisionType),
		DecisionDefinitionVersion: dmnResourceDefinition.Version,
		DecisionDefinitionKey:     dmnResourceDefinition.Key,
		DmnResourceDefinitionId:   dmnResourceDefinition.Id,
		MatchedRules:              matchedRules,
		EvaluatedInputs:           evaluatedInputs,
		DecisionOutput:            decisionOutput,
	}, evaluatedDependencies, nil
}

func (engine *ZenDmnEngine) evaluateContext(decisionContext *dmn.TContext, resultVariableName string, inputVariables map[string]interface{}) (map[string]any, error) {
	outputVariableContext := make(map[string]any)
	localVariableContext := map[string]interface{}{}
	maps.Copy(localVariableContext, inputVariables)

	for i, contextEntry := range decisionContext.ContextEntries {
		var output map[string]interface{}
		var err error
		if i == len(decisionContext.ContextEntries)-1 && contextEntry.Variable == nil {
			if contextEntry.DecisionTable != nil {
				output, _, _, err = engine.evaluateDecisionTable(contextEntry.DecisionTable, resultVariableName, localVariableContext)
				if err != nil {
					return nil, err
				}
			} else if contextEntry.LiteralExpression != nil {
				output, err = engine.evaluateLiteralExpression(
					contextEntry.LiteralExpression,
					&dmn.TVariable{
						Id:      resultVariableName,
						Name:    resultVariableName,
						TypeRef: "",
					},
					resultVariableName,
					localVariableContext)
				if err != nil {
					return nil, err
				}
			} else if contextEntry.Context != nil {
				output, err = engine.evaluateContext(contextEntry.Context, resultVariableName, localVariableContext)
				if err != nil {
					return nil, err
				}
			}
			return output, nil
		} else {
			if contextEntry.DecisionTable != nil {
				output, _, _, err = engine.evaluateDecisionTable(contextEntry.DecisionTable, contextEntry.Variable.Name, localVariableContext)
				if err != nil {
					return nil, err
				}
			} else if contextEntry.LiteralExpression != nil {
				output, err = engine.evaluateLiteralExpression(contextEntry.LiteralExpression, contextEntry.Variable, contextEntry.Variable.Name, localVariableContext)
				if err != nil {
					return nil, err
				}
			} else if contextEntry.Context != nil {
				output, err = engine.evaluateContext(contextEntry.Context, contextEntry.Variable.Name, localVariableContext)
				if err != nil {
					return nil, err
				}
			}
		}

		for key, outputVariable := range output {
			localVariableContext[key] = outputVariable
			outputVariableContext[key] = outputVariable
		}
	}

	resultVariable := make(map[string]any)
	resultVariable[resultVariableName] = outputVariableContext
	return resultVariable, nil
}

var stringLiteralRegex = regexp.MustCompile(`"([^"\\]|\\.)*"`)

func normalizeFeelStringLiteral(expr string) string {
	replacer := strings.NewReplacer("\r\n", "\\n", "\r", "\\n", "\n", "\\n")
	return stringLiteralRegex.ReplaceAllStringFunc(expr, func(match string) string {
		return replacer.Replace(match)
	})
}

func (engine *ZenDmnEngine) evaluateLiteralExpression(literalExpression *dmn.TLiteralExpression, variable *dmn.TVariable, decisionId string, localVariableContext map[string]interface{}) (map[string]any, error) {
	if variable == nil {
		return nil, fmt.Errorf("literal expression decision %s has no result variable", decisionId)
	}

	var resultValue any
	var err error
	switch literalExpression.ExpressionLanguage {
	case "feel", "":
		original := literalExpression.Text.Text
		expr := normalizeFeelStringLiteral(original)
		resultValue, err = engine.feelRuntime.Evaluate(expr, localVariableContext)
		if err != nil {
			if expr != original {
				return nil, fmt.Errorf("failed to evaluate expression \"%s\" (normalized: \"%s\") with variables %s: %w", original, expr, localVariableContext, err)
			}
			return nil, fmt.Errorf("failed to evaluate expression \"%s\" with variables %s: %w", original, localVariableContext, err)
		}
		if err, ok := resultValue.(goja.Exception); ok {
			return nil, fmt.Errorf("%s", err.String())
		}
	default:
		return nil, fmt.Errorf("unsupported literal expression language %s on decision with Id %s", literalExpression.ExpressionLanguage, decisionId)
	}

	var resultVariable = make(map[string]any)
	switch variable.TypeRef {
	case "":
		resultVariable[variable.Name] = resultValue
	case "string":
		if str, ok := resultValue.(string); ok {
			resultVariable[variable.Name] = str
		} else {
			return nil, fmt.Errorf("literal expression result value %x cannot be cast to %s on decision with Id %s", resultValue, variable.TypeRef, decisionId)
		}
	case "boolean":
		switch resultValue.(type) {
		case bool:
			resultVariable[variable.Name] = resultValue.(bool)
		case nil:
			resultVariable[variable.Name] = nil
		default:
			return nil, fmt.Errorf("literal expression result value %x cannot be cast to %s on decision with Id %s", resultValue, variable.TypeRef, decisionId)
		}
	case "integer":
		if str, ok := resultValue.(int); ok {
			resultVariable[variable.Name] = str
		} else {
			return nil, fmt.Errorf("literal expression result value %x cannot be cast to %s on decision with Id %s", resultValue, variable.TypeRef, decisionId)
		}
	case "long":
		if str, ok := resultValue.(int64); ok {
			resultVariable[variable.Name] = str
		} else {
			return nil, fmt.Errorf("literal expression result value %x cannot be cast to %s on decision with Id %s", resultValue, variable.TypeRef, decisionId)
		}
	case "double":
		if str, ok := resultValue.(float64); ok {
			resultVariable[variable.Name] = str
		} else {
			return nil, fmt.Errorf("literal expression result value %x cannot be cast to %s on decision with Id %s", resultValue, variable.TypeRef, decisionId)
		}
	case "date":
		//TODO: this is just placeholder
		if str, ok := resultValue.(time.Time); ok {
			resultVariable[variable.Name] = str
		} else {
			return nil, fmt.Errorf("literal expression result value %x cannot be cast to %s on decision with Id %s", resultValue, variable.TypeRef, decisionId)
		}
	case "number":
		switch resultValue.(type) {
		case float64:
			resultVariable[variable.Name] = resultValue.(float64)
		case int64:
			resultVariable[variable.Name] = resultValue.(int64)
		case nil:
			resultVariable[variable.Name] = nil
		default:
			return nil, fmt.Errorf("literal expression result value %x cannot be cast to %s on decision with Id %s", resultValue, variable.TypeRef, decisionId)
		}
	default:
		resultVariable[variable.Name] = resultValue
	}

	return resultVariable, nil
}

func (engine *ZenDmnEngine) evaluateDecisionTable(decisionTable *dmn.TDecisionTable, decisionId string, localVariableContext map[string]interface{}) (map[string]interface{}, []EvaluatedRule, []EvaluatedInput, error) {
	feelRuntime, err := engine.decisionTableFeelRuntime()
	if err != nil {
		return nil, nil, nil, err
	}

	//TODO: move to parsing checks
	if len(decisionTable.Outputs) > 1 && !isUnique(decisionTable.Outputs) {
		return nil, nil, nil, fmt.Errorf("decision table contains more than one output and all of them have to have unique names, decision id %s", decisionId)
	}

	evaluatedInputs := make([]EvaluatedInput, len(decisionTable.Inputs))
	for i, input := range decisionTable.Inputs {
		originalInputExpr := input.InputExpression.Text
		normalizedInputExpr := normalizeFeelStringLiteral(originalInputExpr)
		value, err := feelRuntime.Evaluate(normalizedInputExpr, localVariableContext)
		if err != nil {
			if normalizedInputExpr != originalInputExpr {
				return nil, nil, nil, fmt.Errorf("error while evaluating expression \"%s\" (normalized: \"%s\") with variables %s: %v", originalInputExpr, normalizedInputExpr, localVariableContext, err)
			}
			return nil, nil, nil, fmt.Errorf("error while evaluating expression \"%s\" with variables %s: %v", originalInputExpr, localVariableContext, err)
		}
		evaluatedInputs[i] = EvaluatedInput{
			InputId:         input.Id,
			InputName:       input.Label,
			InputExpression: input.InputExpression.Text,
			InputValue:      value,
		}
	}

	matchedRules := make([]EvaluatedRule, 0)

	//this map is edited each cycle dont use it after this for loop
	cellMatchVariables := map[string]interface{}{}
	maps.Copy(cellMatchVariables, localVariableContext)
	for ruleIndex, rule := range decisionTable.Rules {
		allColumnsMatch := true
		for i, inputEntry := range rule.InputEntry {
			cellMatchVariables["?"] = evaluatedInputs[i].InputValue
			expression := normalizeUnaryTestExpression(inputEntry.Text)
			match, err := feelRuntime.UnaryTestStrict(expression, cellMatchVariables)
			if err != nil {
				return nil, nil, nil, fmt.Errorf("error while evaluating cell match:  \"%s\" %s ,%v", expression, cellMatchVariables, err)
			}
			if !match {
				allColumnsMatch = false
				break
			}
		}

		if allColumnsMatch {
			evaluatedOutputs := make([]EvaluatedOutput, len(decisionTable.Outputs))
			for i, output := range decisionTable.Outputs {
				originalOutputExpr := rule.OutputEntry[i].Text
				normalizedOutputExpr := normalizeFeelStringLiteral(originalOutputExpr)
				value, err := feelRuntime.Evaluate(normalizedOutputExpr, localVariableContext)
				if err != nil {
					if normalizedOutputExpr != originalOutputExpr {
						return nil, nil, nil, fmt.Errorf("error while evaluating output \"%s\" (normalized: \"%s\") with variables %s: %v", originalOutputExpr, normalizedOutputExpr, localVariableContext, err)
					}
					return nil, nil, nil, fmt.Errorf("error while evaluating output \"%s\" with variables %s: %v", originalOutputExpr, localVariableContext, err)
				}

				evaluatedOutputs[i] = EvaluatedOutput{
					OutputId:       output.Id,
					OutputName:     output.Name,
					OutputJsonName: output.Name,
					OutputValue:    value,
				}
			}
			matchedRules = append(matchedRules, EvaluatedRule{
				RuleId:           rule.Id,
				RuleIndex:        ruleIndex + 1,
				EvaluatedOutputs: evaluatedOutputs,
			})
			if decisionTable.HitPolicy == dmn.HitPolicyFirst {
				break
			}
		}
	}

	hitPolicyOutput, err := EvaluateHitPolicyOutput(decisionTable, decisionId, decisionTable.HitPolicy, decisionTable.HitPolicyAggregation, matchedRules)
	if err != nil {
		return nil, nil, nil, err
	}
	return hitPolicyOutput, matchedRules, evaluatedInputs, nil
}

func isUnique(list []dmn.TOutput) bool {
	seen := make(map[string]bool)

	for _, s := range list {
		if seen[s.Name] {
			// duplicate found
			return false
		}
		seen[s.Name] = true
	}
	return true
}
