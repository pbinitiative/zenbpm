// Package rest exposes the public REST API of a ZenBPM node, including the
// OpenAPI-generated endpoints, Prometheus metrics and health probes.
package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/pbinitiative/zenbpm/internal/buildinfo"
	"github.com/pbinitiative/zenbpm/internal/cluster"
	"github.com/pbinitiative/zenbpm/internal/cluster/proto"
	"github.com/pbinitiative/zenbpm/internal/cluster/server"
	"github.com/pbinitiative/zenbpm/internal/cluster/types"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/internal/config"
	"github.com/pbinitiative/zenbpm/internal/errortracking"
	"github.com/pbinitiative/zenbpm/internal/log"
	"github.com/pbinitiative/zenbpm/internal/rest/middleware"
	"github.com/pbinitiative/zenbpm/internal/rest/public"
	"github.com/pbinitiative/zenbpm/internal/safego"
	"github.com/pbinitiative/zenbpm/internal/sql"
	"github.com/pbinitiative/zenbpm/pkg/bpmn"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/model/extensions"
	"github.com/pbinitiative/zenbpm/pkg/bpmn/runtime"
	"github.com/pbinitiative/zenbpm/pkg/dmn"
	"github.com/pbinitiative/zenbpm/pkg/ptr"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/senseyeio/duration"
)

const (
	PaginationDefaultPage int32 = 1
	PaginationDefaultSize int32 = 10
)

// optionalString returns nil for an empty optional string, so it is omitted from JSON responses.
func optionalString(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

type Server struct {
	sync.RWMutex
	node      *cluster.ZenNode
	addr      string
	server    *http.Server
	buildInfo buildinfo.Info
}

// TODO: do we use non strict interface to implement std lib interface directly and use http.Request to reconstruct calls for proxying?
var _ public.StrictServerInterface = (*Server)(nil)

// NewServer creates the public HTTP server with the supplied build metadata.
func NewServer(node *cluster.ZenNode, conf config.Config, buildInfo buildinfo.Info) *Server {
	r := chi.NewRouter()
	s := Server{
		node:      node,
		addr:      conf.HttpServer.Addr,
		buildInfo: buildInfo,
		server: &http.Server{
			ReadHeaderTimeout: 3 * time.Second,
			Handler:           r,
			Addr:              conf.HttpServer.Addr,
		},
	}
	restLogger := slog.Default().With(slog.String("logger", "rest"))
	// Body capture is a separate opt-in from LogMode: when enabled, bodies are
	// logged for whatever LogMode logs (including failed requests in "errors"
	// mode). It stays off by default because capturing buffers every
	// request/response body in memory even when it never gets logged.
	r.Use(chimiddleware.RequestID)
	// The body limit has to precede the logger: with body capture enabled the
	// logger tees every request body into memory, so the cap must already be
	// in place by the time it wraps r.Body. Oversized requests are rejected
	// downstream (OpenAPIValidator) so the 413 still gets logged.
	// Only cluster restore is exempt from the normal request cap. It handles the
	// uploaded tar as a stream and validates its archive metadata and checksums.
	r.Use(middleware.RequestBodyLimitExcept(conf.HttpServer.MaxRequestBodyBytes, "/system/v1/cluster/restore"))
	r.Use(middleware.Logger(restLogger, &middleware.LoggingOpts{
		Mode:            middleware.LogMode(conf.HttpServer.LogMode),
		WithReferer:     true,
		WithUserAgent:   true,
		LogRequestBody:  conf.HttpServer.LogBody,
		LogResponseBody: conf.HttpServer.LogBody,
		IgnorePaths:     []string{"/system/metrics", "/system/v1/cluster/backup", "/system/v1/cluster/restore"},
	}))
	r.Use(errortracking.HTTPContext)
	r.Use(middleware.Recovery())
	r.Use(middleware.Cors())
	r.Use(middleware.Opentelemetry(conf))
	r.Use(middleware.StripEmptyQueryParams())
	r.Route("/v1", func(r chi.Router) {
		// validate incoming requests against the embedded OpenAPI spec
		spec, err := public.GetSpec()
		if err != nil {
			// the spec is embedded at compile time by oapi-codegen; failing to
			// load it is a programming error that must be caught at startup.
			panic(fmt.Errorf("failed to load embedded OpenAPI spec: %w", err))
		}
		r.Use(middleware.OpenAPIValidator(spec, "/v1"))
		// mount generated handler from open-api
		h := public.Handler(public.NewStrictHandlerWithOptions(&s, nil, public.StrictHTTPServerOptions{
			RequestErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
				writeError(w, r, http.StatusBadRequest, public.Error{
					Message: err.Error(),
					Code:    "BAD_REQUEST",
				})
			},
			ResponseErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
				// The generated handler can surface different internal errors here, so
				// leave the code empty and retain GlitchTip's default grouping.
				errortracking.CaptureUnexpected(r.Context(), "", err)
				writeError(w, r, http.StatusInternalServerError, public.Error{
					Message: err.Error(),
					Code:    "ERROR",
				})
			},
		}))
		r.Mount("/", h)
	})
	// register system endpoints
	// Convention: /v1/** is the business API documented in openapi/api.yaml;
	// /system is the operational plane — unversioned probes directly under
	// /system (stable for k8s probes and Prometheus), versioned operational
	// APIs with payload contracts under /system/v1/....
	r.Route("/system", func(r chi.Router) {
		r.Get("/v1/cluster/backup", s.handleClusterBackup)
		r.Post("/v1/cluster/restore", s.handleClusterRestore)
		r.Get("/v1/cluster/restore/operations", s.handleRestoreOperations)
		r.Get("/v1/cluster/restore/operations/{operationId}", s.handleRestoreOperation)
		r.Post("/v1/cluster/restore/operations/{operationId}/abort", s.handleAbortRestoreOperation)
		r.Post("/v1/timers/advance", s.handleAdvanceTimers)
		r.Get("/metrics", promhttp.Handler().ServeHTTP)
		// verbose diagnostic endpoint. Deliberately keeps the legacy contract
		// (raw cluster state, always 200) for existing consumers; readiness
		// semantics live exclusively on /system/health/ready below.
		r.Get("/status", func(w http.ResponseWriter, _ *http.Request) {
			healthy, reasons := node.Health()
			body, err := json.MarshalIndent(newSystemStatusResponse(s.buildInfo, node.GetStatus(), healthy, reasons), "", " ")
			if err != nil {
				restLogger.Error("failed to marshal status", "error", err)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			if _, err := w.Write(body); err != nil {
				restLogger.Error("failed to write status", "error", err)
				return
			}
		})
		// liveness probe: reports only that the process is up. It deliberately does not check raft state
		// so that a leaderless node is not restarted in a loop by an orchestrator.
		r.Get("/health/live", func(w http.ResponseWriter, _ *http.Request) {
			writeHealthResponse(w, restLogger, true, nil)
		})
		// readiness probe: 503 until the cluster has a leader, this node is
		// registered and all partitions owned by this node are initialized.
		r.Get("/health/ready", func(w http.ResponseWriter, _ *http.Request) {
			healthy, reasons := node.Health()
			writeHealthResponse(w, restLogger, healthy, reasons)
		})
	})
	return &s
}

// writeHealthResponse writes a minimal health payload with 200/503 semantics
// usable by kubernetes probes and load balancers.
func writeHealthResponse(w http.ResponseWriter, logger *slog.Logger, healthy bool, reasons []string) {
	if reasons == nil {
		reasons = []string{}
	}
	resp := struct {
		Status  string   `json:"status"`
		Reasons []string `json:"reasons"`
	}{
		Status:  "UP",
		Reasons: reasons,
	}
	code := http.StatusOK
	if !healthy {
		resp.Status = "DOWN"
		code = http.StatusServiceUnavailable
	}
	body, err := json.Marshal(resp)
	if err != nil {
		logger.Error("failed to marshal health response", "error", err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if _, err := w.Write(body); err != nil {
		logger.Error("failed to write health response", "error", err)
	}
}

func (s *Server) Start() net.Listener {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		log.Error("failed to listen: %v", err)
		return nil
	}
	log.Info("ZenBpm REST server listening on %s", s.addr)
	safego.Go("rest-server-serve", safego.DefaultLogger, func() {
		if err := s.server.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Error("Error starting server: %s", err)
		}
	})
	return listener
}

func (s *Server) Stop(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := s.server.Shutdown(ctx)
	if err != nil {
		log.Error("Error stopping server: %s", err)
	}
}

func (s *Server) TestStartPprofServer(ctx context.Context, request public.TestStartPprofServerRequestObject) (public.TestStartPprofServerResponseObject, error) {

	err := s.node.StartPprofServer(ctx, request.NodeId)
	if err != nil {
		return public.TestStartPprofServer500JSONResponse(
			trackInternalServerErrorResponse(ctx, err, public.Error{
				Code:    "TODO",
				Message: err.Error(),
			}),
		), nil
	}
	return public.TestStartPprofServer200Response{}, nil
}

func (s *Server) TestStopPprofServer(ctx context.Context, request public.TestStopPprofServerRequestObject) (public.TestStopPprofServerResponseObject, error) {
	err := s.node.StopPprofServer(ctx, request.NodeId)
	if err != nil {
		return public.TestStopPprofServer500JSONResponse(
			trackInternalServerErrorResponse(ctx, err, public.Error{
				Code:    "TODO",
				Message: err.Error(),
			}),
		), nil
	}
	return public.TestStopPprofServer200Response{}, nil
}

func (s *Server) GetDmnResourceDefinitions(ctx context.Context, request public.GetDmnResourceDefinitionsRequestObject) (public.GetDmnResourceDefinitionsResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)
	var sortByDbColumn *string
	if request.Params.SortBy != nil {
		s := string(*request.Params.SortBy)
		sortByDbColumn = &s
	}
	if request.Params.SortOrder == nil {
		request.Params.SortOrder = new(public.GetDmnResourceDefinitionsParamsSortOrderDesc)
	}
	sortByOrder := sql.SortString(request.Params.SortOrder, sortByDbColumn)

	dmnResourceDefinitionsPage, err := s.node.GetDmnResourceDefinitions(ctx, &proto.GetDmnResourceDefinitionsRequest{
		Page:                    request.Params.Page,
		Size:                    request.Params.Size,
		DmnDefinitionName:       request.Params.DmnDefinitionName,
		Search:                  request.Params.Search,
		OnlyLatest:              request.Params.OnlyLatest,
		DmnResourceDefinitionId: request.Params.DmnResourceDefinitionId,
		SortByOrder:             (*string)(sortByOrder),
	})
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetDmnResourceDefinitions502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetDmnResourceDefinitions503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetDmnResourceDefinitions500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetDmnResourceDefinitions500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	items := make([]public.DmnResourceDefinitionSimple, 0)
	result := public.DmnResourceDefinitionsPage{
		Items: items,
	}
	for _, p := range dmnResourceDefinitionsPage.Items {
		dmnResourceDefinitionSimple := public.DmnResourceDefinitionSimple{
			Key:                     p.GetKey(),
			Version:                 int(p.GetVersion()),
			DmnResourceDefinitionId: p.GetDmnResourceDefinitionId(),
			DmnDefinitionName:       *p.DmnDefinitionName,
		}
		items = append(items, dmnResourceDefinitionSimple)
	}

	result.Items = items
	result.Count = len(items)
	result.Page = int(*request.Params.Page)
	result.Size = int(*request.Params.Size)
	result.TotalCount = int(*dmnResourceDefinitionsPage.TotalCount)

	return public.GetDmnResourceDefinitions200JSONResponse(result), nil
}

func (s *Server) GetDmnResourceDefinition(ctx context.Context, request public.GetDmnResourceDefinitionRequestObject) (public.GetDmnResourceDefinitionResponseObject, error) {
	definition, err := s.node.GetDmnResourceDefinition(ctx, request.DmnResourceDefinitionKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.NotFoundCode:
				return public.GetDmnResourceDefinition404JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetDmnResourceDefinition503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetDmnResourceDefinition500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetDmnResourceDefinition500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	return public.GetDmnResourceDefinition200JSONResponse{
		DmnResourceDefinitionSimple: public.DmnResourceDefinitionSimple{
			DmnResourceDefinitionId: definition.GetDmnResourceDefinitionId(),
			DmnDefinitionName:       definition.GetDmnDefinitionName(),
			Key:                     definition.GetKey(),
			Version:                 int(definition.GetVersion()),
		},
		DmnData: new(string(definition.GetDefinition())),
	}, nil
}

func (s *Server) CreateDmnResourceDefinition(ctx context.Context, request public.CreateDmnResourceDefinitionRequestObject) (public.CreateDmnResourceDefinitionResponseObject, error) {
	data, err := io.ReadAll(request.Body)
	if err != nil {
		return public.CreateDmnResourceDefinition400JSONResponse(
			zenerr.BadRequest(fmt.Errorf("failed to read the request body: %w", err)).ToApiError(),
		), nil
	}
	key, alreadyExisted, err := s.node.DeployDmnResourceDefinitionToAllPartitions(ctx, data)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.BadRequestCode:
				return public.CreateDmnResourceDefinition400JSONResponse(zerr.ToApiError()), nil
			case zenerr.ClusterErrorCode:
				return public.CreateDmnResourceDefinition502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.CreateDmnResourceDefinition503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.CreateDmnResourceDefinition500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.CreateDmnResourceDefinition500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	if alreadyExisted {
		return public.CreateDmnResourceDefinition200JSONResponse{
			DmnResourceDefinitionKey: key,
		}, nil
	}
	return public.CreateDmnResourceDefinition201JSONResponse{
		DmnResourceDefinitionKey: key,
	}, nil
}

func (s *Server) EvaluateDecision(ctx context.Context, request public.EvaluateDecisionRequestObject) (public.EvaluateDecisionResponseObject, error) {
	if request.Body.BindingType == public.EvaluateDecisionJSONBodyBindingTypeDeployment {
		return public.EvaluateDecision400JSONResponse(
			zenerr.BadRequest(fmt.Errorf("bindingType 'deployment' is not supported")).ToApiError(),
		), nil
	}

	var decision = request.DecisionId
	if request.Body.DmnResourceDefinitionId != nil && request.Body.BindingType == public.EvaluateDecisionJSONBodyBindingTypeLatest {
		decision = *request.Body.DmnResourceDefinitionId + "." + request.DecisionId
	}

	result, err := s.node.EvaluateDecision(
		ctx,
		string(request.Body.BindingType),
		decision,
		ptr.Deref(request.Body.VersionTag, ""),
		ptr.Deref(request.Body.Variables, make(map[string]interface{})),
	)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.EvaluateDecision502JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.EvaluateDecision404JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.EvaluateDecision400JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.EvaluateDecision503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.EvaluateDecision500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.EvaluateDecision500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	evaluatedResult, err := toEvaluatedDRDResult(result)
	if err != nil {
		return public.EvaluateDecision500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	return public.EvaluateDecision200JSONResponse(evaluatedResult), nil
}

func toEvaluatedDRDResult(result *proto.EvaluatedDRDResult) (public.EvaluatedDRDResult, error) {
	var decisionOutput any
	err := json.Unmarshal(result.GetDecisionOutput(), &decisionOutput)
	if err != nil {
		return public.EvaluatedDRDResult{}, err
	}

	evaluatedDecisions := make([]public.EvaluatedDecisionResult, 0, len(result.GetEvaluatedDecisions()))
	for _, evaluatedDecision := range result.GetEvaluatedDecisions() {

		matchedRules := make([]public.EvaluatedDecisionRule, 0, len(evaluatedDecision.GetMatchedRules()))
		for _, matchedRule := range evaluatedDecision.GetMatchedRules() {

			evaluatedOutputs := make([]public.EvaluatedDecisionOutput, 0, len(matchedRule.GetEvaluatedOutputs()))
			for _, evaluatedOutput := range matchedRule.GetEvaluatedOutputs() {
				resultEvaluatedOutput := public.EvaluatedDecisionOutput{
					OutputId:    evaluatedOutput.GetOutputId(),
					OutputName:  evaluatedOutput.GetOutputName(),
					OutputValue: make(map[string]any),
				}
				err = json.Unmarshal(evaluatedOutput.GetOutputValue(), &resultEvaluatedOutput.OutputValue)
				if err != nil {
					return public.EvaluatedDRDResult{}, err
				}
				evaluatedOutputs = append(evaluatedOutputs, resultEvaluatedOutput)
			}

			resultMatchedRule := public.EvaluatedDecisionRule{
				RuleId:           matchedRule.GetRuleId(),
				RuleIndex:        int(matchedRule.GetRuleIndex()),
				EvaluatedOutputs: evaluatedOutputs,
			}
			matchedRules = append(matchedRules, resultMatchedRule)
		}

		resultDecisionOutput, err := toDecisionOutput(evaluatedDecision)
		if err != nil {
			return public.EvaluatedDRDResult{}, err
		}

		evaluatedInputs := make([]public.EvaluatedDecisionInput, 0, len(evaluatedDecision.GetEvaluatedInputs()))
		for _, evaluatedInput := range evaluatedDecision.GetEvaluatedInputs() {
			resultEvaluatedInput := public.EvaluatedDecisionInput{
				InputId:         evaluatedInput.GetInputId(),
				InputName:       evaluatedInput.GetInputName(),
				InputExpression: evaluatedInput.GetInputExpression(),
			}
			err = json.Unmarshal(evaluatedInput.GetInputValue(), &resultEvaluatedInput.InputValue)
			if err != nil {
				return public.EvaluatedDRDResult{}, err
			}
			evaluatedInputs = append(evaluatedInputs, resultEvaluatedInput)
		}

		evaluatedDecisions = append(evaluatedDecisions, public.EvaluatedDecisionResult{
			DecisionId:                evaluatedDecision.GetDecisionId(),
			DecisionName:              evaluatedDecision.GetDecisionName(),
			DecisionType:              evaluatedDecision.GetDecisionType(),
			DecisionDefinitionVersion: int(evaluatedDecision.GetDmnResourceDefinitionVersion()),
			DmnResourceDefinitionKey:  evaluatedDecision.GetDmnResourceDefinitionKey(),
			DmnResourceDefinitionId:   evaluatedDecision.GetDmnResourceDefinitionId(),
			MatchedRules:              matchedRules,
			DecisionOutput:            resultDecisionOutput,
			EvaluatedInputs:           evaluatedInputs,
		})
	}

	return public.EvaluatedDRDResult{
		DecisionInstanceKey: result.GetDecisionInstanceKey(),
		DecisionOutput:      decisionOutput,
		EvaluatedDecisions:  evaluatedDecisions,
	}, nil
}

// toDecisionOutput takes the output out from under the decision id, which is how a partition sends it.
// A null in place of the keyed output is a decision that produced none. An output without the id is an error.
func toDecisionOutput(evaluatedDecision *proto.EvaluatedDecisionResult) (any, error) {
	var keyedOutput map[string]any
	err := json.Unmarshal(evaluatedDecision.GetDecisionOutput(), &keyedOutput)
	if err != nil {
		return nil, fmt.Errorf("failed to read the output of decision %s: %w", evaluatedDecision.GetDecisionId(), err)
	}
	decisionOutput, ok := keyedOutput[evaluatedDecision.GetDecisionId()]
	if !ok && keyedOutput != nil {
		return nil, fmt.Errorf("the output of decision %s is not keyed by its id", evaluatedDecision.GetDecisionId())
	}
	return decisionOutput, nil
}

func (s *Server) GetDecisionInstances(ctx context.Context, request public.GetDecisionInstancesRequestObject) (public.GetDecisionInstancesResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)

	var evaluatedFrom, evaluatedTo *int64
	if request.Params.EvaluatedFrom != nil {
		evaluatedFrom = new(request.Params.EvaluatedFrom.UnixMilli())
	}
	if request.Params.EvaluatedTo != nil {
		evaluatedTo = new(request.Params.EvaluatedTo.UnixMilli())
	}
	var sortByColumn *string
	if request.Params.SortBy != nil {
		s := string(*request.Params.SortBy)
		sortByColumn = &s
	}
	if request.Params.SortOrder == nil {
		request.Params.SortOrder = new(public.GetDecisionInstancesParamsSortOrderDesc)
	}
	sortByOrder := sql.SortString(request.Params.SortOrder, sortByColumn)

	partitionedInstances, err := s.node.GetDecisionInstances(
		ctx,
		&proto.GetDecisionInstancesRequest{
			Page:                     request.Params.Page,
			Size:                     request.Params.Size,
			DmnResourceDefinitionKey: request.Params.DmnResourceDefinitionKey,
			DmnResourceDefinitionId:  request.Params.DmnResourceDefinitionId,
			ProcessInstanceKey:       request.Params.ProcessInstanceKey,
			EvaluatedFrom:            evaluatedFrom,
			EvaluatedTo:              evaluatedTo,
			SortByOrder:              (*string)(sortByOrder),
		},
	)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetDecisionInstances502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetDecisionInstances503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetDecisionInstances500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetDecisionInstances500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	decisionInstancesPage := public.GetDecisionInstances200JSONResponse{
		Partitions: make([]public.PartitionDecisionInstances, len(partitionedInstances)),
		PartitionedPageMetadata: public.PartitionedPageMetadata{
			Page: int(*request.Params.Page),
			Size: int(*request.Params.Size),
		},
	}

	count := 0
	totalCount := 0
	for i, partitionInstances := range partitionedInstances {
		decisionInstancesPage.Partitions[i] = public.PartitionDecisionInstances{
			Items:      make([]public.DecisionInstanceSummary, len(partitionInstances.GetDecisionInstances())),
			Partition:  int(partitionInstances.GetPartitionId()),
			TotalCount: int(partitionInstances.GetTotalCount()),
		}
		count += len(partitionInstances.GetDecisionInstances())
		totalCount += int(partitionInstances.GetTotalCount())
		for k, instance := range partitionInstances.GetDecisionInstances() {
			decisionInstancesPage.Partitions[i].Items[k] = public.DecisionInstanceSummary{
				Key:                      instance.GetKey(),
				DmnResourceDefinitionKey: instance.GetDmnResourceDefinitionKey(),
				EvaluatedAt:              time.UnixMilli(instance.GetEvaluatedAt()),
				ProcessInstanceKey:       instance.ProcessInstanceKey,
				FlowElementInstanceKey:   instance.FlowElementInstanceKey,
			}
		}
	}
	decisionInstancesPage.Count = count
	decisionInstancesPage.TotalCount = totalCount
	return decisionInstancesPage, nil
}

func (s *Server) GetDecisionInstance(ctx context.Context, request public.GetDecisionInstanceRequestObject) (public.GetDecisionInstanceResponseObject, error) {
	instance, err := s.node.GetDecisionInstance(ctx, request.DecisionInstanceKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetDecisionInstance502JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.GetDecisionInstance404JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetDecisionInstance503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetDecisionInstance500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetDecisionInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	var evaluatedDecisions []dmn.EvaluatedDecisionResult
	if instance.EvaluatedDecisions != nil {
		err = json.Unmarshal([]byte(*instance.EvaluatedDecisions), &evaluatedDecisions)
		if err != nil {
			return public.GetDecisionInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
		}
	}
	var decisionOutput *json.RawMessage
	if instance.DecisionOutput != nil {
		raw := json.RawMessage(*instance.DecisionOutput)
		decisionOutput = &raw
	}

	evaluatedDecisionsResponse := getEvaluatedDecisionsResponse(evaluatedDecisions)
	return &public.GetDecisionInstance200JSONResponse{
		Key:                      instance.GetKey(),
		ProcessInstanceKey:       instance.ProcessInstanceKey,
		DmnResourceDefinitionKey: *instance.DmnResourceDefinitionKey,
		EvaluatedAt:              time.UnixMilli(instance.GetEvaluatedAt()),
		EvaluatedDecisions:       evaluatedDecisionsResponse,
		DecisionOutput:           decisionOutput,
		FlowElementInstanceKey:   instance.FlowElementInstanceKey,
	}, nil
}

func (s *Server) CreateProcessDefinition(ctx context.Context, request public.CreateProcessDefinitionRequestObject) (public.CreateProcessDefinitionResponseObject, error) {
	data, err := io.ReadAll(request.Body)
	if err != nil {
		return public.CreateProcessDefinition400JSONResponse(
			zenerr.BadRequest(fmt.Errorf("failed to read the request body: %w", err)).ToApiError(),
		), nil
	}

	// A raw binary request has no multipart filename; retain a stable resource name.
	const resourceName = "process.bpmn"

	processDefinitionKey, alreadyExisted, err := s.node.DeployProcessDefinitionToAllPartitions(ctx, data, resourceName)
	if err != nil {
		return createProcessDefinitionErrorResponse(ctx, err), nil
	}
	if alreadyExisted {
		return public.CreateProcessDefinition200JSONResponse{
			ProcessDefinitionKey: processDefinitionKey,
		}, nil
	}
	return public.CreateProcessDefinition201JSONResponse{
		ProcessDefinitionKey: processDefinitionKey,
	}, nil
}

// createProcessDefinitionErrorResponse answers a deployment which failed. A
// resource the node refuses is a bad request, and one which would be an
// archived definition again a conflict. A deployment which cannot be
// taken at the moment (zenerr.UnavailableCode) answers 503: the same request
// is accepted later. A partition which cannot serve it, as one which had no
// leader for as long as the deployment is retried, is an expected condition
// and not tracked. A node which could not check the timer expressions
// (bpmn.ErrTimerExpressionsNotChecked) is reported like an internal error all
// the same, as it may take a restart of the node to end. A deployment the
// cluster could not route (zenerr.ClusterErrorCode) answers 502 like every
// other request which could not be routed: a status to retry as well.
func createProcessDefinitionErrorResponse(ctx context.Context, err error) public.CreateProcessDefinitionResponseObject {
	var zerr *zenerr.ZenError
	if !errors.As(err, &zerr) {
		return public.CreateProcessDefinition500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err)))
	}
	switch zerr.Code {
	case zenerr.BadRequestCode:
		return public.CreateProcessDefinition400JSONResponse(zerr.ToApiError())
	case zenerr.ConflictCode:
		return public.CreateProcessDefinition409JSONResponse(zerr.ToApiError())
	case zenerr.ClusterErrorCode:
		return public.CreateProcessDefinition502JSONResponse(zerr.ToApiError())
	case zenerr.UnavailableCode:
		unavailable := serviceUnavailable(zerr)
		if errors.Is(zerr, bpmn.ErrTimerExpressionsNotChecked) {
			unavailable = public.ServiceUnavailableJSONResponse(trackInternalServerError(ctx, zerr))
		}
		return public.CreateProcessDefinition503JSONResponse{ServiceUnavailableJSONResponse: unavailable}
	default:
		return public.CreateProcessDefinition500JSONResponse(trackInternalServerError(ctx, zerr))
	}
}

func (s *Server) CompleteJob(ctx context.Context, request public.CompleteJobRequestObject) (public.CompleteJobResponseObject, error) {
	err := s.node.CompleteJob(ctx, request.JobKey, ptr.Deref(request.Body.Variables, map[string]any{}))
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.CompleteJob502JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.CompleteJob400JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.CompleteJob404JSONResponse(zerr.ToApiError()), nil
			case zenerr.ConflictCode:
				return public.CompleteJob409JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.CompleteJob503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.CompleteJob500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.CompleteJob500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	return public.CompleteJob201Response{}, nil
}

func (s *Server) AssignJob(ctx context.Context, request public.AssignJobRequestObject) (public.AssignJobResponseObject, error) {
	err := s.node.AssignJob(ctx, request.JobKey, request.Body.Assignee)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.AssignJob502JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.AssignJob404JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.AssignJob400JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.AssignJob503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.AssignJob500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
			}
		}
		return public.AssignJob500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	return public.AssignJob204Response{}, nil
}

func (s *Server) PublishMessage(ctx context.Context, request public.PublishMessageRequestObject) (public.PublishMessageResponseObject, error) {
	variables := map[string]any{}
	if request.Body.Variables != nil {
		variables = *request.Body.Variables
	}
	resp, err := s.node.PublishMessage(ctx, request.Body.MessageName, request.Body.CorrelationKey, variables)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.NotFoundCode:
				return public.PublishMessage404JSONResponse(zerr.ToApiError()), nil
			case zenerr.ClusterErrorCode:
				return public.PublishMessage502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.PublishMessage503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.PublishMessage500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.PublishMessage500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	return public.PublishMessage201JSONResponse(toPublishMessageResult(resp)), nil
}

// toPublishMessageResult leaves the result empty where the message neither started nor reached an instance.
func toPublishMessageResult(resp *proto.PublishMessageResponse) public.PublishMessageResult {
	var outcome public.PublishMessageResultOutcome
	switch resp.GetOutcome() {
	case proto.PublishMessageOutcome_PUBLISH_MESSAGE_OUTCOME_STARTED:
		outcome = public.PublishMessageResultOutcomeStarted
	case proto.PublishMessageOutcome_PUBLISH_MESSAGE_OUTCOME_CORRELATED:
		outcome = public.PublishMessageResultOutcomeCorrelated
	default:
		return public.PublishMessageResult{}
	}
	return public.PublishMessageResult{ProcessInstanceKey: resp.ProcessInstanceKey, Outcome: &outcome}
}

func (s *Server) GetProcessDefinitions(ctx context.Context, request public.GetProcessDefinitionsRequestObject) (public.GetProcessDefinitionsResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)

	sort := sql.SortString(request.Params.SortOrder, request.Params.SortBy)

	definitionsPage, err := s.node.GetProcessDefinitions(ctx,
		request.Params.BpmnProcessId,
		request.Params.Search,
		request.Params.OnlyLatest,
		sort,
		*request.Params.Page, *request.Params.Size)

	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.BadRequestCode:
				return public.GetProcessDefinitions400JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessDefinitions503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessDefinitions500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessDefinitions500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	items := make([]public.ProcessDefinitionSimple, len(definitionsPage.Items))
	result := public.ProcessDefinitionsPage{
		Items: items,
	}
	for i, p := range definitionsPage.Items {
		processDefinitionSimple := public.ProcessDefinitionSimple{
			Key:           p.GetKey(),
			Version:       int(p.GetVersion()),
			BpmnProcessId: p.GetProcessId(),
		}
		if processName := p.GetProcessName(); processName != "" {
			processDefinitionSimple.BpmnProcessName = &processName
		}
		if versionTag := p.GetVersionTag(); versionTag != "" {
			processDefinitionSimple.VersionTag = &versionTag
		}
		processDefinitionSimple.ArchivedAt = archivedAt(p)
		items[i] = processDefinitionSimple
	}
	result.Items = items
	result.Count = len(items)
	result.Page = int(*request.Params.Page)
	result.Size = int(*request.Params.Size)
	result.TotalCount = int(*definitionsPage.TotalCount)

	return public.GetProcessDefinitions200JSONResponse(result), nil
}

func (s *Server) GetProcessDefinition(ctx context.Context, request public.GetProcessDefinitionRequestObject) (public.GetProcessDefinitionResponseObject, error) {
	if request.ProcessDefinitionKey <= 0 {
		return public.GetProcessDefinition400JSONResponse(zenerr.BadRequest(fmt.Errorf("processDefinitionKey must be > 0, got %d", request.ProcessDefinitionKey)).ToApiError()), nil
	}

	definition, err := s.node.GetProcessDefinition(ctx, request.ProcessDefinitionKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.NotFoundCode:
				return public.GetProcessDefinition404JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.GetProcessDefinition400JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessDefinition503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessDefinition500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessDefinition500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	response := public.GetProcessDefinition200JSONResponse{
		ProcessDefinitionSimple: public.ProcessDefinitionSimple{
			BpmnProcessId: definition.GetProcessId(),
			Key:           definition.GetKey(),
			Version:       int(definition.GetVersion()),
		},
		BpmnData: new(string(definition.GetDefinition())),
	}
	if processName := definition.GetProcessName(); processName != "" {
		response.ProcessDefinitionSimple.BpmnProcessName = &processName
	}
	if versionTag := definition.GetVersionTag(); versionTag != "" {
		response.ProcessDefinitionSimple.VersionTag = &versionTag
	}
	response.ProcessDefinitionSimple.ArchivedAt = archivedAt(&definition)
	return response, nil
}

// archivedAt is when the process definition was archived, nil while it is not.
func archivedAt(definition *proto.ProcessDefinition) *time.Time {
	if definition.ArchivedAt == nil {
		return nil
	}
	return new(time.UnixMilli(definition.GetArchivedAt()).UTC())
}

func (s *Server) DeleteProcessDefinition(ctx context.Context, request public.DeleteProcessDefinitionRequestObject) (public.DeleteProcessDefinitionResponseObject, error) {
	if request.ProcessDefinitionKey <= 0 {
		return public.DeleteProcessDefinition400JSONResponse(zenerr.BadRequest(fmt.Errorf("processDefinitionKey must be > 0, got %d", request.ProcessDefinitionKey)).ToApiError()), nil
	}
	err := s.node.DeleteProcessDefinition(ctx, request.ProcessDefinitionKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.NotFoundCode:
				return public.DeleteProcessDefinition404JSONResponse(zerr.ToApiError()), nil
			case zenerr.ConflictCode:
				return public.DeleteProcessDefinition409JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.DeleteProcessDefinition400JSONResponse(zerr.ToApiError()), nil
			case zenerr.ClusterErrorCode:
				return public.DeleteProcessDefinition502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.DeleteProcessDefinition503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.DeleteProcessDefinition500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.DeleteProcessDefinition500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	return public.DeleteProcessDefinition204Response{}, nil
}

func (s *Server) ArchiveProcessDefinition(ctx context.Context, request public.ArchiveProcessDefinitionRequestObject) (public.ArchiveProcessDefinitionResponseObject, error) {
	if request.ProcessDefinitionKey <= 0 {
		return public.ArchiveProcessDefinition400JSONResponse(zenerr.BadRequest(fmt.Errorf("processDefinitionKey must be > 0, got %d", request.ProcessDefinitionKey)).ToApiError()), nil
	}
	err := s.node.ArchiveProcessDefinition(ctx, request.ProcessDefinitionKey)
	if err != nil {
		return archiveProcessDefinitionFailure(ctx, err), nil
	}
	return public.ArchiveProcessDefinition204Response{}, nil
}

// archiveProcessDefinitionFailure is the response to an archival which failed
// with err. The archival of a process archives each of its versions, and
// several of them may fail (cluster.ZenNode.ArchiveProcessDefinition): the response
// has the status of the first failure, and the message of all of them.
func archiveProcessDefinitionFailure(ctx context.Context, err error) public.ArchiveProcessDefinitionResponseObject {
	var zerr *zenerr.ZenError
	if !errors.As(err, &zerr) {
		return public.ArchiveProcessDefinition500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err)))
	}
	apiError := zerr.ToApiError()
	apiError.Message = err.Error()
	switch zerr.Code {
	case zenerr.NotFoundCode:
		return public.ArchiveProcessDefinition404JSONResponse(apiError)
	case zenerr.BadRequestCode:
		return public.ArchiveProcessDefinition400JSONResponse(apiError)
	case zenerr.ClusterErrorCode:
		return public.ArchiveProcessDefinition502JSONResponse(apiError)
	case zenerr.UnavailableCode:
		return public.ArchiveProcessDefinition503JSONResponse{ServiceUnavailableJSONResponse: public.ServiceUnavailableJSONResponse(apiError)}
	default:
		return public.ArchiveProcessDefinition500JSONResponse(trackInternalServerErrorResponse(ctx, err, apiError))
	}
}

func (s *Server) GetProcessDefinitionElementStatistics(ctx context.Context, request public.GetProcessDefinitionElementStatisticsRequestObject) (public.GetProcessDefinitionElementStatisticsResponseObject, error) {
	if request.ProcessDefinitionKey <= 0 {
		return public.GetProcessDefinitionElementStatistics400JSONResponse(zenerr.BadRequest(fmt.Errorf("processDefinitionKey must be > 0, got %d", request.ProcessDefinitionKey)).ToApiError()), nil
	}

	if _, err := s.node.GetProcessDefinition(ctx, request.ProcessDefinitionKey); err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.NotFoundCode:
				return public.GetProcessDefinitionElementStatistics404JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessDefinitionElementStatistics503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessDefinitionElementStatistics500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessDefinitionElementStatistics500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	partitions, err := s.node.GetProcessDefinitionElementStatistics(ctx, request.ProcessDefinitionKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetProcessDefinitionElementStatistics502JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.GetProcessDefinitionElementStatistics400JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessDefinitionElementStatistics503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessDefinitionElementStatistics500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessDefinitionElementStatistics500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	result := public.ElementStatisticsPartitions{
		Partitions: make([]public.PartitionElementStatistics, len(partitions)),
	}

	for i, partition := range partitions {
		items := make(public.ElementStatistic, len(partition.GetStatistics()))
		for _, entry := range partition.GetStatistics() {
			items[entry.GetElementId()] = public.ElementStatisticCounts{
				ActiveCount:   int(entry.GetActiveCount()),
				IncidentCount: int(entry.GetIncidentCount()),
			}
		}
		result.Partitions[i] = public.PartitionElementStatistics{
			Partition: int(partition.GetPartitionId()),
			Items:     items,
		}
	}

	return public.GetProcessDefinitionElementStatistics200JSONResponse(result), nil
}

func (s *Server) GetProcessInstanceElementStatistics(ctx context.Context, request public.GetProcessInstanceElementStatisticsRequestObject) (public.GetProcessInstanceElementStatisticsResponseObject, error) {
	if request.ProcessInstanceKey <= 0 {
		return public.GetProcessInstanceElementStatistics400JSONResponse(zenerr.BadRequest(fmt.Errorf("processInstanceKey must be > 0, got %d", request.ProcessInstanceKey)).ToApiError()), nil
	}

	if _, _, err := s.node.GetProcessInstance(ctx, request.ProcessInstanceKey); err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.NotFoundCode:
				return public.GetProcessInstanceElementStatistics404JSONResponse(zerr.ToApiError()), nil
			case zenerr.ClusterErrorCode:
				return public.GetProcessInstanceElementStatistics502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessInstanceElementStatistics503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessInstanceElementStatistics500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessInstanceElementStatistics500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	partitions, err := s.node.GetProcessInstanceElementStatistics(ctx, request.ProcessInstanceKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetProcessInstanceElementStatistics502JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.GetProcessInstanceElementStatistics400JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessInstanceElementStatistics503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessInstanceElementStatistics500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessInstanceElementStatistics500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	result := public.ElementStatisticsPartitions{
		Partitions: make([]public.PartitionElementStatistics, len(partitions)),
	}

	for i, partition := range partitions {
		items := make(public.ElementStatistic, len(partition.GetStatistics()))
		for _, entry := range partition.GetStatistics() {
			completedCount := int(entry.GetCompletedCount())
			terminatedCount := int(entry.GetTerminatedCount())
			items[entry.GetElementId()] = public.ElementStatisticCounts{
				ActiveCount:     int(entry.GetActiveCount()),
				IncidentCount:   int(entry.GetIncidentCount()),
				CompletedCount:  &completedCount,
				TerminatedCount: &terminatedCount,
			}
		}
		result.Partitions[i] = public.PartitionElementStatistics{
			Partition: int(partition.GetPartitionId()),
			Items:     items,
		}
	}

	return public.GetProcessInstanceElementStatistics200JSONResponse(result), nil
}

func (s *Server) GetProcessDefinitionStatistics(ctx context.Context, request public.GetProcessDefinitionStatisticsRequestObject) (public.GetProcessDefinitionStatisticsResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)

	onlyLatest := false
	if request.Params.OnlyLatest != nil {
		onlyLatest = *request.Params.OnlyLatest
	}

	// Build sort string
	sort := sql.SortString(request.Params.SortOrder, request.Params.SortBy)

	// Dereference slice pointers
	var bpmnProcessIdIn []string
	if request.Params.BpmnProcessIdIn != nil {
		bpmnProcessIdIn = *request.Params.BpmnProcessIdIn
	}
	var bpmnProcessDefinitionKeyIn []int64
	if request.Params.BpmnProcessDefinitionKeyIn != nil {
		bpmnProcessDefinitionKeyIn = *request.Params.BpmnProcessDefinitionKeyIn
	}

	partitionedStats, err := s.node.GetProcessDefinitionStatistics(
		ctx,
		*request.Params.Page,
		*request.Params.Size,
		onlyLatest,
		bpmnProcessIdIn,
		bpmnProcessDefinitionKeyIn,
		request.Params.Search,
		sort,
	)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetProcessDefinitionStatistics502JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.GetProcessDefinitionStatistics400JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessDefinitionStatistics503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessDefinitionStatistics500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessDefinitionStatistics500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	partitions := make([]public.PartitionProcessDefinitionStatistics, len(partitionedStats))
	count := 0
	totalCount := 0
	for i, partition := range partitionedStats {
		items := make([]public.ProcessDefinitionStatistics, len(partition.Statistics))
		for k, stat := range partition.Statistics {
			items[k] = public.ProcessDefinitionStatistics{
				Key:           stat.GetKey(),
				Version:       int(stat.GetVersion()),
				BpmnProcessId: stat.GetBpmnProcessId(),
				Name:          new(stat.GetBpmnProcessName()),
				InstanceCounts: public.InstanceCounts{
					Total:        int(stat.InstanceCounts.GetTotal()),
					Active:       int(stat.InstanceCounts.GetActive()),
					Completed:    int(stat.InstanceCounts.GetCompleted()),
					Terminated:   int(stat.InstanceCounts.GetTerminated()),
					Failed:       int(stat.InstanceCounts.GetFailed()),
					WithIncident: int(stat.InstanceCounts.GetWithIncident()),
				},
			}
		}
		partitions[i] = public.PartitionProcessDefinitionStatistics{
			Items:      items,
			Partition:  int(partition.GetPartitionId()),
			TotalCount: int(partition.GetTotalCount()),
		}
		count += len(partition.Statistics)
		totalCount += int(partition.GetTotalCount())
	}

	return public.GetProcessDefinitionStatistics200JSONResponse{
		Partitions: partitions,
		Page:       int(*request.Params.Page),
		Size:       int(*request.Params.Size),
		Count:      count,
		TotalCount: totalCount,
	}, nil
}

func (s *Server) CreateProcessInstance(ctx context.Context, request public.CreateProcessInstanceRequestObject) (public.CreateProcessInstanceResponseObject, error) {
	variables := make(map[string]interface{})
	if request.Body.Variables != nil {
		variables = *request.Body.Variables
	}
	var ttl *types.TTL
	if request.Body.HistoryTimeToLive != nil {
		parsedTTL, err := types.ParseTTL(*request.Body.HistoryTimeToLive)
		if err != nil {
			return public.CreateProcessInstance400JSONResponse(
				zenerr.BadRequest(fmt.Errorf("failed to parse historyTimeToLive: %w", err)).ToApiError(),
			), nil
		}
		ttl = &parsedTTL
	}

	if request.Body.ProcessDefinitionKey == nil && request.Body.BpmnProcessId == nil {
		return public.CreateProcessInstance400JSONResponse(
			zenerr.BadRequest(fmt.Errorf("failed to parse processDefinitionKey and bpmnProcessId")).ToApiError(),
		), nil
	}

	result, err := s.node.CreateInstance(ctx, request.Body.ProcessDefinitionKey, request.Body.BpmnProcessId, request.Body.BusinessKey, variables, ttl)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.CreateProcessInstance502JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.CreateProcessInstance404JSONResponse(zerr.ToApiError()), nil
			case zenerr.ConflictCode:
				return public.CreateProcessInstance409JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.CreateProcessInstance503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.CreateProcessInstance500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.CreateProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	process := result.GetProcess()
	processVars := make(map[string]any)
	err = json.Unmarshal(process.GetVariables(), &processVars)
	if err != nil {
		return public.CreateProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	processInstanceState, errInstanceState := getRestProcessInstanceState(runtime.ActivityState(process.GetState()))
	if errInstanceState != nil {
		return public.CreateProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(errInstanceState))), nil
	}

	processInstanceType, errInstanceType := getRestProcessInstanceType(runtime.ProcessType(process.GetType()))
	if errInstanceType != nil {
		return public.CreateProcessInstance500JSONResponse(zenerr.TechnicalError(errInstanceType).ToApiError()), nil
	}

	activeElementInstances := make([]public.ElementInstance, 0, len(result.GetExecutionTokens()))
	for _, token := range result.GetExecutionTokens() {
		activeElementInstances = append(activeElementInstances, public.ElementInstance{
			CreatedAt:          time.UnixMilli(token.GetCreatedAt()),
			ElementId:          token.GetElementId(),
			ElementInstanceKey: token.GetElementInstanceKey(),
			State:              runtime.TokenState(token.GetState()).String(),
		})
	}

	bpmnProcessID := process.GetProcessId()
	return public.CreateProcessInstance201JSONResponse{
		ActiveElementInstances: activeElementInstances,
		ProcessInstancesSimple: public.ProcessInstancesSimple{
			BpmnProcessId:        &bpmnProcessID,
			BusinessKey:          request.Body.BusinessKey,
			CreatedAt:            time.UnixMilli(process.GetCreatedAt()),
			Version:              int(process.GetVersion()),
			VersionTag:           optionalString(process.GetVersionTag()),
			Key:                  process.GetKey(),
			ProcessDefinitionKey: process.GetDefinitionKey(),
			State:                processInstanceState,
			ProcessType:          processInstanceType,
			Variables:            processVars,
		},
	}, nil
}

func (s *Server) StartProcessInstanceOnElements(ctx context.Context, request public.StartProcessInstanceOnElementsRequestObject) (public.StartProcessInstanceOnElementsResponseObject, error) {
	variables := make(map[string]interface{})
	if request.Body.Variables != nil {
		variables = *request.Body.Variables
	}
	process, err := s.node.StartProcessInstanceOnElements(ctx, request.Body.ProcessDefinitionKey, request.Body.StartingElementIds, variables)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.StartProcessInstanceOnElements502JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.StartProcessInstanceOnElements400JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.StartProcessInstanceOnElements404JSONResponse(zerr.ToApiError()), nil
			case zenerr.ConflictCode:
				return public.StartProcessInstanceOnElements409JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.StartProcessInstanceOnElements503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.StartProcessInstanceOnElements500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.StartProcessInstanceOnElements500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	processVars := make(map[string]any)
	err = json.Unmarshal(process.GetVariables(), &processVars)
	if err != nil {
		return public.StartProcessInstanceOnElements500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	processInstanceState, errInstanceState := getRestProcessInstanceState(runtime.ActivityState(process.GetState()))
	if errInstanceState != nil {
		return public.StartProcessInstanceOnElements500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(errInstanceState))), nil
	}

	processInstanceType, errInstanceType := getRestProcessInstanceType(runtime.ProcessType(process.GetType()))
	if errInstanceType != nil {
		return public.StartProcessInstanceOnElements500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(errInstanceType))), nil
	}

	return public.StartProcessInstanceOnElements201JSONResponse{
		ProcessInstancesSimple: public.ProcessInstancesSimple{
			CreatedAt:            time.UnixMilli(process.GetCreatedAt()),
			Version:              int(process.GetVersion()),
			VersionTag:           optionalString(process.GetVersionTag()),
			Key:                  process.GetKey(),
			ProcessDefinitionKey: process.GetDefinitionKey(),
			State:                processInstanceState,
			ProcessType:          processInstanceType,
			Variables:            processVars,
		},
	}, nil

}

func (s *Server) GetProcessInstances(ctx context.Context, request public.GetProcessInstancesRequestObject) (public.GetProcessInstancesResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)

	definitionKey := ptr.Deref(request.Params.ProcessDefinitionKey, int64(0))
	parentInstanceKey := ptr.Deref(request.Params.ParentProcessInstanceKey, int64(0))
	var state, createdFrom, createdTo *int64
	if request.Params.State != nil {
		switch *request.Params.State {
		case public.GetProcessInstancesParamsStateActive:
			state = new(int64(runtime.ActivityStateActive))
		case public.GetProcessInstancesParamsStateCompleted:
			state = new(int64(runtime.ActivityStateCompleted))
		case public.GetProcessInstancesParamsStateTerminated:
			state = new(int64(runtime.ActivityStateTerminated))
		case public.GetProcessInstancesParamsStateFailed:
			state = new(int64(runtime.ActivityStateFailed))
		default:
			// unreachable while the OpenAPI validator enforces the state enum;
			// guards against the spec and this switch drifting apart.
			err := zenerr.TechnicalError(
				fmt.Errorf("unhandled process instance state %q: OpenAPI spec and handler are out of sync", *request.Params.State),
			)
			return public.GetProcessInstances500JSONResponse(trackInternalServerError(ctx, err)), nil
		}
	}
	if request.Params.CreatedFrom != nil {
		createdFrom = new(request.Params.CreatedFrom.UnixMilli())
	}
	if request.Params.CreatedTo != nil {
		createdTo = new(request.Params.CreatedTo.UnixMilli())
	}
	var sortByDbColumn *string
	if request.Params.SortBy != nil {
		s := string(*request.Params.SortBy)
		sortByDbColumn = &s
	}
	if request.Params.SortOrder == nil {
		request.Params.SortOrder = new(public.GetProcessInstancesParamsSortOrderDesc)
	}
	sortByOrder := sql.SortString(request.Params.SortOrder, sortByDbColumn)

	partitionedInstances, err := s.node.GetProcessInstances(
		ctx,
		&proto.GetProcessInstancesRequest{
			Page:               request.Params.Page,
			Size:               request.Params.Size,
			DefinitionKey:      &definitionKey,
			ParentKey:          &parentInstanceKey,
			BusinessKey:        request.Params.BusinessKey,
			ProcessId:          request.Params.BpmnProcessId,
			CreatedFrom:        createdFrom,
			CreatedTo:          createdTo,
			State:              state,
			ShowChildProcesses: request.Params.IncludeChildProcesses,
			ActivityId:         request.Params.ActivityId,
			SortByOrder:        (*string)(sortByOrder),
		},
	)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetProcessInstances502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessInstances503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessInstances500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessInstances500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	processInstancesPage := public.GetProcessInstances200JSONResponse{
		Partitions: make([]public.PartitionProcessInstances, len(partitionedInstances)),
		PartitionedPageMetadata: public.PartitionedPageMetadata{
			Page: int(*request.Params.Page),
			Size: int(*request.Params.Size),
		},
	}

	count := 0
	totalCount := 0
	for i, partitionInstances := range partitionedInstances {
		processInstancesPage.Partitions[i] = public.PartitionProcessInstances{
			Items:      make([]public.ProcessInstancesSimple, len(partitionInstances.GetInstances())),
			Partition:  int(partitionInstances.GetPartitionId()),
			TotalCount: int(partitionInstances.GetTotalCount()),
		}
		count += len(partitionInstances.GetInstances())
		totalCount += int(partitionInstances.GetTotalCount())
		for k, instance := range partitionInstances.GetInstances() {
			vars := map[string]any{}
			err = json.Unmarshal(instance.GetVariables(), &vars)
			if err != nil {
				return public.GetProcessInstances500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
			}

			processInstanceState, errInstanceState := getRestProcessInstanceState(runtime.ActivityState(instance.GetState()))
			if errInstanceState != nil {
				return public.GetProcessInstances500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(errInstanceState))), nil
			}

			processInstanceType, errInstanceType := getRestProcessInstanceType(runtime.ProcessType(instance.GetType()))
			if errInstanceType != nil {
				return public.GetProcessInstances500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(errInstanceType))), nil
			}

			version := instance.GetVersion()
			versionTag := instance.GetVersionTag()
			processInstancesPage.Partitions[i].Items[k] = public.ProcessInstancesSimple{
				BpmnProcessId:        instance.ProcessId,
				Version:              int(version),
				VersionTag:           optionalString(versionTag),
				BusinessKey:          instance.BusinessKey,
				CreatedAt:            time.UnixMilli(instance.GetCreatedAt()),
				Key:                  instance.GetKey(),
				ProcessDefinitionKey: instance.GetDefinitionKey(),
				ProcessType:          processInstanceType,
				State:                processInstanceState,
				Variables:            vars,
				IncidentCount:        new(int(instance.GetIncidentCount())),
			}
			if instance.GetParentInstanceKey() != 0 {
				processInstancesPage.Partitions[i].Items[k].ParentProcessInstanceKey = new(instance.GetParentInstanceKey())
			}
		}
	}
	processInstancesPage.Count = count
	processInstancesPage.TotalCount = totalCount
	return processInstancesPage, nil
}

func (s *Server) GetProcessInstance(ctx context.Context, request public.GetProcessInstanceRequestObject) (public.GetProcessInstanceResponseObject, error) {
	instance, activeElementInstances, err := s.node.GetProcessInstance(ctx, request.ProcessInstanceKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetProcessInstance502JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.GetProcessInstance404JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessInstance503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessInstance500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	vars := map[string]any{}
	err = json.Unmarshal(instance.GetVariables(), &vars)
	if err != nil {
		return public.GetProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	respActiveElementInstances := make([]public.ElementInstance, 0, len(activeElementInstances))
	for _, elementInstance := range activeElementInstances {
		respActiveElementInstances = append(respActiveElementInstances, public.ElementInstance{
			CreatedAt:          time.UnixMilli(elementInstance.GetCreatedAt()),
			ElementId:          elementInstance.GetElementId(),
			ElementInstanceKey: elementInstance.GetElementInstanceKey(),
			State:              runtime.TokenState(elementInstance.GetState()).String(),
		})
	}

	var parentProcessInstanceKey *int64
	if pKey := instance.GetParentInstanceKey(); pKey != 0 {
		parentProcessInstanceKey = new(pKey)
	}

	processInstanceState, errInstanceState := getRestProcessInstanceState(runtime.ActivityState(instance.GetState()))
	if errInstanceState != nil {
		return public.GetProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(errInstanceState))), nil
	}

	processInstanceType, errInstanceType := getRestProcessInstanceType(runtime.ProcessType(instance.GetType()))
	if errInstanceType != nil {
		return public.GetProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(errInstanceType))), nil
	}

	return &public.GetProcessInstance200JSONResponse{
		ActiveElementInstances: respActiveElementInstances,
		ProcessInstancesSimple: public.ProcessInstancesSimple{
			CreatedAt:                time.UnixMilli(instance.GetCreatedAt()),
			Version:                  int(instance.GetVersion()),
			VersionTag:               optionalString(instance.GetVersionTag()),
			Key:                      instance.GetKey(),
			BusinessKey:              instance.BusinessKey,
			ProcessDefinitionKey:     instance.GetDefinitionKey(),
			State:                    processInstanceState,
			Variables:                vars,
			ProcessType:              processInstanceType,
			BpmnProcessId:            instance.ProcessId,
			ParentProcessInstanceKey: parentProcessInstanceKey,
		},
	}, nil
}

func (s *Server) GetChildProcessInstances(ctx context.Context, request public.GetChildProcessInstancesRequestObject) (public.GetChildProcessInstancesResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)

	var state *int64
	if request.Params.State != nil {
		switch *request.Params.State {
		case public.GetChildProcessInstancesParamsStateActive:
			state = new(int64(runtime.ActivityStateActive))
		case public.GetChildProcessInstancesParamsStateCompleted:
			state = new(int64(runtime.ActivityStateCompleted))
		case public.GetChildProcessInstancesParamsStateTerminated:
			state = new(int64(runtime.ActivityStateTerminated))
		case public.GetChildProcessInstancesParamsStateFailed:
			state = new(int64(runtime.ActivityStateFailed))
		default:
			// unreachable while the OpenAPI validator enforces the state enum;
			// guards against the spec and this switch drifting apart.
			err := zenerr.TechnicalError(
				fmt.Errorf("unhandled process instance state %q: OpenAPI spec and handler are out of sync", *request.Params.State),
			)
			return public.GetChildProcessInstances500JSONResponse(trackInternalServerError(ctx, err)), nil
		}
	}
	var sortByDbColumn *string
	if request.Params.SortBy != nil {
		s := string(*request.Params.SortBy)
		sortByDbColumn = &s
	}
	if request.Params.SortOrder == nil {
		request.Params.SortOrder = new(public.GetChildProcessInstancesParamsSortOrderDesc)
	}
	sortByOrder := sql.SortString(request.Params.SortOrder, sortByDbColumn)

	page := *request.Params.Page
	size := *request.Params.Size

	partitionedInstances, err := s.node.GetChildProcessInstances(
		ctx,
		&proto.GetChildProcessInstancesRequest{
			Page:              &page,
			Size:              &size,
			ParentInstanceKey: &request.ProcessInstanceKey,
			State:             state,
			SortByOrder:       (*string)(sortByOrder),
		},
	)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetChildProcessInstances502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetChildProcessInstances503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetChildProcessInstances500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetChildProcessInstances500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	processInstancesPage := public.GetChildProcessInstances200JSONResponse{
		Partitions: make([]public.PartitionProcessInstances, len(partitionedInstances)),
		PartitionedPageMetadata: public.PartitionedPageMetadata{
			Page: int(page),
			Size: int(size),
		},
	}

	count := 0
	totalCount := 0
	for i, partitionInstances := range partitionedInstances {
		processInstancesPage.Partitions[i] = public.PartitionProcessInstances{
			Items:      make([]public.ProcessInstancesSimple, len(partitionInstances.GetInstances())),
			Partition:  int(partitionInstances.GetPartitionId()),
			TotalCount: int(partitionInstances.GetTotalCount()),
		}
		count += len(partitionInstances.GetInstances())
		totalCount += int(partitionInstances.GetTotalCount())
		for k, instance := range partitionInstances.GetInstances() {
			vars := map[string]any{}
			err = json.Unmarshal(instance.GetVariables(), &vars)
			if err != nil {
				return public.GetChildProcessInstances500JSONResponse(
					trackInternalServerErrorResponse(ctx, err, public.Error{
						Code:    "TODO",
						Message: err.Error(),
					}),
				), nil
			}

			processInstanceState, errInstanceState := getRestProcessInstanceState(runtime.ActivityState(instance.GetState()))
			if errInstanceState != nil {
				return public.GetChildProcessInstances500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(errInstanceState))), nil
			}

			processInstanceType, errInstanceType := getRestProcessInstanceType(runtime.ProcessType(instance.GetType()))
			if errInstanceType != nil {
				return public.GetChildProcessInstances500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(errInstanceType))), nil
			}

			processInstancesPage.Partitions[i].Items[k] = public.ProcessInstancesSimple{
				BpmnProcessId:        instance.ProcessId,
				Version:              int(instance.GetVersion()),
				VersionTag:           optionalString(instance.GetVersionTag()),
				BusinessKey:          instance.BusinessKey,
				CreatedAt:            time.UnixMilli(instance.GetCreatedAt()),
				Key:                  instance.GetKey(),
				ProcessDefinitionKey: instance.GetDefinitionKey(),
				ProcessType:          processInstanceType,
				State:                processInstanceState,
				Variables:            vars,
				IncidentCount:        new(int(instance.GetIncidentCount())),
			}
			if instance.GetParentInstanceKey() != 0 {
				processInstancesPage.Partitions[i].Items[k].ParentProcessInstanceKey = new(instance.GetParentInstanceKey())
			}
		}
	}
	processInstancesPage.Count = count
	processInstancesPage.TotalCount = totalCount
	return processInstancesPage, nil
}

func (s *Server) UpdateProcessInstanceVariables(ctx context.Context, request public.UpdateProcessInstanceVariablesRequestObject) (public.UpdateProcessInstanceVariablesResponseObject, error) {
	process, _, err := s.node.GetProcessInstance(ctx, request.ProcessInstanceKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.UpdateProcessInstanceVariables502JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.UpdateProcessInstanceVariables404JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.UpdateProcessInstanceVariables503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.UpdateProcessInstanceVariables500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.UpdateProcessInstanceVariables500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	if process.GetState() != int64(runtime.ActivityStateActive) && process.GetState() != int64(runtime.ActivityStateFailed) {
		return public.UpdateProcessInstanceVariables409JSONResponse(
			zenerr.Conflict(fmt.Errorf("Can update variables only for process instances in active or failed state")).ToApiError(),
		), nil
	}
	err = s.node.UpdateProcessInstanceVariables(ctx, request.ProcessInstanceKey, request.Body.Variables)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.UpdateProcessInstanceVariables502JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.UpdateProcessInstanceVariables400JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.UpdateProcessInstanceVariables404JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.UpdateProcessInstanceVariables503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.UpdateProcessInstanceVariables500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.UpdateProcessInstanceVariables500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	return public.UpdateProcessInstanceVariables204Response{}, nil
}

func (s *Server) DeleteProcessInstanceVariable(ctx context.Context, request public.DeleteProcessInstanceVariableRequestObject) (public.DeleteProcessInstanceVariableResponseObject, error) {
	process, _, err := s.node.GetProcessInstance(ctx, request.ProcessInstanceKey)
	if err != nil {
		return deleteProcessInstanceVariableError(ctx, err), nil
	}
	existingVars := make(map[string]any)
	err = json.Unmarshal(process.GetVariables(), &existingVars)
	if err != nil {
		return public.DeleteProcessInstanceVariable500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	_, exists := existingVars[request.VariableName]
	if !exists {
		return public.DeleteProcessInstanceVariable404JSONResponse(
			zenerr.NotFound(fmt.Errorf("variable %v does not exist for process instance with key=%v", request.VariableName, request.ProcessInstanceKey)).ToApiError(),
		), nil
	}
	if process.GetState() != int64(runtime.ActivityStateActive) {
		return public.DeleteProcessInstanceVariable409JSONResponse(
			zenerr.Conflict(fmt.Errorf("can delete variables only for process instances in active state")).ToApiError(),
		), nil
	}
	err = s.node.DeleteProcessInstanceVariable(ctx, request.ProcessInstanceKey, request.VariableName)
	if err != nil {
		return deleteProcessInstanceVariableError(ctx, err), nil
	}

	return public.DeleteProcessInstanceVariable204Response{}, nil
}

// deleteProcessInstanceVariableError answers a failure to look up the process
// instance or to delete its variable by the error's code. The deletion can
// meet an instance deleted since the lookup, which is not found as well.
func deleteProcessInstanceVariableError(ctx context.Context, err error) public.DeleteProcessInstanceVariableResponseObject {
	var zerr *zenerr.ZenError
	if !errors.As(err, &zerr) {
		return public.DeleteProcessInstanceVariable500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err)))
	}
	switch zerr.Code {
	case zenerr.ClusterErrorCode:
		return public.DeleteProcessInstanceVariable502JSONResponse(zerr.ToApiError())
	case zenerr.NotFoundCode:
		return public.DeleteProcessInstanceVariable404JSONResponse(zerr.ToApiError())
	case zenerr.UnavailableCode:
		return public.DeleteProcessInstanceVariable503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}
	default:
		return public.DeleteProcessInstanceVariable500JSONResponse(trackInternalServerError(ctx, zerr))
	}
}

func (s *Server) CancelProcessInstance(ctx context.Context, request public.CancelProcessInstanceRequestObject) (public.CancelProcessInstanceResponseObject, error) {
	err := s.node.CancelProcessInstance(ctx, request.ProcessInstanceKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.CancelProcessInstance502JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.CancelProcessInstance404JSONResponse(zerr.ToApiError()), nil
			case zenerr.ConflictCode:
				return public.CancelProcessInstance409JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.CancelProcessInstance503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.CancelProcessInstance500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.CancelProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	return public.CancelProcessInstance204Response{}, nil
}

func (s *Server) GetHistory(ctx context.Context, request public.GetHistoryRequestObject) (public.GetHistoryResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)

	sort := sql.SortString(request.Params.SortOrder, request.Params.SortBy)
	flow, err := s.node.GetFlowElementHistory(ctx, *request.Params.Page, *request.Params.Size, request.ProcessInstanceKey, sort)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetHistory502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetHistory503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetHistory500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetHistory500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	resp := make([]public.FlowElementHistory, len(flow.Flow))
	for i, flowNode := range flow.Flow {
		key := flowNode.GetKey()
		createdAt := time.UnixMilli(flowNode.GetCreatedAt())
		processInstanceKey := flowNode.GetProcessInstanceKey()

		var completedAt *time.Time
		if flowNode.CompletedAt != nil {
			t := time.UnixMilli(flowNode.GetCompletedAt())
			completedAt = &t
		}

		inputVars := map[string]any{}
		if len(flowNode.GetInputVariables()) > 0 {
			if err := json.Unmarshal(flowNode.GetInputVariables(), &inputVars); err != nil {
				return public.GetHistory500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(fmt.Errorf("failed to unmarshal input variables for flow element %d: %w", key, err)))), nil
			}
		}
		if inputVars == nil {
			inputVars = map[string]any{}
		}

		var outputVars *map[string]any
		if len(flowNode.GetOutputVariables()) > 0 {
			vars := map[string]any{}
			if err := json.Unmarshal(flowNode.GetOutputVariables(), &vars); err != nil {
				return public.GetHistory500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(fmt.Errorf("failed to unmarshal output variables for flow element %d: %w", key, err)))), nil
			}
			if vars != nil {
				outputVars = &vars
			}
		}

		elementType := flowNode.GetElementType()
		resp[i] = public.FlowElementHistory{
			Key:                key,
			CreatedAt:          createdAt,
			CompletedAt:        completedAt,
			ElementId:          flowNode.GetElementId(),
			ElementType:        elementType,
			ProcessInstanceKey: processInstanceKey,
			InputVariables:     inputVars,
			OutputVariables:    outputVars,
		}
	}
	return public.GetHistory200JSONResponse(public.FlowElementHistoryPage{
		Items: &resp,
		PageMetadata: public.PageMetadata{
			Count:      len(resp),
			Page:       int(*request.Params.Page),
			Size:       int(*request.Params.Size),
			TotalCount: int(*flow.TotalCount),
		},
	}), nil
}

func (s *Server) GetProcessInstanceJobs(ctx context.Context, request public.GetProcessInstanceJobsRequestObject) (public.GetProcessInstanceJobsResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)
	jobs, err := s.node.GetProcessInstanceJobs(ctx, *request.Params.Page, *request.Params.Size, request.ProcessInstanceKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetProcessInstanceJobs502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessInstanceJobs503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessInstanceJobs500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessInstanceJobs500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	resp := make([]public.Job, len(jobs.Jobs))
	for i, job := range jobs.Jobs {
		mappedJob, err := s.mapProtoJob(job)
		if err != nil {
			return public.GetProcessInstanceJobs500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
		}
		resp[i] = mappedJob
	}
	return public.GetProcessInstanceJobs200JSONResponse{
		Items: resp,
		PageMetadata: public.PageMetadata{
			Count:      len(resp),
			Page:       int(*request.Params.Page),
			Size:       int(*request.Params.Size),
			TotalCount: int(*jobs.TotalCount),
		},
	}, nil
}

func validateEventSubscriptionState(state *public.EventSubscriptionState, allowed []public.EventSubscriptionState, endpointName string) *zenerr.ZenError {
	if state == nil {
		return nil
	}
	if slices.Contains(allowed, *state) {
		return nil
	}
	validValues := make([]string, len(allowed))
	for i, a := range allowed {
		validValues[i] = string(a)
	}
	return zenerr.BadRequest(fmt.Errorf("unsupported state for %s subscriptions: %q, valid values: %s",
		endpointName, *state, strings.Join(validValues, ", ")))
}

func (s *Server) GetProcessInstanceMessageSubscriptions(ctx context.Context, request public.GetProcessInstanceMessageSubscriptionsRequestObject) (public.GetProcessInstanceMessageSubscriptionsResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)
	if stateErr := validateEventSubscriptionState(request.Params.State,
		[]public.EventSubscriptionState{public.EventSubscriptionStateActive, public.EventSubscriptionStateCompleted, public.EventSubscriptionStateTerminated},
		"message"); stateErr != nil {
		return public.GetProcessInstanceMessageSubscriptions400JSONResponse(stateErr.ToApiError()), nil
	}
	stateInt := messageSubscriptionStateToInt64(request.Params.State)
	partitionedSubscriptions, err := s.node.GetProcessInstanceMessageSubscriptions(ctx, *request.Params.Page, *request.Params.Size, request.ProcessInstanceKey, stateInt)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetProcessInstanceMessageSubscriptions502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessInstanceMessageSubscriptions503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessInstanceMessageSubscriptions500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessInstanceMessageSubscriptions500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	var items []public.MessageSubscription
	totalCount := int32(0)
	for _, partitionSubscriptions := range partitionedSubscriptions {
		totalCount += partitionSubscriptions.GetTotalCount()
		for _, sub := range partitionSubscriptions.GetItems() {
			subState, stateErr := activityStateToEventSubscriptionState(runtime.ActivityState(sub.GetState()))
			if stateErr != nil {
				return public.GetProcessInstanceMessageSubscriptions500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(stateErr))), nil
			}
			var correlationKey *string
			if ck := sub.GetCorrelationKey(); ck != "" {
				correlationKey = &ck
			}
			items = append(items, public.MessageSubscription{
				Key:                  sub.GetKey(),
				ElementInstanceKey:   sub.ElementInstanceKey,
				ElementId:            sub.GetElementId(),
				ProcessDefinitionKey: sub.GetProcessDefinitionKey(),
				ProcessInstanceKey:   sub.GetProcessInstanceKey(),
				MessageName:          sub.GetMessageName(),
				CorrelationKey:       correlationKey,
				State:                subState,
				CreatedAt:            time.UnixMilli(sub.GetCreatedAt()),
			})
		}
	}
	if items == nil {
		items = []public.MessageSubscription{}
	}
	return public.GetProcessInstanceMessageSubscriptions200JSONResponse{
		Items: items,
		PageMetadata: public.PageMetadata{
			Count:      len(items),
			Page:       int(*request.Params.Page),
			Size:       int(*request.Params.Size),
			TotalCount: int(totalCount),
		},
	}, nil
}

func (s *Server) GetProcessInstanceTimerSubscriptions(ctx context.Context, request public.GetProcessInstanceTimerSubscriptionsRequestObject) (public.GetProcessInstanceTimerSubscriptionsResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)
	if stateErr := validateEventSubscriptionState(request.Params.State,
		[]public.EventSubscriptionState{public.EventSubscriptionStateActive, public.EventSubscriptionStateCompleted, public.EventSubscriptionStateWithdrawn},
		"timer"); stateErr != nil {
		return public.GetProcessInstanceTimerSubscriptions400JSONResponse(stateErr.ToApiError()), nil
	}
	stateInt := timerSubscriptionStateToInt64(request.Params.State)
	resp, err := s.node.GetProcessInstanceTimerSubscriptions(ctx, *request.Params.Page, *request.Params.Size, request.ProcessInstanceKey, stateInt)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetProcessInstanceTimerSubscriptions502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessInstanceTimerSubscriptions503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessInstanceTimerSubscriptions500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessInstanceTimerSubscriptions500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	items := make([]public.TimerSubscription, len(resp.Items))
	for i, t := range resp.Items {
		tState, stateErr := activityStateToEventSubscriptionState(runtime.ActivityState(t.GetState()))
		if stateErr != nil {
			return public.GetProcessInstanceTimerSubscriptions500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(stateErr))), nil
		}
		var dueDate *time.Time
		if v := t.GetDueAt(); v != 0 {
			d := time.UnixMilli(v)
			dueDate = &d
		}
		items[i] = public.TimerSubscription{
			Key:                  t.GetKey(),
			ElementInstanceKey:   t.ElementInstanceKey,
			ElementId:            t.GetElementId(),
			ProcessDefinitionKey: t.GetProcessDefinitionKey(),
			ProcessInstanceKey:   t.GetProcessInstanceKey(),
			State:                tState,
			CreatedAt:            time.UnixMilli(t.GetCreatedAt()),
			DueDate:              dueDate,
		}
	}
	return public.GetProcessInstanceTimerSubscriptions200JSONResponse{
		Items: items,
		PageMetadata: public.PageMetadata{
			Count:      len(items),
			Page:       int(*request.Params.Page),
			Size:       int(*request.Params.Size),
			TotalCount: int(resp.GetTotalCount()),
		},
	}, nil
}

func (s *Server) GetProcessInstanceErrorSubscriptions(ctx context.Context, request public.GetProcessInstanceErrorSubscriptionsRequestObject) (public.GetProcessInstanceErrorSubscriptionsResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)
	if stateErr := validateEventSubscriptionState(request.Params.State,
		[]public.EventSubscriptionState{public.EventSubscriptionStateActive, public.EventSubscriptionStateWithdrawn},
		"error"); stateErr != nil {
		return public.GetProcessInstanceErrorSubscriptions400JSONResponse(stateErr.ToApiError()), nil
	}
	stateInt := errorSubscriptionStateToInt64(request.Params.State)
	resp, err := s.node.GetProcessInstanceErrorSubscriptions(ctx, *request.Params.Page, *request.Params.Size, request.ProcessInstanceKey, stateInt)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetProcessInstanceErrorSubscriptions502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetProcessInstanceErrorSubscriptions503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetProcessInstanceErrorSubscriptions500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetProcessInstanceErrorSubscriptions500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	items := make([]public.ErrorSubscription, len(resp.Items))
	for i, sub := range resp.Items {
		subState, stateErr := activityStateToEventSubscriptionState(runtime.ActivityState(sub.GetState()))
		if stateErr != nil {
			return public.GetProcessInstanceErrorSubscriptions500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(stateErr))), nil
		}
		var errorCode *string
		if ec := sub.GetErrorCode(); ec != "" {
			errorCode = &ec
		}
		items[i] = public.ErrorSubscription{
			Key:                  sub.GetKey(),
			ElementInstanceKey:   sub.GetElementInstanceKey(),
			ElementId:            sub.GetElementId(),
			ProcessDefinitionKey: sub.GetProcessDefinitionKey(),
			ProcessInstanceKey:   sub.GetProcessInstanceKey(),
			ErrorCode:            errorCode,
			State:                subState,
			CreatedAt:            time.UnixMilli(sub.GetCreatedAt()),
		}
	}
	return public.GetProcessInstanceErrorSubscriptions200JSONResponse{
		Items: items,
		PageMetadata: public.PageMetadata{
			Count:      len(items),
			Page:       int(*request.Params.Page),
			Size:       int(*request.Params.Size),
			TotalCount: int(resp.GetTotalCount()),
		},
	}, nil
}

func (s *Server) GetJobs(ctx context.Context, request public.GetJobsRequestObject) (public.GetJobsResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)
	var reqState *runtime.ActivityState
	if request.Params.State != nil {
		state, ok := jobStateToActivityState(*request.Params.State)
		if !ok {
			supportedStates := [...]public.JobState{public.JobStateActive, public.JobStateCompleted, public.JobStateFailed, public.JobStateTerminated}
			return public.GetJobs400JSONResponse(
				zenerr.BadRequest(fmt.Errorf("unexpected GetJobsRequest state: %v, supported: %v", *request.Params.State, supportedStates)).ToApiError(),
			), nil
		}
		reqState = &state
	}

	sort := sql.SortString(request.Params.SortOrder, request.Params.SortBy)
	jobs, err := s.node.GetJobs(ctx, *request.Params.Page, *request.Params.Size, request.Params.JobType, reqState, request.Params.Assignee, request.Params.ProcessInstanceKey, sort)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetJobs502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetJobs503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetJobs500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetJobs500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	jobsPage := public.GetJobs200JSONResponse{
		Partitions: make([]public.PartitionJobs, len(jobs)),
		PartitionedPageMetadata: public.PartitionedPageMetadata{
			Page: int(*request.Params.Page),
			Size: int(*request.Params.Size),
		},
	}

	count := 0
	totalCount := int32(0)
	for i, partitionJobs := range jobs {
		jobsPage.Partitions[i] = public.PartitionJobs{
			Items:      make([]public.Job, len(partitionJobs.GetJobs())),
			Partition:  int(partitionJobs.GetPartitionId()),
			TotalCount: int(partitionJobs.GetTotalCount()),
		}
		count += len(partitionJobs.GetJobs())
		totalCount += partitionJobs.GetTotalCount()
		for k, job := range partitionJobs.GetJobs() {
			mappedJob, err := s.mapProtoJob(job)
			if err != nil {
				return public.GetJobs500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
			}
			jobsPage.Partitions[i].Items[k] = mappedJob
		}
	}
	jobsPage.Count = count
	jobsPage.TotalCount = int(totalCount)
	return jobsPage, nil
}

func (s *Server) GetJob(ctx context.Context, request public.GetJobRequestObject) (public.GetJobResponseObject, error) {
	job, err := s.node.GetJob(ctx, request.JobKey)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetJob502JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.GetJob404JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetJob503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetJob500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetJob500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	mappedJob, err := s.mapProtoJob(job)
	if err != nil {
		return public.GetJob500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	return public.GetJob200JSONResponse(mappedJob), nil
}

// ExtendJobLock moves the lock deadline of a stream-delivered job. The
// partition leader answers from memory while the lock is held, and only on a
// refusal looks the job up in its own database to tell an unknown key (404)
// apart from a lock which merely lapsed (409).
func (s *Server) ExtendJobLock(ctx context.Context, request public.ExtendJobLockRequestObject) (public.ExtendJobLockResponseObject, error) {
	if request.Body == nil || strings.TrimSpace(request.Body.ClientId) == "" {
		return public.ExtendJobLock400JSONResponse(zenerr.BadRequest(fmt.Errorf("clientId is required: the client id of the job stream the job was delivered to")).ToApiError()), nil
	}
	lockDuration, err := parseLockDuration(request.Body.LockDuration)
	if err != nil {
		return public.ExtendJobLock400JSONResponse(zenerr.BadRequest(err).ToApiError()), nil
	}
	lockUntil, err := s.node.ExtendJobLock(ctx, request.JobKey, request.Body.ClientId, lockDuration, request.Body.DeliveryToken)
	if err == nil {
		return public.ExtendJobLock200JSONResponse{LockUntil: lockUntil}, nil
	}
	var zerr *zenerr.ZenError
	if !errors.As(err, &zerr) {
		return public.ExtendJobLock500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	switch zerr.Code {
	case zenerr.ClusterErrorCode:
		return public.ExtendJobLock502JSONResponse(zerr.ToApiError()), nil
	case zenerr.ConflictCode:
		return public.ExtendJobLock409JSONResponse(zerr.ToApiError()), nil
	case zenerr.NotFoundCode:
		return public.ExtendJobLock404JSONResponse(zerr.ToApiError()), nil
	case zenerr.BadRequestCode:
		return public.ExtendJobLock400JSONResponse(zerr.ToApiError()), nil
	case zenerr.UnavailableCode:
		return public.ExtendJobLock503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
	default:
		return public.ExtendJobLock500JSONResponse(trackInternalServerError(ctx, zerr)), nil
	}
}

// parseLockDuration turns the optional ISO-8601 duration of an extend-lock
// request into a time.Duration; absent means zero, i.e. the subscription's
// value. Calendar units are resolved against now. A duration longer than a
// time.Duration can hold saturates at the maximum, which the engine cap then
// lowers, like an oversized millisecond count on the job stream does; left
// to plain arithmetic it would wrap, and PT5124096H would come out as some
// twenty-five minutes, a lock far shorter than the caller asked for.
func parseLockDuration(raw *string) (time.Duration, error) {
	if raw == nil || strings.TrimSpace(*raw) == "" {
		return 0, nil
	}
	parsed, err := duration.ParseISO8601(strings.TrimSpace(*raw))
	if err != nil {
		return 0, fmt.Errorf("lockDuration %q is not an ISO-8601 duration such as PT5M: %w", *raw, err)
	}
	lockDuration := saturatingSum(calendarPartOf(parsed, time.Now()), timePartOf(parsed))
	if lockDuration <= 0 {
		return 0, fmt.Errorf("lockDuration %q must be positive", *raw)
	}
	return lockDuration, nil
}

// calendarPartOf resolves the years, months, weeks and days of an ISO-8601
// duration against now. A time.Duration holds under 293 years, so a calendar
// part with more of any unit saturates before it reaches the date arithmetic,
// which would wrap on such counts.
func calendarPartOf(parsed duration.Duration, now time.Time) time.Duration {
	const maxYears = 293
	if parsed.Y > maxYears || parsed.M > maxYears*12 || parsed.W > maxYears*53 || parsed.D > maxYears*366 {
		return time.Duration(math.MaxInt64)
	}
	// Sub saturates, so a sum of the bounded units beyond the maximum is safe
	return now.AddDate(parsed.Y, parsed.M, parsed.W*7+parsed.D).Sub(now)
}

// timePartOf converts the hours, minutes and seconds of an ISO-8601 duration
// into a time.Duration, saturating at the maximum instead of wrapping.
func timePartOf(parsed duration.Duration) time.Duration {
	return extensions.FixedLengthOf(duration.Duration{TH: parsed.TH, TM: parsed.TM, TS: parsed.TS})
}

// saturatingSum adds two non-negative durations, saturating at the maximum.
func saturatingSum(a, b time.Duration) time.Duration {
	if a > time.Duration(math.MaxInt64)-b {
		return time.Duration(math.MaxInt64)
	}
	return a + b
}

func (s *Server) FailJob(ctx context.Context, request public.FailJobRequestObject) (public.FailJobResponseObject, error) {
	if request.Body.Retries != nil && *request.Body.Retries < 0 {
		return public.FailJob400JSONResponse(zenerr.BadRequest(fmt.Errorf("retries must not be negative, got %d", *request.Body.Retries)).ToApiError()), nil
	}
	var retryBackoff *time.Duration
	if request.Body.RetryBackoff != nil {
		backoff, err := extensions.ParseBackoffDuration(*request.Body.RetryBackoff)
		if err != nil {
			return public.FailJob400JSONResponse(zenerr.BadRequest(fmt.Errorf("retryBackoff: %w", err)).ToApiError()), nil
		}
		retryBackoff = &backoff
	}
	var errorCode *string
	if code := ptr.Deref(request.Body.ErrorCode, ""); code != "" {
		errorCode = &code
	}
	err := s.node.FailJob(ctx, request.JobKey, ptr.Deref(request.Body.ClientId, ""), ptr.Deref(request.Body.Message, ""), errorCode,
		ptr.Deref(request.Body.Variables, map[string]any{}), request.Body.Retries, retryBackoff, request.Body.DeliveryToken)

	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.FailJob502JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.FailJob400JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.FailJob404JSONResponse(zerr.ToApiError()), nil
			case zenerr.ConflictCode:
				return public.FailJob409JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.FailJob503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.FailJob500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.FailJob500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	return public.FailJob204Response{}, nil
}

// UpdateJobRetries sets the remaining retries of an active or failed job.
func (s *Server) UpdateJobRetries(ctx context.Context, request public.UpdateJobRetriesRequestObject) (public.UpdateJobRetriesResponseObject, error) {
	if request.Body.Retries < 1 {
		return public.UpdateJobRetries400JSONResponse(zenerr.BadRequest(fmt.Errorf("retries must be at least 1, got %d", request.Body.Retries)).ToApiError()), nil
	}
	err := s.node.UpdateJobRetries(ctx, request.JobKey, request.Body.Retries, request.Body.RetryAt)
	if err == nil {
		return public.UpdateJobRetries204Response{}, nil
	}
	var zerr *zenerr.ZenError
	if !errors.As(err, &zerr) {
		return public.UpdateJobRetries500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	switch zerr.Code {
	case zenerr.ClusterErrorCode:
		return public.UpdateJobRetries502JSONResponse(zerr.ToApiError()), nil
	case zenerr.BadRequestCode:
		return public.UpdateJobRetries400JSONResponse(zerr.ToApiError()), nil
	case zenerr.NotFoundCode:
		return public.UpdateJobRetries404JSONResponse(zerr.ToApiError()), nil
	case zenerr.ConflictCode:
		return public.UpdateJobRetries409JSONResponse(zerr.ToApiError()), nil
	case zenerr.UnavailableCode:
		return public.UpdateJobRetries503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
	default:
		return public.UpdateJobRetries500JSONResponse(trackInternalServerError(ctx, zerr)), nil
	}
}

// maxJobFailuresPageSize is the largest page of job failures one request
// reads; the partition answering the page enforces the same bound.
const maxJobFailuresPageSize = server.MaxJobFailuresPageSize

// GetJobFailures lists the failures without an error code of a job, newest first.
func (s *Server) GetJobFailures(ctx context.Context, request public.GetJobFailuresRequestObject) (public.GetJobFailuresResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)
	page, size := *request.Params.Page, *request.Params.Size
	if page < 1 || size < 1 || size > maxJobFailuresPageSize {
		return public.GetJobFailures400JSONResponse(zenerr.BadRequest(fmt.Errorf("page must be at least 1 and size between 1 and %d, got page %d and size %d", maxJobFailuresPageSize, page, size)).ToApiError()), nil
	}
	resp, err := s.node.GetJobFailures(ctx, request.JobKey, page, size)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.NotFoundCode:
				return public.GetJobFailures404JSONResponse(zerr.ToApiError()), nil
			case zenerr.ClusterErrorCode:
				return public.GetJobFailures502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetJobFailures503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			}
		}
		return public.GetJobFailures500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}
	items := make([]public.JobFailure, len(resp.GetFailures()))
	for i, failure := range resp.GetFailures() {
		items[i] = public.JobFailure{
			Key:                failure.GetKey(),
			JobKey:             failure.GetJobKey(),
			ProcessInstanceKey: failure.GetProcessInstanceKey(),
			Attempt:            failure.GetAttempt(),
			FailedAt:           time.UnixMilli(failure.GetFailedAt()),
			RetryAt:            unixMilliPtrToTime(failure.RetryAt),
			Message:            failure.GetMessage(),
			IncidentKey:        failure.IncidentKey,
		}
	}
	return public.GetJobFailures200JSONResponse{
		Items: items,
		PageMetadata: public.PageMetadata{
			Count:      len(items),
			Page:       int(page),
			Size:       int(size),
			TotalCount: int(resp.GetTotalCount()),
		},
	}, nil
}

// unixMilliPtrToTime turns an optional unix millisecond timestamp of the wire into a time.
func unixMilliPtrToTime(unixMilli *int64) *time.Time {
	if unixMilli == nil {
		return nil
	}
	return new(time.UnixMilli(*unixMilli))
}

func (s *Server) mapProtoJob(job *proto.Job) (public.Job, error) {
	if job == nil {
		return public.Job{}, fmt.Errorf("job is nil")
	}

	inputVars := map[string]any{}
	if len(job.GetInputVariables()) > 0 {
		if err := json.Unmarshal(job.GetInputVariables(), &inputVars); err != nil {
			return public.Job{}, fmt.Errorf("failed to unmarshal input variables: %w", err)
		}
	}

	var outputVars *map[string]any
	if len(job.GetOutputVariables()) > 0 {
		vars := map[string]any{}
		if err := json.Unmarshal(job.GetOutputVariables(), &vars); err != nil {
			return public.Job{}, fmt.Errorf("failed to unmarshal output variables: %w", err)
		}
		outputVars = &vars
	}

	jobState, stateErr := getRestJobState(runtime.ActivityState(job.GetState()))
	if stateErr != nil {
		return public.Job{}, stateErr
	}

	assignee := job.Assignee
	if assignee != nil && *assignee == "<nil>" {
		assignee = nil
	}

	var taskHeaders *map[string]string
	if len(job.GetHeaders()) > 0 {
		headers := job.GetHeaders()
		taskHeaders = &headers
	}

	var listenerEventType *public.JobListenerEventType
	if eventType := job.GetListenerEventType(); eventType != "" {
		listenerEventType = new(public.JobListenerEventType(eventType))
	}

	return public.Job{
		CreatedAt:          time.UnixMilli(job.GetCreatedAt()),
		ElementId:          job.GetElementId(),
		ElementType:        job.GetElementType(),
		ListenerEventType:  listenerEventType,
		Key:                job.GetKey(),
		ProcessInstanceKey: job.GetProcessInstanceKey(),
		ElementInstanceKey: job.GetElementInstanceKey(),
		State:              jobState,
		Type:               job.GetType(),
		InputVariables:     inputVars,
		TaskHeaders:        taskHeaders,
		OutputVariables:    outputVars,
		Assignee:           assignee,
		Retries:            job.Retries,
		Attempts:           job.Attempts,
		RetryAt:            unixMilliPtrToTime(job.RetryAt),
		LastFailureMessage: job.LastFailureMessage,
		RetryBackoff:       job.RetryBackoff,
		DeliveryToken:      job.DeliveryToken,
	}, nil
}

// jobStateToActivityState maps a REST job state filter to the activity state
// stored on a job. It returns false when the state is not supported.
func jobStateToActivityState(state public.JobState) (runtime.ActivityState, bool) {
	switch state {
	case public.JobStateActive:
		return runtime.ActivityStateActive, true
	case public.JobStateCompleted:
		return runtime.ActivityStateCompleted, true
	case public.JobStateFailed:
		return runtime.ActivityStateFailed, true
	case public.JobStateTerminated:
		return runtime.ActivityStateTerminated, true
	default:
		return 0, false
	}
}

func getRestJobState(state runtime.ActivityState) (public.JobState, error) {
	switch state {
	case runtime.ActivityStateActive:
		return public.JobStateActive, nil
	case runtime.ActivityStateCompleted:
		return public.JobStateCompleted, nil
	case runtime.ActivityStateTerminated:
		return public.JobStateTerminated, nil
	case runtime.ActivityStateFailed:
		return public.JobStateFailed, nil
	default:
		return "", fmt.Errorf("unexpected runtime.ActivityState: %#v", state)
	}
}

func getRestProcessInstanceState(state runtime.ActivityState) (public.ProcessInstanceState, error) {
	switch state {
	case runtime.ActivityStateReady:
		return public.ProcessInstanceStateActive, nil
	case runtime.ActivityStateActive:
		return public.ProcessInstanceStateActive, nil
	case runtime.ActivityStateCompleted:
		return public.ProcessInstanceStateCompleted, nil
	case runtime.ActivityStateFailed:
		return public.ProcessInstanceStateFailed, nil
	case runtime.ActivityStateTerminated:
		return public.ProcessInstanceStateTerminated, nil
	default:
		return "", fmt.Errorf("unexpected runtime.ActivityState: %#v", state)
	}
}

func getRestProcessInstanceType(state runtime.ProcessType) (public.ProcessInstanceProcessType, error) {
	switch state {
	case runtime.ProcessTypeDefault:
		return public.ProcessInstanceProcessTypeDefault, nil
	case runtime.ProcessTypeSubProcess:
		return public.ProcessInstanceProcessTypeSubprocess, nil
	case runtime.ProcessTypeCallActivity:
		return public.ProcessInstanceProcessTypeCallActivity, nil
	case runtime.ProcessTypeMultiInstance:
		return public.ProcessInstanceProcessTypeMultiInstance, nil
	default:
		return "", fmt.Errorf("unexpected runtime.ProcessType: %#v", state)
	}
}

func messageSubscriptionStateToInt64(p *public.EventSubscriptionState) *int64 {
	if p == nil {
		return nil
	}
	var v int64
	switch *p {
	case public.EventSubscriptionStateActive:
		v = int64(runtime.ActivityStateActive)
	case public.EventSubscriptionStateCompensated:
		v = int64(runtime.ActivityStateCompensated)
	case public.EventSubscriptionStateCompensating:
		v = int64(runtime.ActivityStateCompensating)
	case public.EventSubscriptionStateCompleted:
		v = int64(runtime.ActivityStateCompleted)
	case public.EventSubscriptionStateCompleting:
		v = int64(runtime.ActivityStateCompleting)
	case public.EventSubscriptionStateFailed:
		v = int64(runtime.ActivityStateFailed)
	case public.EventSubscriptionStateFailing:
		v = int64(runtime.ActivityStateFailing)
	case public.EventSubscriptionStateReady:
		v = int64(runtime.ActivityStateReady)
	case public.EventSubscriptionStateTerminated:
		v = int64(runtime.ActivityStateTerminated)
	case public.EventSubscriptionStateTerminating:
		v = int64(runtime.ActivityStateTerminating)
	case public.EventSubscriptionStateWithdrawn:
		v = int64(runtime.ActivityStateWithdrawn)
	default:
		return nil
	}
	return &v
}

func timerSubscriptionStateToInt64(p *public.EventSubscriptionState) *int64 {
	if p == nil {
		return nil
	}
	var v int64
	switch *p {
	case public.EventSubscriptionStateActive:
		v = int64(runtime.TimerStateCreated)
	case public.EventSubscriptionStateCompleted:
		v = int64(runtime.TimerStateTriggered)
	case public.EventSubscriptionStateWithdrawn:
		v = int64(runtime.TimerStateCancelled)
	default:
		return nil
	}
	return &v
}

func errorSubscriptionStateToInt64(p *public.EventSubscriptionState) *int64 {
	if p == nil {
		return nil
	}
	var v int64
	switch *p {
	case public.EventSubscriptionStateActive:
		v = int64(runtime.ErrorStateCreated)
	case public.EventSubscriptionStateWithdrawn:
		v = int64(runtime.ErrorStateCancelled)
	default:
		return nil
	}
	return &v
}

func activityStateToEventSubscriptionState(state runtime.ActivityState) (public.EventSubscriptionState, error) {
	switch state {
	case runtime.ActivityStateActive:
		return public.EventSubscriptionStateActive, nil
	case runtime.ActivityStateCompensated:
		return public.EventSubscriptionStateCompensated, nil
	case runtime.ActivityStateCompensating:
		return public.EventSubscriptionStateCompensating, nil
	case runtime.ActivityStateCompleted:
		return public.EventSubscriptionStateCompleted, nil
	case runtime.ActivityStateCompleting:
		return public.EventSubscriptionStateCompleting, nil
	case runtime.ActivityStateFailed:
		return public.EventSubscriptionStateFailed, nil
	case runtime.ActivityStateFailing:
		return public.EventSubscriptionStateFailing, nil
	case runtime.ActivityStateReady:
		return public.EventSubscriptionStateReady, nil
	case runtime.ActivityStateTerminated:
		return public.EventSubscriptionStateTerminated, nil
	case runtime.ActivityStateTerminating:
		return public.EventSubscriptionStateTerminating, nil
	case runtime.ActivityStateWithdrawn:
		return public.EventSubscriptionStateWithdrawn, nil
	default:
		return "", fmt.Errorf("unexpected runtime.ActivityState: %#v", state)
	}
}

func (s *Server) GetIncidents(ctx context.Context, request public.GetIncidentsRequestObject) (public.GetIncidentsResponseObject, error) {
	defaultPagination(&request.Params.Page, &request.Params.Size)
	var state *string
	if request.Params.State != nil {
		state = (*string)(request.Params.State)
	}
	incidents, err := s.node.GetIncidents(ctx, *request.Params.Page, *request.Params.Size, request.ProcessInstanceKey, state)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.GetIncidents502JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.GetIncidents503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.GetIncidents500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.GetIncidents500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	resp := make([]public.Incident, len(incidents.Incidents))
	for i, incident := range incidents.Incidents {
		resp[i] = public.Incident{
			Key:                incident.GetKey(),
			ElementInstanceKey: incident.GetElementInstanceKey(),
			ElementId:          incident.GetElementId(),
			CreatedAt:          time.UnixMilli(incident.GetCreatedAt()),
			ResolvedAt: func() *time.Time {
				if incident.ResolvedAt != nil {
					return new(time.UnixMilli(incident.GetResolvedAt()))
				}
				return nil
			}(),
			ProcessInstanceKey: incident.GetProcessInstanceKey(),
			Message:            incident.GetMessage(),
			ExecutionToken:     incident.GetExecutionToken(),
			JobKey:             incident.JobKey,
		}
	}
	return public.GetIncidents200JSONResponse{
		Items: resp,
		PageMetadata: public.PageMetadata{
			Count:      len(resp),
			Page:       int(*request.Params.Page),
			Size:       int(*request.Params.Size),
			TotalCount: int(*incidents.TotalCount),
		},
	}, nil
}

// ResolveIncident resolves an incident, giving the job it leaves waiting the
// retries of the optional body in the same transaction.
func (s *Server) ResolveIncident(ctx context.Context, request public.ResolveIncidentRequestObject) (public.ResolveIncidentResponseObject, error) {
	var retries *int32
	var retryAt *time.Time
	if request.Body != nil {
		retries, retryAt = request.Body.Retries, request.Body.RetryAt
	}
	if retryAt != nil && retries == nil {
		return public.ResolveIncident400JSONResponse(zenerr.BadRequest(errors.New("retryAt can only be given together with retries")).ToApiError()), nil
	}
	err := s.node.ResolveIncident(ctx, request.IncidentKey, retries, retryAt)

	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.ResolveIncident502JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.ResolveIncident400JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.ResolveIncident404JSONResponse(zerr.ToApiError()), nil
			case zenerr.ConflictCode:
				return public.ResolveIncident409JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.ResolveIncident503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.ResolveIncident500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.ResolveIncident500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	return public.ResolveIncident201Response{}, nil
}

func (s *Server) ModifyProcessInstance(ctx context.Context, request public.ModifyProcessInstanceRequestObject) (public.ModifyProcessInstanceResponseObject, error) {
	variables := make(map[string]interface{})
	if request.Body.Variables != nil {
		variables = *request.Body.Variables
	}

	var elementInstancesToStart []string
	if request.Body.ElementInstancesToStart != nil {
		elementInstancesToStart = make([]string, 0, len(*request.Body.ElementInstancesToStart))
		for _, data := range *request.Body.ElementInstancesToStart {
			elementInstancesToStart = append(elementInstancesToStart, data.ElementId)
		}
	}

	var elementInstancesToTerminate []int64
	if request.Body.ElementInstancesToTerminate != nil {
		elementInstancesToTerminate = make([]int64, 0, len(*request.Body.ElementInstancesToTerminate))
		for _, data := range *request.Body.ElementInstancesToTerminate {
			elementInstancesToTerminate = append(elementInstancesToTerminate, data.ElementInstanceKey)
		}
	}

	process, activeElementInstances, err := s.node.ModifyProcessInstance(ctx, request.Body.ProcessInstanceKey, elementInstancesToTerminate, elementInstancesToStart, variables)
	if err != nil {
		var zerr *zenerr.ZenError
		if errors.As(err, &zerr) {
			switch zerr.Code {
			case zenerr.ClusterErrorCode:
				return public.ModifyProcessInstance502JSONResponse(zerr.ToApiError()), nil
			case zenerr.BadRequestCode:
				return public.ModifyProcessInstance400JSONResponse(zerr.ToApiError()), nil
			case zenerr.NotFoundCode:
				return public.ModifyProcessInstance404JSONResponse(zerr.ToApiError()), nil
			case zenerr.UnavailableCode:
				return public.ModifyProcessInstance503JSONResponse{ServiceUnavailableJSONResponse: serviceUnavailable(zerr)}, nil
			default:
				return public.ModifyProcessInstance500JSONResponse(trackInternalServerError(ctx, zerr)), nil
			}
		}
		return public.ModifyProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	processVars := make(map[string]any)
	err = json.Unmarshal(process.GetVariables(), &processVars)
	if err != nil {
		return public.ModifyProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(err))), nil
	}

	respActiveElementInstances := make([]public.ElementInstance, 0, len(activeElementInstances))
	for _, elementInstance := range activeElementInstances {
		respActiveElementInstances = append(respActiveElementInstances, public.ElementInstance{
			CreatedAt:          time.UnixMilli(elementInstance.GetCreatedAt()),
			ElementId:          elementInstance.GetElementId(),
			ElementInstanceKey: elementInstance.GetElementInstanceKey(),
			State:              runtime.ActivityState(elementInstance.GetState()).String(),
		})
	}

	processInstanceType, errInstanceType := getRestProcessInstanceType(runtime.ProcessType(process.GetType()))
	if errInstanceType != nil {
		return public.ModifyProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(errInstanceType))), nil
	}

	processInstanceState, errInstanceState := getRestProcessInstanceState(runtime.ActivityState(process.GetState()))
	if errInstanceState != nil {
		return public.ModifyProcessInstance500JSONResponse(trackInternalServerError(ctx, zenerr.TechnicalError(errInstanceState))), nil
	}

	return public.ModifyProcessInstance201JSONResponse{
		ProcessInstance: &public.ProcessInstance{
			ProcessInstancesSimple: public.ProcessInstancesSimple{
				CreatedAt:            time.UnixMilli(process.GetCreatedAt()),
				Version:              int(process.GetVersion()),
				VersionTag:           optionalString(process.GetVersionTag()),
				Key:                  process.GetKey(),
				ProcessDefinitionKey: process.GetDefinitionKey(),
				ProcessType:          processInstanceType,
				State:                processInstanceState,
				Variables:            processVars,
			},
		},
		ActiveElementInstances: &respActiveElementInstances,
	}, nil
}

func writeError(w http.ResponseWriter, _ *http.Request, status int, resp interface{}) {
	w.WriteHeader(status)
	body, err := json.Marshal(resp)
	if err != nil {
		log.Error("Server error: %s", err)
	} else if _, err := w.Write(body); err != nil {
		log.Error("Failed to write error response body: %s", err)
	}
}

// serviceUnavailable answers a partition which cannot serve at the moment. It
// is an expected condition, so it is not tracked like an internal error.
func serviceUnavailable(err *zenerr.ZenError) public.ServiceUnavailableJSONResponse {
	return public.ServiceUnavailableJSONResponse(err.ToApiError())
}

func trackInternalServerError(ctx context.Context, err *zenerr.ZenError) public.Error {
	return trackInternalServerErrorResponse(ctx, err, err.ToApiError())
}

func trackInternalServerErrorResponse(ctx context.Context, err error, response public.Error) public.Error {
	errortracking.CaptureUnexpected(ctx, "", err)
	return response
}

func defaultPagination(page **int32, size **int32) {
	if *page == nil {
		p := PaginationDefaultPage
		*page = &p
	}
	if *size == nil {
		s := PaginationDefaultSize
		*size = &s
	}
}

func getEvaluatedDecisionsResponse(evaluatedDecisions []dmn.EvaluatedDecisionResult) []public.EvaluatedDecision {
	responseEvaluatedDecisions := make([]public.EvaluatedDecision, 0)
	for decisionIdx := range evaluatedDecisions {
		evaluatedDecision := evaluatedDecisions[decisionIdx]
		responseEvaluatedInputs := make([]public.EvaluatedInput, 0)
		for inputIdx := range evaluatedDecision.EvaluatedInputs {
			evaluatedInput := evaluatedDecision.EvaluatedInputs[inputIdx]
			responseEvaluatedInputs = append(responseEvaluatedInputs, public.EvaluatedInput{
				InputId:         &evaluatedInput.InputId,
				InputExpression: &evaluatedInput.InputExpression,
				InputName:       &evaluatedInput.InputName,
				InputValue:      &evaluatedInput.InputValue,
			})
		}
		responseMatchedRules := make([]public.MatchedRule, 0)
		for ruleIdx := range evaluatedDecision.MatchedRules {
			matchedRule := evaluatedDecision.MatchedRules[ruleIdx]
			responseOutputs := make([]public.EvaluatedOutput, 0)
			for outputIdx := range matchedRule.EvaluatedOutputs {
				evaluatedOutput := matchedRule.EvaluatedOutputs[outputIdx]
				responseOutputs = append(responseOutputs, public.EvaluatedOutput{
					OutputId:    &evaluatedOutput.OutputId,
					OutputName:  &evaluatedOutput.OutputName,
					OutputValue: &evaluatedOutput.OutputValue,
				})
			}
			responseMatchedRules = append(responseMatchedRules, public.MatchedRule{
				RuleId:           &matchedRule.RuleId,
				RuleIndex:        &matchedRule.RuleIndex,
				EvaluatedOutputs: &responseOutputs,
			})
		}
		responseEvaluatedDecisions = append(responseEvaluatedDecisions, public.EvaluatedDecision{
			DecisionId:   &evaluatedDecision.DecisionId,
			DecisionName: &evaluatedDecision.DecisionName,
			DecisionType: new(public.EvaluatedDecisionDecisionType(evaluatedDecision.DecisionType)),
			Inputs:       &responseEvaluatedInputs,
			MatchedRules: &responseMatchedRules,
			Outputs:      nil, // TODO What should be here? Total matchedRules outputs?
		})
	}
	return responseEvaluatedDecisions
}
