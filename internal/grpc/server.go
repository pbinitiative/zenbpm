package grpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/hashicorp/go-hclog"
	"github.com/pbinitiative/zenbpm/internal/cluster"
	"github.com/pbinitiative/zenbpm/internal/cluster/jobmanager"
	"github.com/pbinitiative/zenbpm/internal/cluster/zenerr"
	"github.com/pbinitiative/zenbpm/internal/grpc/interceptor/recovery"
	"github.com/pbinitiative/zenbpm/internal/safego"
	"github.com/pbinitiative/zenbpm/pkg/zenclient/proto"
	"go.opentelemetry.io/otel"

	"github.com/pbinitiative/zenbpm/internal/log"
	otelpropagation "go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	oteltracing "google.golang.org/grpc/experimental/opentelemetry"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats/opentelemetry"
	"google.golang.org/grpc/status"
)

type Server struct {
	ctx context.Context
	proto.UnimplementedZenBpmServer
	jobManager jobManager
	addr       string // Address this server is listening on
	server     *grpc.Server
	logger     hclog.Logger
}

type jobManager interface {
	AddClient(context.Context, jobmanager.ClientID, chan jobmanager.Job) error
	RemoveClient(context.Context, jobmanager.ClientID)
	AddClientJobSub(context.Context, jobmanager.ClientID, jobmanager.JobType, jobmanager.SubscriptionSettings) error
	RemoveClientJobSub(context.Context, jobmanager.ClientID, jobmanager.JobType) error
	CompleteJobReq(context.Context, jobmanager.ClientID, int64, map[string]any) error
	FailJobReq(ctx context.Context, clientID jobmanager.ClientID, jobKey int64, message string, errorCode *string, variables map[string]any, retries *int32, retryBackoff *time.Duration, deliveryToken *int64) error
	ExtendJobLockReq(ctx context.Context, clientID jobmanager.ClientID, jobKey int64, duration time.Duration, deliveryToken *int64) (time.Time, error)
}

// NewServer returns a new instance of ZenBpm GRPC server
func NewServer(ctx context.Context, node *cluster.ZenNode, addr string) *Server {
	textMapPropagator := otelpropagation.TraceContext{}
	serverOption := opentelemetry.ServerOption(opentelemetry.Options{
		MetricsOptions: opentelemetry.MetricsOptions{MeterProvider: otel.GetMeterProvider()},
		TraceOptions:   oteltracing.TraceOptions{TracerProvider: otel.GetTracerProvider(), TextMapPropagator: textMapPropagator}})

	grpcServer := grpc.NewServer(
		serverOption,
		grpc.ChainUnaryInterceptor(recovery.UnaryServerInterceptor()),
		grpc.ChainStreamInterceptor(recovery.StreamServerInterceptor()),
	)
	server := &Server{
		jobManager: node.JobManager,
		addr:       addr,
		server:     grpcServer,
		ctx:        ctx,
		logger:     hclog.Default().Named("public-grpc-server"),
	}
	proto.RegisterZenBpmServer(grpcServer, server)

	return server
}

var _ proto.ZenBpmServer = &Server{}

// Start starts the ZenBPM GRPC server.
func (s *Server) Start() {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		log.Error("failed to listen: %v", err)
		return
	}
	safego.Go("grpc-server-serve", safego.DefaultLogger, func() {
		log.Info("ZenBpm GRPC server listening on %s", s.addr)
		err := s.server.Serve(listener)
		if err != nil {
			log.Error("ZenBPM GRPC server startup failed: %s", err)
		}
	})
}

// Stop stops the ZenBPM GRPC server.
func (s *Server) Stop() {
	s.server.Stop()
}

func (s *Server) JobStream(stream grpc.BidiStreamingServer[proto.JobStreamRequest, proto.JobStreamResponse]) error {
	clientID := getClientID(stream.Context())
	if (clientID) == "" {
		clientID = jobmanager.ClientID(uuid.New().String())
	}
	clientCh := make(chan jobmanager.Job)
	err := s.jobManager.AddClient(stream.Context(), clientID, clientCh)
	if err != nil {
		return fmt.Errorf("failed to add client: %w", err)
	}
	defer s.jobManager.RemoveClient(s.ctx, clientID)
	// Send the headers before any job: a first send writes them, and for a
	// client that left it can race the status gRPC writes as Recv fails, and
	// fail with Internal. They follow AddClient, so a refused registration is
	// still answered without headers, which a client's retry policy can retry.
	if err := sendJobStreamHeaders(stream); err != nil {
		s.logSendError(err, "Failed to send the job stream headers", "clientID", clientID)
		return nil
	}
	sendMu := &sync.Mutex{}
	requests := &jobStreamRequests{}
	recvDone := make(chan struct{})
	safego.Go("grpc-job-stream-recv", safego.DefaultLogger, func() {
		defer close(recvDone)
		s.recvClientRequests(stream, clientID, sendMu, requests)
	})
	s.sendClientJobs(stream, clientID, clientCh, recvDone, sendMu)
	// The client is removed, and gRPC writes the status, once the handler
	// returns, so no request may be carried out or answered after that: the
	// handler waits for the request in progress and refuses the next ones.
	// It does not wait for the receive loop. On a stopping server Recv blocks
	// as long as the stream lasts, and on a stream the client left the next
	// requests could not be answered, while waiting for them would keep the
	// client registered, and refuse a worker that reconnects with its ID.
	// The request in progress runs on the stream context: when the client
	// left, it ends at once; when this server stops it runs to its end, which
	// a graceful stop of the gRPC server then waits for too.
	requests.close()
	return nil
}

// jobStreamRequests lets the handler of a job stream wait for the request its
// receive loop is carrying out, and refuse the next ones, before it returns.
type jobStreamRequests struct {
	mu     sync.Mutex
	closed atomic.Bool
}

// handle carries out a request with handleRequest, which reports whether the
// receive loop goes on, unless the handler no longer takes requests: then
// handled is false.
func (r *jobStreamRequests) handle(handleRequest func() bool) (handled bool, more bool) {
	if r.closed.Load() {
		return false, false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	// close may have run while this waited for the lock
	if r.closed.Load() {
		return false, false
	}
	return true, handleRequest()
}

// close refuses the next requests, those already waiting included, and
// returns once the request in progress was carried out.
func (r *jobStreamRequests) close() {
	r.closed.Store(true)
	r.mu.Lock()
	defer r.mu.Unlock()
}

// recvClientRequests carries out the requests of a job-stream client until
// the stream ends, an answer cannot be sent, or the handler of the stream no
// longer takes requests (see jobStreamRequests).
func (s *Server) recvClientRequests(stream grpc.BidiStreamingServer[proto.JobStreamRequest, proto.JobStreamResponse], clientID jobmanager.ClientID, sendMu *sync.Mutex, requests *jobStreamRequests) {
	for {
		clientReq, err := stream.Recv()
		if err == io.EOF {
			// read done.
			return
		}
		if zenerr.IsCanceled(err) {
			// stream closed: the client disconnected or the node shuts down
			s.logger.Debug("Stream context cancelled", "clientID", clientID, "err", err)
			return
		}
		if err != nil {
			s.logger.Error("Failed to receive a job stream request", "clientID", clientID, "err", err)
			return
		}
		handled, more := requests.handle(func() bool {
			return s.handleClientRequest(stream, clientID, sendMu, clientReq)
		})
		if !handled {
			s.logger.Debug("Dropped a job stream request received as the stream ends", append([]any{"clientID", clientID}, requestSummary(clientReq)...)...)
			return
		}
		if !more {
			return
		}
	}
}

// requestSummary names a job-stream request for the log: its kind, and the job
// it is about, if any.
func requestSummary(req *proto.JobStreamRequest) []any {
	summary := []any{"request", fmt.Sprintf("%T", req.Request)}
	switch r := req.Request.(type) {
	case *proto.JobStreamRequest_Complete:
		summary = append(summary, "jobKey", r.Complete.GetKey())
	case *proto.JobStreamRequest_Fail:
		summary = append(summary, "jobKey", r.Fail.GetKey())
	case *proto.JobStreamRequest_ExtendLock:
		summary = append(summary, "jobKey", r.ExtendLock.GetKey())
	case *proto.JobStreamRequest_Subscription:
		summary = append(summary, "jobType", r.Subscription.GetJobType())
	}
	return summary
}

// handleClientRequest carries out a request of a job-stream client and
// reports whether the receive loop goes on: it stops once an answer cannot be
// sent.
func (s *Server) handleClientRequest(stream grpc.BidiStreamingServer[proto.JobStreamRequest, proto.JobStreamResponse], clientID jobmanager.ClientID, sendMu *sync.Mutex, clientReq *proto.JobStreamRequest) bool {
	switch req := clientReq.Request.(type) {
	case *proto.JobStreamRequest_Complete:
		vars, err := decodeVariables(req.Complete.Variables)
		if err != nil {
			s.logger.Error("failed to decode completed job variables", "clientID", clientID, "jobKey", req.Complete.GetKey(), "variableKeys", variableKeys(req.Complete.Variables), "err", err)
			return s.sendJobStreamResponse(stream, clientID, sendMu, &proto.JobStreamResponse{
				Error: &proto.ErrorResult{
					Code:    new(uint32(proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_INVALID_REQUEST)),
					Message: new("Invalid job variables"),
				},
				Job: &proto.WaitingJob{
					Key: req.Complete.Key,
				},
			})
		}
		err = s.jobManager.CompleteJobReq(stream.Context(), clientID, req.Complete.GetKey(), vars)
		if err != nil {
			s.logJobRequestError(err, "failed to complete job for job-stream client", "clientID", clientID, "jobKey", req.Complete.GetKey(), "variableKeys", variableKeys(req.Complete.Variables), "err", err)
			return s.sendJobStreamResponse(stream, clientID, sendMu, &proto.JobStreamResponse{
				Error: completeJobError(err),
				Job: &proto.WaitingJob{
					Key: req.Complete.Key,
				},
			})
		}
	case *proto.JobStreamRequest_Fail:
		vars, err := decodeVariables(req.Fail.Variables)
		if err != nil {
			s.logger.Error("failed to decode failed job variables", "clientID", clientID, "jobKey", req.Fail.GetKey(), "variableKeys", variableKeys(req.Fail.Variables), "err", err)
			return s.sendJobStreamResponse(stream, clientID, sendMu, &proto.JobStreamResponse{
				Error: &proto.ErrorResult{
					Code:    new(uint32(proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_INVALID_REQUEST)),
					Message: new("Invalid job variables"),
				},
				Job: &proto.WaitingJob{
					Key: req.Fail.Key,
				},
			})
		}
		err = s.jobManager.FailJobReq(stream.Context(), clientID, req.Fail.GetKey(), req.Fail.GetMessage(), req.Fail.ErrorCode, vars,
			req.Fail.Retries, jobmanager.RetryBackoffFromMillis(req.Fail.RetryBackoffMs), deliveryTokenOf(req.Fail.DeliveryToken))
		if err != nil {
			s.logJobRequestError(err, "failed to process job failure request for job-stream client", "clientID", clientID, "jobKey", req.Fail.GetKey(), "variableKeys", variableKeys(req.Fail.Variables), "err", err)
			return s.sendJobStreamResponse(stream, clientID, sendMu, &proto.JobStreamResponse{
				Error: failJobError(err),
				Job: &proto.WaitingJob{
					Key: req.Fail.Key,
				},
			})
		}
	case *proto.JobStreamRequest_ExtendLock:
		return s.sendJobStreamResponse(stream, clientID, sendMu, s.extendLock(stream.Context(), clientID, req.ExtendLock))
	case *proto.JobStreamRequest_Subscription:
		switch req.Subscription.GetType() {
		case proto.StreamSubscriptionRequest_TYPE_UNDEFINED:
		case proto.StreamSubscriptionRequest_TYPE_SUBSCRIBE:
			jobType := jobmanager.JobType(req.Subscription.GetJobType())
			settings := jobmanager.SubscriptionSettings{
				LockDuration:  jobmanager.DurationFromMillis(req.Subscription.GetLockDurationMs()),
				MaxActiveJobs: int(req.Subscription.GetMaxActiveJobs()),
			}
			if err := s.jobManager.AddClientJobSub(stream.Context(), clientID, jobType, settings); err != nil {
				s.logger.Error("failed to subscribe job-stream client", "clientID", clientID, "jobType", jobType, "err", err)
				return s.sendJobStreamResponse(stream, clientID, sendMu, &proto.JobStreamResponse{
					Error: &proto.ErrorResult{
						Code:    nil,
						Message: new(fmt.Sprintf("Failed to subscribe to job type %s", jobType)),
					},
				})
			}
		case proto.StreamSubscriptionRequest_TYPE_UNSUBSCRIBE:
			jobType := jobmanager.JobType(req.Subscription.GetJobType())
			if err := s.jobManager.RemoveClientJobSub(stream.Context(), clientID, jobType); err != nil {
				s.logger.Error("failed to unsubscribe job-stream client", "clientID", clientID, "jobType", jobType, "err", err)
				return s.sendJobStreamResponse(stream, clientID, sendMu, &proto.JobStreamResponse{
					Error: &proto.ErrorResult{
						Code:    nil,
						Message: new(fmt.Sprintf("Failed to unsubscribe from job type %s", jobType)),
					},
				})
			}
		default:
			return s.sendJobStreamResponse(stream, clientID, sendMu, unknownRequestError(req.Subscription.GetType()))
		}
	default:
		return s.sendJobStreamResponse(stream, clientID, sendMu, unknownRequestError(clientReq.Request))
	}
	return true
}

func (s *Server) sendClientJobs(stream grpc.BidiStreamingServer[proto.JobStreamRequest, proto.JobStreamResponse], clientID jobmanager.ClientID, clientCh chan jobmanager.Job, recvDone <-chan struct{}, sendMu *sync.Mutex) {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-stream.Context().Done():
			return
		case <-recvDone:
			return
		case job, ok := <-clientCh:
			if !ok {
				return
			}
			waiting := &proto.WaitingJob{
				Key:            &job.Key,
				InstanceKey:    &job.InstanceKey,
				InputVariables: job.InputVariables,
				Type:           new(string(job.Type)),
				ElementId:      &job.ElementID,
				CreatedAt:      &job.CreatedAt,
				ElementType:    &job.ElementType,
				LockUntil:      &job.LockUntil,
				Retries:        &job.Retries,
				Attempt:        &job.Attempt,
				Headers:        job.Headers,
			}
			// a leader which issues no tokens, during a rolling upgrade, hands
			// out 0; the worker echoes the token it got, and a failure naming 0
			// is refused, while one naming none is recorded
			if job.DeliveryToken > 0 {
				waiting.DeliveryToken = &job.DeliveryToken
			}
			if job.ListenerEventType != "" {
				waiting.ListenerEventType = &job.ListenerEventType
			}
			err := sendJobStreamResponse(stream, sendMu, &proto.JobStreamResponse{Job: waiting})
			if err != nil {
				// gRPC aborts the stream once a send failed; when the handler
				// returns the client is removed, which releases its jobs,
				// this one included, for another delivery (on a node shutting
				// down the removal may not reach the leaders, and the locks
				// lapse instead)
				s.logSendError(err, "Failed to send a job to the job stream", "clientID", clientID, "jobKey", job.Key)
				return
			}
		}
	}
}

// deliveryTokenOf is the delivery a request names. A delivery handed out
// without a token, as by a leader during a rolling upgrade, leaves the field
// out, and a client which copies the field whether or not it is present sends
// 0 for it, which no delivery carries: it names no delivery, like the field
// left out, rather than one never handed out.
func deliveryTokenOf(token *int64) *int64 {
	if token != nil && *token == 0 {
		return nil
	}
	return token
}

// extendLock answers a lock extension with the new deadline, or with an error
// whose code tells a lapsed lock from one held by somebody else. Either answer
// names the job key so the client can match it to its request.
func (s *Server) extendLock(ctx context.Context, clientID jobmanager.ClientID, req *proto.JobExtendLockRequest) *proto.JobStreamResponse {
	lockUntil, err := s.jobManager.ExtendJobLockReq(ctx, clientID, req.GetKey(), jobmanager.DurationFromMillis(req.GetLockDurationMs()), deliveryTokenOf(req.DeliveryToken))
	if err == nil {
		return &proto.JobStreamResponse{
			LockExtended: &proto.LockExtended{Key: req.Key, LockUntil: new(lockUntil.UnixMilli())},
		}
	}
	var code proto.JobStreamErrorCode
	var message string
	switch {
	case errors.Is(err, jobmanager.ErrLockNotHeld):
		code = proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_LOCK_NOT_HELD
		message = "Lock is not held: it lapsed, the job was completed or failed, it was never delivered to this client, or no job has the key"
	case errors.Is(err, jobmanager.ErrLockHeldByOtherClient):
		code = proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_LOCK_HELD_BY_OTHER_CLIENT
		message = "Lock is held by another client"
	case errors.Is(err, jobmanager.ErrLeaderUnavailable):
		s.logger.Warn("leader unavailable for a lock extension of a job-stream client", "clientID", clientID, "jobKey", req.GetKey(), "err", err)
		code = proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_LEADER_UNAVAILABLE
		message = "The leader of the job's partition is unavailable at the moment, retry the extension"
	default:
		s.logger.Error("failed to extend job lock for job-stream client", "clientID", clientID, "jobKey", req.GetKey(), "err", err)
		code = proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_UNSPECIFIED
		message = "Failed to extend job lock"
	}
	return &proto.JobStreamResponse{
		Error:        &proto.ErrorResult{Code: new(uint32(code)), Message: &message},
		LockExtended: &proto.LockExtended{Key: req.Key},
	}
}

// jobStreamErrorCode is the code a job request's error carries to the worker,
// unspecified when the error is none the worker can act on by code.
func jobStreamErrorCode(err error) proto.JobStreamErrorCode {
	switch {
	case errors.Is(err, jobmanager.ErrInvalidJobRequest):
		return proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_INVALID_REQUEST
	case errors.Is(err, jobmanager.ErrJobNotFound):
		return proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_JOB_NOT_FOUND
	case errors.Is(err, jobmanager.ErrJobInTerminalState):
		return proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_JOB_IN_TERMINAL_STATE
	case errors.Is(err, jobmanager.ErrLeaderUnavailable):
		return proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_LEADER_UNAVAILABLE
	}
	return proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_UNSPECIFIED
}

// logJobRequestError logs a completion or failure the engine did not carry
// out. One refused with a code is an expected outcome the worker is told about,
// such as a job a boundary timer terminated while its worker ran, and is
// logged as a warning; an error nobody expected stays an error.
func (s *Server) logJobRequestError(err error, msg string, args ...any) {
	if jobStreamErrorCode(err) == proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_UNSPECIFIED {
		s.logger.Error(msg, args...)
		return
	}
	s.logger.Warn(msg, args...)
}

// jobStreamError builds the answer to a job request the engine did not carry
// out, with the code of the error and a message the worker may show, never an
// internal detail. An error without a code carries the generic message.
func jobStreamError(code proto.JobStreamErrorCode, message string) *proto.ErrorResult {
	if code == proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_UNSPECIFIED {
		return &proto.ErrorResult{Message: &message}
	}
	return &proto.ErrorResult{Code: new(uint32(code)), Message: &message} // #nosec G115 -- the codes are the proto enum's small non-negative values
}

// completeJobError tells the worker by code why its completion was not
// recorded: a job which no longer waits (terminated or failed; a completed one
// is answered as completed), an unknown job, or a leader which could not be
// reached, in which case the completion may have been recorded and repeating
// it is safe.
func completeJobError(err error) *proto.ErrorResult {
	code := jobStreamErrorCode(err)
	message := "Failed to complete job"
	switch code {
	case proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_INVALID_REQUEST:
		message = "Invalid job completion request: " + refusalReason(err)
	case proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_JOB_NOT_FOUND:
		message = "Job not found"
	case proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_JOB_IN_TERMINAL_STATE:
		message = "The job no longer waits for a worker: it was terminated or failed"
	case proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_LEADER_UNAVAILABLE:
		message = "The leader of the job's partition is unavailable at the moment; the completion may have been recorded, and repeating it is safe"
	}
	return jobStreamError(code, message)
}

// failJobError tells the worker by code why its failure was not recorded: a
// request the engine refuses for what it asks, an unknown job, a job which no
// longer waits for this delivery, or a leader which could not be reached, in
// which case the failure may have been recorded. Repeating a failure which
// names its delivery token then changes nothing more; one without a token
// spends another attempt, or, with an error code, is refused as the job no
// longer waits once the first was recorded.
func failJobError(err error) *proto.ErrorResult {
	code := jobStreamErrorCode(err)
	message := "Failed to process job failure request"
	switch code {
	case proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_INVALID_REQUEST:
		message = "Invalid job failure request: " + refusalReason(err)
	case proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_JOB_NOT_FOUND:
		message = "Job not found"
	case proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_JOB_IN_TERMINAL_STATE:
		message = "The job no longer waits for this delivery: it was completed, terminated or already failed, or handed out again after it"
	case proto.JobStreamErrorCode_JOB_STREAM_ERROR_CODE_LEADER_UNAVAILABLE:
		message = "The leader of the job's partition is unavailable at the moment; the failure may have been recorded. Repeating it changes nothing more when it names its delivery token"
	}
	return jobStreamError(code, message)
}

// refusalReason is what the engine said about a request it refused, without
// the wrapping of the layers on the way: the engine's reason names the field
// and the value, which the worker may act on, and nothing internal.
func refusalReason(err error) string {
	var invalid *jobmanager.InvalidJobRequestError
	if errors.As(err, &invalid) {
		return invalid.Reason
	}
	return err.Error()
}

// sendJobStreamResponse answers a request of a job-stream client and reports
// whether the answer was sent; a failure is logged (see logSendError).
func (s *Server) sendJobStreamResponse(stream grpc.BidiStreamingServer[proto.JobStreamRequest, proto.JobStreamResponse], clientID jobmanager.ClientID, sendMu *sync.Mutex, resp *proto.JobStreamResponse) bool {
	err := sendJobStreamResponse(stream, sendMu, resp)
	if err == nil {
		return true
	}
	s.logSendError(err, "Failed to send a job stream response", "clientID", clientID)
	return false
}

// logSendError logs a failed send on a job stream: at debug level when the
// client went away or this server stops, as an error otherwise. A message over
// the send limit is an error on a stopping server too, as no shutdown causes
// it (see zenerr.IsSendOverLimit). gRPC answers a send to a client that
// cancelled its stream with Canceled, and one to a client whose connection
// closed, which is how a worker normally shuts down, with Unavailable. The
// stream context does not tell: gRPC aborts the stream, cancelling it, on every
// failed send, a message that does not encode or is too large included.
func (s *Server) logSendError(err error, msg string, args ...any) {
	args = append(args, "err", err)
	stopping := s.ctx != nil && s.ctx.Err() != nil
	if zenerr.IsSendToGonePeer(err) || (stopping && !zenerr.IsSendOverLimit(err)) {
		s.logger.Debug(msg, args...)
		return
	}
	s.logger.Error(msg, args...)
}

// sendJobStreamHeaders sends the headers of a job stream. Unlike Send,
// SendHeader does not convert the transport's errors: to a client that
// cancelled its stream and closed its connection, it fails with the raw
// "transport is closing", which is no status. In grpc-go v1.85.0 that is the
// only such error, so an error which is no status is taken as Unavailable.
func sendJobStreamHeaders(stream grpc.ServerStream) error {
	err := stream.SendHeader(metadata.MD{})
	if err == nil {
		return nil
	}
	if _, isStatus := status.FromError(err); isStatus {
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}

func unknownRequestError(req any) *proto.JobStreamResponse {
	return &proto.JobStreamResponse{
		Error: &proto.ErrorResult{
			Message: new(fmt.Sprintf("unexpected job stream request: %v (type %T)", req, req)),
		},
	}
}

func sendJobStreamResponse(stream grpc.BidiStreamingServer[proto.JobStreamRequest, proto.JobStreamResponse], sendMu *sync.Mutex, resp *proto.JobStreamResponse) error {
	sendMu.Lock()
	defer sendMu.Unlock()
	return stream.Send(resp)
}

func getClientID(ctx context.Context) jobmanager.ClientID {
	md, found := metadata.FromIncomingContext(ctx)
	clientID := jobmanager.ClientID("")
	if found {
		clientIDs := md.Get(jobmanager.MetadataClientID)
		if len(clientIDs) == 1 {
			clientID = jobmanager.ClientID(clientIDs[0])
		}
	}
	return clientID
}

func decodeVariables(raw []byte) (map[string]any, error) {
	vars := map[string]any{}
	if len(raw) == 0 {
		return vars, nil
	}
	if err := json.Unmarshal(raw, &vars); err != nil {
		return nil, err
	}
	if vars == nil {
		return map[string]any{}, nil
	}
	return vars, nil
}

func variableKeys(raw []byte) []string {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	token, err := decoder.Token()
	if err != nil || token != json.Delim('{') {
		return nil
	}

	keys := map[string]struct{}{}
	for decoder.More() {
		token, err = decoder.Token()
		if err != nil {
			break
		}
		key, ok := token.(string)
		if !ok {
			break
		}
		keys[key] = struct{}{}

		var value json.RawMessage
		if err = decoder.Decode(&value); err != nil {
			break
		}
	}

	result := make([]string, 0, len(keys))
	for key := range keys {
		result = append(result, key)
	}
	sort.Strings(result)
	return result
}
