package grpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/pbinitiative/zenbpm/internal/cluster/jobmanager"
	"github.com/pbinitiative/zenbpm/pkg/zenclient/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestJobStreamRemovesClientWhenReceiveLoopEnds(t *testing.T) {
	manager := &jobStreamTestManager{}
	stream := newJobStreamTestServer()
	server := &Server{ctx: t.Context(), jobManager: manager, logger: hclog.NewNullLogger()}

	require.NoError(t, server.JobStream(stream))

	assert.Equal(t, 1, manager.removeCalls)
}

func TestRecvClientRequestsSanitizesSubscriptionErrors(t *testing.T) {
	internalErr := errors.New("node-42 at 10.0.0.1 refused the stream")
	tests := []struct {
		name        string
		requestType proto.StreamSubscriptionRequest_Type
		configure   func(*jobStreamTestManager)
		expected    string
	}{
		{
			name:        "subscribe",
			requestType: proto.StreamSubscriptionRequest_TYPE_SUBSCRIBE,
			configure:   func(manager *jobStreamTestManager) { manager.subscribeErr = internalErr },
			expected:    "Failed to subscribe to job type job-a",
		},
		{
			name:        "unsubscribe",
			requestType: proto.StreamSubscriptionRequest_TYPE_UNSUBSCRIBE,
			configure:   func(manager *jobStreamTestManager) { manager.unsubscribeErr = internalErr },
			expected:    "Failed to unsubscribe from job type job-a",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			manager := &jobStreamTestManager{}
			tt.configure(manager)
			stream := newJobStreamTestServer(subscriptionRequest(tt.requestType))
			server := &Server{jobManager: manager, logger: hclog.NewNullLogger()}

			server.recvClientRequests(stream, "client-1", &sync.Mutex{}, nil)

			require.Len(t, stream.sent, 1)
			require.NotNil(t, stream.sent[0].Error)
			assert.Equal(t, tt.expected, stream.sent[0].Error.GetMessage())
			assert.NotContains(t, stream.sent[0].Error.GetMessage(), "node-42")
			assert.NotContains(t, stream.sent[0].Error.GetMessage(), "10.0.0.1")
		})
	}
}

func TestRecvClientRequestsSanitizesJobOperationErrors(t *testing.T) {
	internalErr := errors.New("node-42 at 10.0.0.1 refused the request")
	tests := []struct {
		name                 string
		request              *proto.JobStreamRequest
		configure            func(*jobStreamTestManager)
		expected             string
		expectedVariableKeys []string
		secretValue          string
	}{
		{
			name:                 "invalid complete variables",
			request:              completeRequest([]byte(`{"alpha":"complete-secret","broken":`)),
			expected:             "Invalid job variables",
			expectedVariableKeys: []string{"alpha", "broken"},
			secretValue:          "complete-secret",
		},
		{
			name:                 "completion failure",
			request:              completeRequest([]byte(`{"zeta":"completion-secret","alpha":1}`)),
			configure:            func(manager *jobStreamTestManager) { manager.completeErr = internalErr },
			expected:             "Failed to complete job",
			expectedVariableKeys: []string{"alpha", "zeta"},
			secretValue:          "completion-secret",
		},
		{
			name:                 "invalid failure variables",
			request:              failRequest([]byte(`{"failureKey":"failure-secret","broken":`)),
			expected:             "Invalid job variables",
			expectedVariableKeys: []string{"broken", "failureKey"},
			secretValue:          "failure-secret",
		},
		{
			name:                 "failure request failure",
			request:              failRequest([]byte(`{"failureKey":"request-secret"}`)),
			configure:            func(manager *jobStreamTestManager) { manager.failErr = internalErr },
			expected:             "Failed to process job failure request",
			expectedVariableKeys: []string{"failureKey"},
			secretValue:          "request-secret",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			manager := &jobStreamTestManager{}
			if tt.configure != nil {
				tt.configure(manager)
			}
			stream := newJobStreamTestServer(tt.request)
			var logOutput bytes.Buffer
			logger := hclog.New(&hclog.LoggerOptions{Output: &logOutput, JSONFormat: true})
			server := &Server{jobManager: manager, logger: logger}

			server.recvClientRequests(stream, "client-1", &sync.Mutex{}, nil)

			require.Len(t, stream.sent, 1)
			require.NotNil(t, stream.sent[0].Error)
			assert.Equal(t, tt.expected, stream.sent[0].Error.GetMessage())
			assert.NotContains(t, stream.sent[0].Error.GetMessage(), "node-42")
			assert.NotContains(t, stream.sent[0].Error.GetMessage(), "10.0.0.1")
			assert.NotContains(t, stream.sent[0].Error.GetMessage(), "invalid character")
			for _, key := range tt.expectedVariableKeys {
				assert.Contains(t, logOutput.String(), key)
			}
			assert.NotContains(t, logOutput.String(), tt.secretValue)
		})
	}
}

// TestRecvClientRequestsLogsAnExpectedRefusalAsAWarning shows a completion or
// failure the engine refuses with a code, such as one of a job a boundary
// timer terminated while its worker ran, is no error of the engine's: the log
// says so at warning level and keeps ERROR for what nobody expected.
func TestRecvClientRequestsLogsAnExpectedRefusalAsAWarning(t *testing.T) {
	terminated := fmt.Errorf("job 42: %w", jobmanager.ErrJobInTerminalState)
	tests := []struct {
		name      string
		request   *proto.JobStreamRequest
		configure func(*jobStreamTestManager)
		level     string
	}{
		{
			name:      "a completion of a terminated job",
			request:   completeRequest(nil),
			configure: func(manager *jobStreamTestManager) { manager.completeErr = terminated },
			level:     "warn",
		},
		{
			name:      "a failure of a terminated job",
			request:   failRequest(nil),
			configure: func(manager *jobStreamTestManager) { manager.failErr = terminated },
			level:     "warn",
		},
		{
			name:      "a completion nobody expected to fail",
			request:   completeRequest(nil),
			configure: func(manager *jobStreamTestManager) { manager.completeErr = errors.New("disk full") },
			level:     "error",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			manager := &jobStreamTestManager{}
			tt.configure(manager)
			stream := newJobStreamTestServer(tt.request)
			var logOutput bytes.Buffer
			logger := hclog.New(&hclog.LoggerOptions{Output: &logOutput, JSONFormat: true})
			server := &Server{jobManager: manager, logger: logger}

			server.recvClientRequests(stream, "client-1", &sync.Mutex{}, nil)

			var entry map[string]any
			require.NoError(t, json.Unmarshal(bytes.SplitN(logOutput.Bytes(), []byte("\n"), 2)[0], &entry), "log: %s", logOutput.String())
			assert.Equal(t, tt.level, entry["@level"])
		})
	}
}

// TestRecvClientRequestsLogsAnExpectedStreamEndBelowError shows a job stream
// ended by its client disconnecting or by the node shutting down is no error,
// whether the cancellation surfaces as a context error or as the gRPC Canceled
// status a cancelled stream reports, while a transport failure stays visible
// as an error.
func TestRecvClientRequestsLogsAnExpectedStreamEndBelowError(t *testing.T) {
	tests := []struct {
		name    string
		recvErr error
		level   string
	}{
		{name: "context cancellation", recvErr: context.Canceled, level: "debug"},
		{name: "gRPC Canceled status", recvErr: status.Error(codes.Canceled, "context canceled"), level: "debug"},
		{name: "gRPC Unavailable status", recvErr: status.Error(codes.Unavailable, "transport is closing"), level: "error"},
		{name: "unexpected error", recvErr: errors.New("broken pipe"), level: "error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream := newJobStreamTestServer()
			stream.recvErr = tt.recvErr
			var logOutput bytes.Buffer
			logger := hclog.New(&hclog.LoggerOptions{Output: &logOutput, JSONFormat: true, Level: hclog.Trace})
			server := &Server{jobManager: &jobStreamTestManager{}, logger: logger}

			server.recvClientRequests(stream, "client-1", &sync.Mutex{}, nil)

			lines := bytes.Split(bytes.TrimSpace(logOutput.Bytes()), []byte("\n"))
			require.Len(t, lines, 1, "log: %s", logOutput.String())
			var entry map[string]any
			require.NoError(t, json.Unmarshal(lines[0], &entry), "log: %s", logOutput.String())
			assert.Equal(t, tt.level, entry["@level"])
			assert.Equal(t, "client-1", entry["clientID"])
		})
	}
}

// TestSendClientJobsStopsAfterAFailedSend verifies that a job send failing
// because the client went away, having cancelled its stream or closed its
// connection, is no error while one failing on a live stream stays one, and
// that the stream, done once a send failed, takes no further jobs.
func TestSendClientJobsStopsAfterAFailedSend(t *testing.T) {
	tests := []struct {
		name    string
		sendErr error
		level   string
	}{
		{name: "gRPC Canceled status of a cancelled stream", sendErr: status.Error(codes.Canceled, "context canceled"), level: "debug"},
		{name: "gRPC Unavailable status of a closed connection", sendErr: status.Error(codes.Unavailable, "transport is closing"), level: "debug"},
		{name: "failure on a live stream", sendErr: status.Error(codes.Internal, "grpc: error while marshaling"), level: "error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream := newJobStreamTestServer()
			stream.sendErr = tt.sendErr
			var logOutput bytes.Buffer
			logger := hclog.New(&hclog.LoggerOptions{Output: &logOutput, JSONFormat: true, Level: hclog.Trace})
			server := &Server{ctx: t.Context(), logger: logger}
			clientCh := make(chan jobmanager.Job, 2)
			clientCh <- jobmanager.Job{Key: 7, Type: "job-a"}
			clientCh <- jobmanager.Job{Key: 8, Type: "job-a"}

			done := make(chan struct{})
			go func() {
				defer close(done)
				server.sendClientJobs(stream, "client-1", clientCh, make(chan struct{}), &sync.Mutex{})
			}()
			require.Eventually(t, func() bool {
				select {
				case <-done:
					return true
				default:
					return false
				}
			}, 5*time.Second, 5*time.Millisecond, "the send loop returns after the failed send")

			assert.Len(t, clientCh, 1, "the next job is left to the job manager")
			lines := bytes.Split(bytes.TrimSpace(logOutput.Bytes()), []byte("\n"))
			require.Len(t, lines, 1, "log: %s", logOutput.String())
			var entry map[string]any
			require.NoError(t, json.Unmarshal(lines[0], &entry), "log: %s", logOutput.String())
			assert.Equal(t, tt.level, entry["@level"])
			assert.NotContains(t, entry["@message"], "%w")
			assert.Equal(t, "client-1", entry["clientID"])
			assert.EqualValues(t, 7, entry["jobKey"])
		})
	}
}

// TestSendJobStreamResponseLogsAStreamEndedOnPurposeBelowError verifies that
// a response send failing because the client went away, having cancelled its
// stream or closed its connection, or because the server stops is no error,
// while one failing on a live stream is. A response over the send limit, which
// no shutdown causes, is an error on a server that stops too.
func TestSendJobStreamResponseLogsAStreamEndedOnPurposeBelowError(t *testing.T) {
	stopped, stop := context.WithCancel(t.Context())
	stop()
	tests := []struct {
		name      string
		serverCtx context.Context
		sendErr   error
		level     string
	}{
		{name: "client cancelled its stream", serverCtx: t.Context(), sendErr: status.Error(codes.Canceled, "context canceled"), level: "debug"},
		{name: "client closed its connection", serverCtx: t.Context(), sendErr: status.Error(codes.Unavailable, "transport is closing"), level: "debug"},
		{name: "server stops", serverCtx: stopped, sendErr: status.Error(codes.Internal, "grpc: error while marshaling"), level: "debug"},
		{name: "message over the send limit while the server stops", serverCtx: stopped, sendErr: status.Error(codes.ResourceExhausted, "trying to send message larger than max"), level: "error"},
		{name: "message that does not encode", serverCtx: t.Context(), sendErr: status.Error(codes.Internal, "grpc: error while marshaling"), level: "error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream := newJobStreamTestServer()
			stream.sendErr = tt.sendErr
			var logOutput bytes.Buffer
			logger := hclog.New(&hclog.LoggerOptions{Output: &logOutput, JSONFormat: true, Level: hclog.Trace})
			server := &Server{ctx: tt.serverCtx, logger: logger}

			assert.False(t, server.sendJobStreamResponse(stream, "client-1", &sync.Mutex{}, nil, &proto.JobStreamResponse{}))

			var entry map[string]any
			require.NoError(t, json.Unmarshal(bytes.TrimSpace(logOutput.Bytes()), &entry), "log: %s", logOutput.String())
			assert.Equal(t, tt.level, entry["@level"])
			assert.Equal(t, "client-1", entry["clientID"])
		})
	}
}

// TestSendJobStreamResponseLogsALateAnswerBelowError verifies that an answer
// failing once the handler of its stream returned is no error, whatever code
// it fails with, while the same failure on a running stream is one. Its
// Internal case is that of an answer which does not encode: the headers go
// first, so the Internal of a first send racing the status gRPC writes for a
// returned handler no longer occurs. An answer over the send limit, which
// gRPC refuses before it touches the stream, stays an error either way.
func TestSendJobStreamResponseLogsALateAnswerBelowError(t *testing.T) {
	running := make(chan struct{})
	returned := make(chan struct{})
	close(returned)
	const sent, late = "Failed to send a job stream response", "Failed to send a job stream response after the stream ended"
	internal := status.Error(codes.Internal, "grpc: error while marshaling: proto: cannot encode")
	overLimit := status.Error(codes.ResourceExhausted, "trying to send message larger than max")
	tests := []struct {
		name        string
		handlerDone chan struct{}
		sendErr     error
		level       string
		message     string
	}{
		{name: "an Internal failure after the handler returned", handlerDone: returned, sendErr: internal, level: "debug", message: late},
		{name: "the same failure on a running stream", handlerDone: running, sendErr: internal, level: "error", message: sent},
		{name: "answer to a closed connection after the handler returned", handlerDone: returned, sendErr: status.Error(codes.Unavailable, "transport is closing"), level: "debug", message: late},
		{name: "answer over the send limit after the handler returned", handlerDone: returned, sendErr: overLimit, level: "error", message: sent},
		{name: "answer over the send limit on a running stream", handlerDone: running, sendErr: overLimit, level: "error", message: sent},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stream := newJobStreamTestServer()
			stream.sendErr = tt.sendErr
			var logOutput bytes.Buffer
			logger := hclog.New(&hclog.LoggerOptions{Output: &logOutput, JSONFormat: true, Level: hclog.Trace})
			server := &Server{ctx: t.Context(), logger: logger}

			assert.False(t, server.sendJobStreamResponse(stream, "client-1", &sync.Mutex{}, tt.handlerDone, &proto.JobStreamResponse{}))

			var entry map[string]any
			require.NoError(t, json.Unmarshal(bytes.TrimSpace(logOutput.Bytes()), &entry), "log: %s", logOutput.String())
			assert.Equal(t, tt.level, entry["@level"])
			assert.Equal(t, tt.message, entry["@message"])
			assert.Equal(t, "client-1", entry["clientID"])
		})
	}
}

func TestRecvClientRequestsStopsAfterSubscriptionErrorSendFailure(t *testing.T) {
	manager := &jobStreamTestManager{subscribeErr: errors.New("subscription failed")}
	stream := newJobStreamTestServer(
		subscriptionRequest(proto.StreamSubscriptionRequest_TYPE_SUBSCRIBE),
		subscriptionRequest(proto.StreamSubscriptionRequest_TYPE_SUBSCRIBE),
	)
	stream.sendErr = errors.New("stream closed")
	server := &Server{jobManager: manager, logger: hclog.NewNullLogger()}

	server.recvClientRequests(stream, "client-1", &sync.Mutex{}, nil)

	assert.Equal(t, 1, stream.recvCalls, "the receive loop must stop after the stream rejects a response")
	assert.Equal(t, 1, manager.subscribeCalls)
}

func TestDecodeVariables(t *testing.T) {
	t.Run("nil payload returns empty map", func(t *testing.T) {
		vars, err := decodeVariables(nil)
		require.NoError(t, err)
		assert.Empty(t, vars)
	})

	t.Run("empty payload returns empty map", func(t *testing.T) {
		vars, err := decodeVariables([]byte{})
		require.NoError(t, err)
		assert.Empty(t, vars)
	})

	t.Run("null payload returns empty map", func(t *testing.T) {
		vars, err := decodeVariables([]byte("null"))
		require.NoError(t, err)
		assert.Empty(t, vars)
	})

	t.Run("object payload returns map", func(t *testing.T) {
		vars, err := decodeVariables([]byte(`{"testVar":123}`))
		require.NoError(t, err)
		assert.Equal(t, map[string]any{"testVar": float64(123)}, vars)
	})

	t.Run("invalid payload returns error", func(t *testing.T) {
		vars, err := decodeVariables([]byte("{"))
		require.Error(t, err)
		assert.Nil(t, vars)
	})
}

func TestUnknownRequestError(t *testing.T) {
	t.Run("unknown subscription type returns error response, no panic", func(t *testing.T) {
		req := &proto.JobStreamRequest{
			Request: &proto.JobStreamRequest_Subscription{
				Subscription: &proto.StreamSubscriptionRequest{
					Type: new(proto.StreamSubscriptionRequest_Type(9999)),
				},
			},
		}
		var resp *proto.JobStreamResponse
		require.NotPanics(t, func() {
			resp = unknownRequestError(req.Request)
		})
		require.NotNil(t, resp)
		require.NotNil(t, resp.Error)
		require.NotNil(t, resp.Error.Message)
		assert.Contains(t, *resp.Error.Message, "unexpected")
	})

	t.Run("unknown top-level request type returns error response, no panic", func(t *testing.T) {
		var resp *proto.JobStreamResponse
		require.NotPanics(t, func() {
			resp = unknownRequestError(nil)
		})
		require.NotNil(t, resp)
		require.NotNil(t, resp.Error)
		require.NotNil(t, resp.Error.Message)
		assert.Contains(t, *resp.Error.Message, "unexpected")
	})
}

type jobStreamTestManager struct {
	subscribeErr       error
	unsubscribeErr     error
	completeErr        error
	failErr            error
	extendErr          error
	extendLockUntil    time.Time
	subscribeCalls     int
	unsubscribeCalls   int
	removeCalls        int
	subscribedSettings []jobmanager.SubscriptionSettings
	extendedKeys       []int64
	extendedDurations  []time.Duration
	extendedDeliveries []*int64
	failedRetries      []*int32
	failedBackoffs     []*time.Duration
	failedDeliveries   []*int64
}

func (*jobStreamTestManager) AddClient(context.Context, jobmanager.ClientID, chan jobmanager.Job) error {
	return nil
}

func (m *jobStreamTestManager) RemoveClient(context.Context, jobmanager.ClientID) {
	m.removeCalls++
}

func (m *jobStreamTestManager) AddClientJobSub(_ context.Context, _ jobmanager.ClientID, _ jobmanager.JobType, settings jobmanager.SubscriptionSettings) error {
	m.subscribeCalls++
	m.subscribedSettings = append(m.subscribedSettings, settings)
	return m.subscribeErr
}

func (m *jobStreamTestManager) ExtendJobLockReq(_ context.Context, _ jobmanager.ClientID, key int64, duration time.Duration, deliveryToken *int64) (time.Time, error) {
	m.extendedKeys = append(m.extendedKeys, key)
	m.extendedDeliveries = append(m.extendedDeliveries, deliveryToken)
	m.extendedDurations = append(m.extendedDurations, duration)
	return m.extendLockUntil, m.extendErr
}

func (m *jobStreamTestManager) RemoveClientJobSub(context.Context, jobmanager.ClientID, jobmanager.JobType) error {
	m.unsubscribeCalls++
	return m.unsubscribeErr
}

func (m *jobStreamTestManager) CompleteJobReq(context.Context, jobmanager.ClientID, int64, map[string]any) error {
	return m.completeErr
}

func (m *jobStreamTestManager) FailJobReq(_ context.Context, _ jobmanager.ClientID, _ int64, _ string, _ *string, _ map[string]any, retries *int32, retryBackoff *time.Duration, deliveryToken *int64) error {
	m.failedRetries = append(m.failedRetries, retries)
	m.failedBackoffs = append(m.failedBackoffs, retryBackoff)
	m.failedDeliveries = append(m.failedDeliveries, deliveryToken)
	return m.failErr
}

type jobStreamTestServer struct {
	ctx       context.Context
	requests  []*proto.JobStreamRequest
	recvCalls int
	sent      []*proto.JobStreamResponse
	sendErr   error
	// recvErr ends the stream once the requests are consumed (io.EOF if nil)
	recvErr error
}

func newJobStreamTestServer(requests ...*proto.JobStreamRequest) *jobStreamTestServer {
	return &jobStreamTestServer{ctx: context.Background(), requests: requests}
}

func (s *jobStreamTestServer) Recv() (*proto.JobStreamRequest, error) {
	if s.recvCalls >= len(s.requests) {
		if s.recvErr != nil {
			return nil, s.recvErr
		}
		return nil, io.EOF
	}
	req := s.requests[s.recvCalls]
	s.recvCalls++
	return req, nil
}

func (s *jobStreamTestServer) Send(response *proto.JobStreamResponse) error {
	if s.sendErr != nil {
		return s.sendErr
	}
	s.sent = append(s.sent, response)
	return nil
}

func (*jobStreamTestServer) SetHeader(metadata.MD) error  { return nil }
func (*jobStreamTestServer) SendHeader(metadata.MD) error { return nil }
func (*jobStreamTestServer) SetTrailer(metadata.MD)       {}
func (s *jobStreamTestServer) Context() context.Context   { return s.ctx }
func (*jobStreamTestServer) SendMsg(any) error            { return nil }
func (*jobStreamTestServer) RecvMsg(any) error            { return nil }

func subscriptionRequest(requestType proto.StreamSubscriptionRequest_Type) *proto.JobStreamRequest {
	return &proto.JobStreamRequest{
		Request: &proto.JobStreamRequest_Subscription{
			Subscription: &proto.StreamSubscriptionRequest{
				Type:    requestType.Enum(),
				JobType: new("job-a"),
			},
		},
	}
}

func completeRequest(variables []byte) *proto.JobStreamRequest {
	key := int64(42)
	return &proto.JobStreamRequest{
		Request: &proto.JobStreamRequest_Complete{
			Complete: &proto.JobCompleteRequest{
				Key:       &key,
				Variables: variables,
			},
		},
	}
}

func failRequest(variables []byte) *proto.JobStreamRequest {
	key := int64(42)
	return &proto.JobStreamRequest{
		Request: &proto.JobStreamRequest_Fail{
			Fail: &proto.JobFailRequest{
				Key:       &key,
				Variables: variables,
			},
		},
	}
}
