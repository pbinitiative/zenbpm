package grpc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/pbinitiative/zenbpm/internal/cluster/jobmanager"
	"github.com/pbinitiative/zenbpm/pkg/zenclient/proto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// TestJobStreamLogsALocalSendFailureAsAnError runs a job stream over a real
// gRPC server. A job too large for the server's send limit fails to send, and
// gRPC aborts the stream on it, cancelling the stream context before Send
// returns. The failure is the server's own, not a client going away, and the
// log has to say so.
func TestJobStreamLogsALocalSendFailureAsAnError(t *testing.T) {
	logs := &sendErrorTestLog{}
	manager := &capturingJobStreamTestManager{added: make(chan chan jobmanager.Job, 1)}
	server := &Server{
		ctx:        t.Context(),
		jobManager: manager,
		logger:     hclog.New(&hclog.LoggerOptions{Output: logs, JSONFormat: true, Level: hclog.Trace}),
	}
	conn := startJobStreamTestServer(t, server, grpc.MaxSendMsgSize(256))
	stream, err := proto.NewZenBpmClient(conn).JobStream(t.Context())
	require.NoError(t, err)

	var clientCh chan jobmanager.Job
	select {
	case clientCh = <-manager.added:
	case <-time.After(5 * time.Second):
		t.Fatal("the job stream did not register its client")
	}
	clientCh <- jobmanager.Job{Key: 7, Type: "job-a", InputVariables: []byte(`{"payload":"` + strings.Repeat("x", 1024) + `"}`)}

	_, err = stream.Recv()
	assert.Equal(t, codes.ResourceExhausted, status.Code(err), "the client sees why the stream ended")
	require.Eventually(t, func() bool {
		return logs.levelOf("Failed to send a job to the job stream") != ""
	}, 5*time.Second, 5*time.Millisecond, "log: %s", logs)
	assert.Equal(t, "error", logs.levelOf("Failed to send a job to the job stream"), "log: %s", logs)
}

// The two messages of an answer that could not be sent: one for a stream whose
// handler still runs, one for a stream whose handler returned.
const (
	sendFailureMessage     = "Failed to send a job stream response"
	lateSendFailureMessage = "Failed to send a job stream response after the stream ended"
)

// TestJobStreamLogsASendToAClientThatClosedItsConnectionBelowError runs a job
// stream over a real gRPC server whose client closes its channel, which is how
// a worker normally shuts down, while the answer to its request is on the way.
// The departure is no error: the send fails with Unavailable, not with the
// Canceled of a cancelled stream. That holds for the first answer of a stream
// too, as the handler sent the headers before it; were the answer the first
// send of the stream, it could race the status gRPC writes, and fail with
// Internal.
func TestJobStreamLogsASendToAClientThatClosedItsConnectionBelowError(t *testing.T) {
	tests := []struct {
		name string
		// answeredBefore has the stream carry an answer before the client
		// leaves, as that of a worker at work
		answeredBefore bool
	}{
		{name: "a stream that has carried an answer", answeredBefore: true},
		{name: "the first answer of a stream"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &sendErrorTestLog{}
			manager := &blockingExtendTestManager{extending: make(chan struct{})}
			server := &Server{
				ctx:        t.Context(),
				jobManager: manager,
				logger:     hclog.New(&hclog.LoggerOptions{Output: logs, JSONFormat: true, Level: hclog.Trace}),
			}
			conn := startJobStreamTestServer(t, server)
			stream, err := proto.NewZenBpmClient(conn).JobStream(metadata.AppendToOutgoingContext(t.Context(), jobmanager.MetadataClientID, "client-1"))
			require.NoError(t, err)
			if tt.answeredBefore {
				require.NoError(t, stream.Send(extendLockRequest(1, 0)))
				_, err = stream.Recv()
				require.NoError(t, err)
			}
			require.NoError(t, stream.Send(extendLockRequest(blockedExtensionKey, 0)))
			select {
			case <-manager.extending:
			case <-time.After(5 * time.Second):
				t.Fatal("the lock extension did not reach the job manager")
			}

			// the extension returns once the stream ended, so its answer is
			// sent to a client that has left
			require.NoError(t, conn.Close())

			// the handler may or may not have returned when the answer fails
			sendFailure := func() map[string]any {
				if entry := logs.entryOf(sendFailureMessage); entry != nil {
					return entry
				}
				return logs.entryOf(lateSendFailureMessage)
			}
			require.Eventually(t, func() bool { return sendFailure() != nil }, 5*time.Second, 5*time.Millisecond, "log: %s", logs)
			entry := sendFailure()
			assert.Contains(t, entry["err"], "code = Unavailable", "the send failed on the closed connection; log: %s", logs)
			assert.Equal(t, "debug", entry["@level"], "log: %s", logs)
			assert.Equal(t, "client-1", entry["clientID"])
			assert.NotContains(t, logs.String(), `"@level":"error"`, "a client leaving logs no error")
		})
	}
}

// TestJobStreamLogsAnAnswerSentAfterTheHandlerReturnedBelowError verifies
// that the handler of a job stream marks its return for the receive loop,
// which it does not wait for: an answer the loop sends afterwards, to a
// stream gRPC has ended, is logged below error whatever it fails with.
func TestJobStreamLogsAnAnswerSentAfterTheHandlerReturnedBelowError(t *testing.T) {
	logs := &sendErrorTestLog{}
	server := &Server{
		ctx:        t.Context(),
		jobManager: &jobStreamTestManager{},
		logger:     hclog.New(&hclog.LoggerOptions{Output: logs, JSONFormat: true, Level: hclog.Trace}),
	}
	// the client has left: the stream is cancelled, and its request is
	// received only once the handler returned
	left, leave := context.WithCancel(t.Context())
	leave()
	stream := &heldRecvTestStream{jobStreamTestServer: newJobStreamTestServer(extendLockRequest(7, 0)), release: make(chan struct{})}
	stream.ctx = left
	stream.sendErr = status.Error(codes.Internal, "grpc: error while marshaling: proto: cannot encode")

	require.NoError(t, server.JobStream(stream))
	close(stream.release)

	require.Eventually(t, func() bool {
		return logs.entryOf(lateSendFailureMessage) != nil
	}, 5*time.Second, 5*time.Millisecond, "log: %s", logs)
	assert.Equal(t, "debug", logs.levelOf(lateSendFailureMessage), "log: %s", logs)
	assert.NotContains(t, logs.String(), `"@level":"error"`, "a client leaving logs no error")
}

// TestJobStreamSendsTheHeadersFirst verifies that a job stream sends its
// headers before it receives a request or sends anything else.
func TestJobStreamSendsTheHeadersFirst(t *testing.T) {
	stream := &callOrderTestStream{jobStreamTestServer: newJobStreamTestServer(extendLockRequest(1, time.Minute))}
	server := &Server{ctx: t.Context(), jobManager: &jobStreamTestManager{}, logger: hclog.NewNullLogger()}

	require.NoError(t, server.JobStream(stream))

	assert.Equal(t, []string{"SendHeader", "Recv", "Send", "Recv"}, stream.callOrder())
	require.Len(t, stream.sent, 1, "the lock extension was answered")
}

// TestJobStreamSendsItsHeadersWhenItOpens runs a job stream over a real gRPC
// server: its client gets the headers before anything else is sent on it.
func TestJobStreamSendsItsHeadersWhenItOpens(t *testing.T) {
	server := &Server{ctx: t.Context(), jobManager: &jobStreamTestManager{}, logger: hclog.NewNullLogger()}
	conn := startJobStreamTestServer(t, server)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := proto.NewZenBpmClient(conn).JobStream(ctx)
	require.NoError(t, err)

	// Header blocks until the headers arrive or the stream ends, and returns
	// no metadata and no error when the stream ends without headers
	header, err := stream.Header()
	require.NoError(t, err)
	assert.NotNil(t, header, "the headers arrived on an idle job stream")
}

// TestJobStreamRefusesARegistrationWithoutHeaders runs a job stream over a
// real gRPC server whose client retries a stream that fails with Unknown.
// A refused registration is answered without headers, so the client can still
// retry it: once the client has the headers, gRPC no longer retries.
func TestJobStreamRefusesARegistrationWithoutHeaders(t *testing.T) {
	manager := &refusingJobStreamTestManager{refusals: 2}
	server := &Server{ctx: t.Context(), jobManager: manager, logger: hclog.NewNullLogger()}
	conn := dialJobStreamTestServer(t, serveJobStreamTestServer(t, server), grpc.WithDefaultServiceConfig(`{"methodConfig": [{
		"name": [{"service": "grpc.ZenBpm"}],
		"retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.01s", "maxBackoff": "0.01s", "backoffMultiplier": 1, "retryableStatusCodes": ["UNKNOWN"]}
	}]}`))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	stream, err := proto.NewZenBpmClient(conn).JobStream(ctx)
	require.NoError(t, err)

	header, err := stream.Header()
	require.NoError(t, err)
	assert.NotNil(t, header, "the third registration succeeded")
	assert.Equal(t, int32(3), manager.adds.Load(), "the client retried both refused registrations")
}

// TestJobStreamEndsWhenItsHeadersCannotBeSent verifies that a job stream whose
// headers fail to send removes its client and ends, without receiving or
// sending anything. A client that left, also as an error which is no status,
// logs no error; a failure of this server's own, such as headers over the
// client's limit, is an error.
func TestJobStreamEndsWhenItsHeadersCannotBeSent(t *testing.T) {
	tests := []struct {
		name      string
		headerErr error
		level     string
		err       string
	}{
		{name: "a closed connection", headerErr: status.Error(codes.Unavailable, "transport is closing"), level: "debug", err: "code = Unavailable"},
		{name: "a cancelled stream", headerErr: status.Error(codes.Canceled, "context canceled"), level: "debug", err: "code = Canceled"},
		{name: "an error which is no status", headerErr: errors.New("transport is closing"), level: "debug", err: "code = Unavailable"},
		{name: "headers over the client's limit", headerErr: status.Error(codes.Internal, "transport: trying to send header list size larger than the limit set by peer"), level: "error", err: "code = Internal"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &sendErrorTestLog{}
			manager := &jobStreamTestManager{}
			server := &Server{
				ctx:        t.Context(),
				jobManager: manager,
				logger:     hclog.New(&hclog.LoggerOptions{Output: logs, JSONFormat: true, Level: hclog.Trace}),
			}
			stream := &callOrderTestStream{jobStreamTestServer: newJobStreamTestServer(extendLockRequest(1, time.Minute))}
			stream.headerErr = tt.headerErr

			require.NoError(t, server.JobStream(stream))

			assert.Equal(t, []string{"SendHeader"}, stream.callOrder(), "nothing is received or sent after the headers failed")
			assert.Equal(t, 1, manager.removeCalls, "the client was removed")
			entry := logs.entryOf(headerFailureMessage)
			require.NotNil(t, entry, "log: %s", logs)
			assert.Equal(t, tt.level, entry["@level"], "log: %s", logs)
			assert.Contains(t, entry["err"], tt.err, "log: %s", logs)
		})
	}
}

// headerFailureMessage is the message of headers that could not be sent.
const headerFailureMessage = "Failed to send the job stream headers"

// TestJobStreamLogsHeadersToAClientThatLeftBelowError runs a job stream over
// a real gRPC server whose client leaves before the handler sends the headers;
// an interceptor holds the handler until then. However the client leaves, the
// failure is no error, also when gRPC fails it with an error which is no
// status, as for a client that cancels its stream and closes its connection.
func TestJobStreamLogsHeadersToAClientThatLeftBelowError(t *testing.T) {
	tests := []struct {
		name string
		// cancel cancels the stream, close closes the connection, in this order
		cancel, close bool
		err           string
	}{
		{name: "a cancelled stream", cancel: true, err: "code = Canceled"},
		{name: "a closed connection", close: true, err: "code = Unavailable"},
		{name: "a cancelled stream whose connection closed", cancel: true, close: true, err: "code = Unavailable"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &sendErrorTestLog{}
			manager := &capturingJobStreamTestManager{added: make(chan chan jobmanager.Job, 1), removed: make(chan struct{})}
			server := &Server{
				ctx:        t.Context(),
				jobManager: manager,
				logger:     hclog.New(&hclog.LoggerOptions{Output: logs, JSONFormat: true, Level: hclog.Trace}),
			}
			connEnd := &connEndTestHandler{ended: make(chan struct{})}
			streamStarted, streamEnded := make(chan struct{}), make(chan struct{})
			conn := startJobStreamTestServer(t, server, grpc.StatsHandler(connEnd), grpc.StreamInterceptor(
				func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
					close(streamStarted)
					<-ss.Context().Done()
					close(streamEnded)
					if tt.close {
						// the server transport has closed once it ends the connection
						<-connEnd.ended
					}
					return handler(srv, ss)
				}))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			_, err := proto.NewZenBpmClient(conn).JobStream(ctx)
			require.NoError(t, err)
			// the client may open the stream before the server has it
			select {
			case <-streamStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("the stream did not reach the server")
			}

			if tt.cancel {
				cancel()
				// the server has ended the stream before the connection closes
				select {
				case <-streamEnded:
				case <-time.After(5 * time.Second):
					t.Fatal("the server did not end the cancelled stream")
				}
			}
			if tt.close {
				require.NoError(t, conn.Close())
			}

			require.Eventually(t, func() bool { return logs.entryOf(headerFailureMessage) != nil }, 5*time.Second, 5*time.Millisecond, "log: %s", logs)
			entry := logs.entryOf(headerFailureMessage)
			assert.Equal(t, "debug", entry["@level"], "log: %s", logs)
			assert.Contains(t, entry["err"], tt.err, "log: %s", logs)
			select {
			case <-manager.removed:
			case <-time.After(5 * time.Second):
				t.Fatal("the client was not removed")
			}
			assert.NotContains(t, logs.String(), `"@level":"error"`, "a client leaving logs no error")
		})
	}
}

// connEndTestHandler is a gRPC stats handler which closes ended once a
// connection of the server ended.
type connEndTestHandler struct {
	ended chan struct{}
	once  sync.Once
}

func (h *connEndTestHandler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (h *connEndTestHandler) HandleRPC(context.Context, stats.RPCStats) {}

func (h *connEndTestHandler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (h *connEndTestHandler) HandleConn(_ context.Context, s stats.ConnStats) {
	if _, ok := s.(*stats.ConnEnd); ok {
		h.once.Do(func() { close(h.ended) })
	}
}

// callOrderTestStream is a job stream which records the order of its calls
// to SendHeader, Recv and Send. Its headers fail to send with headerErr.
//
// SendHeader is recorded once it returns, a moment after it was called, so
// that a receive or a send which runs concurrently with it is recorded first.
type callOrderTestStream struct {
	*jobStreamTestServer
	headerErr error
	mu        sync.Mutex
	calls     []string
}

func (s *callOrderTestStream) record(call string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, call)
}

func (s *callOrderTestStream) callOrder() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.calls)
}

func (s *callOrderTestStream) SendHeader(metadata.MD) error {
	time.Sleep(10 * time.Millisecond)
	s.record("SendHeader")
	return s.headerErr
}

func (s *callOrderTestStream) Recv() (*proto.JobStreamRequest, error) {
	s.record("Recv")
	return s.jobStreamTestServer.Recv()
}

func (s *callOrderTestStream) Send(response *proto.JobStreamResponse) error {
	s.record("Send")
	return s.jobStreamTestServer.Send(response)
}

// heldRecvTestStream is a job stream whose requests are received only once
// release is closed.
type heldRecvTestStream struct {
	*jobStreamTestServer
	release chan struct{}
}

func (s *heldRecvTestStream) Recv() (*proto.JobStreamRequest, error) {
	<-s.release
	return s.jobStreamTestServer.Recv()
}

// blockedExtensionKey is the job whose lock extension
// blockingExtendTestManager holds.
const blockedExtensionKey = 7

// blockingExtendTestManager holds the lock extension of blockedExtensionKey
// until the stream it came on has ended, so that its answer is sent to a
// client that has left. Any other extension is answered at once.
type blockingExtendTestManager struct {
	jobStreamTestManager
	extending chan struct{}
}

func (m *blockingExtendTestManager) ExtendJobLockReq(ctx context.Context, _ jobmanager.ClientID, key int64, _ time.Duration, _ *int64) (time.Time, error) {
	if key != blockedExtensionKey {
		return time.Now().Add(time.Minute), nil
	}
	close(m.extending)
	<-ctx.Done()
	return time.Now().Add(time.Minute), nil
}

// capturingJobStreamTestManager hands the client channel of every added
// client to the test, and closes removed, if set, once the client is removed.
type capturingJobStreamTestManager struct {
	jobStreamTestManager
	added   chan chan jobmanager.Job
	removed chan struct{}
}

func (m *capturingJobStreamTestManager) AddClient(_ context.Context, _ jobmanager.ClientID, ch chan jobmanager.Job) error {
	m.added <- ch
	return nil
}

func (m *capturingJobStreamTestManager) RemoveClient(context.Context, jobmanager.ClientID) {
	if m.removed != nil {
		close(m.removed)
	}
}

// refusingJobStreamTestManager refuses the first refusals registrations, as
// of a client ID already in use, and counts every registration.
type refusingJobStreamTestManager struct {
	jobStreamTestManager
	refusals int32
	adds     atomic.Int32
}

func (m *refusingJobStreamTestManager) AddClient(context.Context, jobmanager.ClientID, chan jobmanager.Job) error {
	if m.adds.Add(1) <= m.refusals {
		return errors.New("client with this id is already subscribed")
	}
	return nil
}

func (m *refusingJobStreamTestManager) RemoveClient(context.Context, jobmanager.ClientID) {}

// startJobStreamTestServer serves server over an in-memory connection, with
// the options, and returns a client connection to it.
func startJobStreamTestServer(t *testing.T, server *Server, opts ...grpc.ServerOption) *grpc.ClientConn {
	t.Helper()
	return dialJobStreamTestServer(t, serveJobStreamTestServer(t, server, opts...))
}

// serveJobStreamTestServer serves server over an in-memory connection, with
// the options, until the test ends.
func serveJobStreamTestServer(t *testing.T, server *Server, opts ...grpc.ServerOption) *bufconn.Listener {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer(opts...)
	proto.RegisterZenBpmServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	return listener
}

// dialJobStreamTestServer returns a client connection, with the options, to
// the server serving on listener, closed when the test ends.
func dialJobStreamTestServer(t *testing.T, listener *bufconn.Listener, opts ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	opts = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
	}, opts...)
	conn, err := grpc.NewClient("passthrough:///bufnet", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// sendErrorTestLog collects the JSON log of a server whose handler goroutines
// write concurrently with the test.
type sendErrorTestLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *sendErrorTestLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *sendErrorTestLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// levelOf returns the level of the first entry with the message, or "".
func (l *sendErrorTestLog) levelOf(message string) string {
	level, _ := l.entryOf(message)["@level"].(string)
	return level
}

// entryOf returns the first entry with the message, or nil.
func (l *sendErrorTestLog) entryOf(message string) map[string]any {
	l.mu.Lock()
	data := bytes.Clone(l.buf.Bytes())
	l.mu.Unlock()
	for line := range bytes.Lines(data) {
		var entry map[string]any
		if json.Unmarshal(line, &entry) == nil && entry["@message"] == message {
			return entry
		}
	}
	return nil
}
