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
	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer(grpc.MaxSendMsgSize(256))
	proto.RegisterZenBpmServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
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
			listener := bufconn.Listen(1 << 20)
			grpcServer := grpc.NewServer()
			proto.RegisterZenBpmServer(grpcServer, server)
			go func() { _ = grpcServer.Serve(listener) }()
			t.Cleanup(grpcServer.Stop)

			conn, err := grpc.NewClient("passthrough:///bufnet",
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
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
// which it does not wait for. The answer the loop sends afterwards goes to a
// stream gRPC has ended. gRPC fails it with Canceled or Unavailable, as the
// handler sent the headers first; the test fails it with Internal, the code
// such an answer had as the first send of its stream, which only the mark
// keeps below error.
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
	stream.sendErr = status.Error(codes.Internal, "transport: SendHeader called multiple times")

	require.NoError(t, server.JobStream(stream))
	close(stream.release)

	require.Eventually(t, func() bool {
		return logs.entryOf(lateSendFailureMessage) != nil
	}, 5*time.Second, 5*time.Millisecond, "log: %s", logs)
	assert.Equal(t, "debug", logs.levelOf(lateSendFailureMessage), "log: %s", logs)
	assert.NotContains(t, logs.String(), `"@level":"error"`, "a client leaving logs no error")
}

// TestJobStreamSendsTheHeadersFirst verifies that a job stream sends its
// headers before it receives a request or sends anything else. A send that is
// the first of its stream writes the headers, and on a client which left
// meanwhile it can race the status gRPC writes for the stream, and fail with
// Internal.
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
	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	proto.RegisterZenBpmServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stream, err := proto.NewZenBpmClient(conn).JobStream(ctx)
	require.NoError(t, err)

	// Header blocks until the headers arrive or the stream ends
	headerErr := make(chan error, 1)
	go func() {
		_, err := stream.Header()
		headerErr <- err
	}()
	select {
	case err := <-headerErr:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the headers did not arrive on an idle job stream")
	}
}

// TestJobStreamEndsWhenItsHeadersCannotBeSent verifies that a job stream whose
// headers fail to send ends before it adds the client. A failure that means
// the client has left logs no error; gRPC returns the transport's own error,
// which is no status, for a stream the client cancelled and whose connection
// then closed. A failure of this server's own, such as headers over the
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
			manager := &capturingJobStreamTestManager{added: make(chan chan jobmanager.Job, 1)}
			server := &Server{
				ctx:        t.Context(),
				jobManager: manager,
				logger:     hclog.New(&hclog.LoggerOptions{Output: logs, JSONFormat: true, Level: hclog.Trace}),
			}
			stream := &callOrderTestStream{jobStreamTestServer: newJobStreamTestServer(extendLockRequest(1, time.Minute))}
			stream.headerErr = tt.headerErr

			require.NoError(t, server.JobStream(stream))

			assert.Equal(t, []string{"SendHeader"}, stream.callOrder(), "nothing is received or sent after the headers failed")
			assert.Empty(t, manager.added, "the client was not added")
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
// a real gRPC server whose client leaves before the handler sends the
// headers: an interceptor holds the handler until then. However the client
// leaves, the failure is no error. A client that cancels its stream and then
// closes its connection, as a worker that stops, makes gRPC return the
// transport's own error, which is no status.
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
			manager := &capturingJobStreamTestManager{added: make(chan chan jobmanager.Job, 1)}
			server := &Server{
				ctx:        t.Context(),
				jobManager: manager,
				logger:     hclog.New(&hclog.LoggerOptions{Output: logs, JSONFormat: true, Level: hclog.Trace}),
			}
			connEnd := &connEndTestHandler{ended: make(chan struct{})}
			streamStarted, streamEnded := make(chan struct{}), make(chan struct{})
			listener := bufconn.Listen(1 << 20)
			grpcServer := grpc.NewServer(grpc.StatsHandler(connEnd), grpc.StreamInterceptor(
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
			proto.RegisterZenBpmServer(grpcServer, server)
			go func() { _ = grpcServer.Serve(listener) }()
			t.Cleanup(grpcServer.Stop)

			conn, err := grpc.NewClient("passthrough:///bufnet",
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }),
				grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			_, err = proto.NewZenBpmClient(conn).JobStream(ctx)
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
			assert.Empty(t, manager.added, "the client was not added")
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
// client to the test.
type capturingJobStreamTestManager struct {
	jobStreamTestManager
	added chan chan jobmanager.Job
}

func (m *capturingJobStreamTestManager) AddClient(_ context.Context, _ jobmanager.ClientID, ch chan jobmanager.Job) error {
	m.added <- ch
	return nil
}

func (m *capturingJobStreamTestManager) RemoveClient(context.Context, jobmanager.ClientID) {}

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
