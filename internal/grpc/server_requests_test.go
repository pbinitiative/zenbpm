package grpc

import (
	"context"
	"runtime"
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
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// droppedRequestMessage is the message of a request the handler of its stream
// no longer took.
const droppedRequestMessage = "Dropped a job stream request received as the stream ends"

// TestJobStreamFinishesTheRequestInProgressBeforeItRemovesTheClient verifies
// that the handler of a job stream which ends, as the client left or this
// server stops, waits for the request in progress, which is carried out and
// answered before the client is removed, and that no request after it is
// carried out: when the client left, the failed answer ends the receive loop,
// and when this server stops, the next request received is dropped.
func TestJobStreamFinishesTheRequestInProgressBeforeItRemovesTheClient(t *testing.T) {
	tests := []struct {
		name string
		// clientLeft ends the stream context while the request is in
		// progress, and fails the answer as to a client that closed its
		// connection; otherwise this server stops meanwhile
		clientLeft bool
	}{
		{name: "the client left", clientLeft: true},
		{name: "this server stops"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := &sendErrorTestLog{}
			events := &testEvents{}
			manager := &orderingJobStreamTestManager{events: events, extending: make(chan struct{}), extended: make(chan struct{})}
			serverCtx, stop := context.WithCancel(t.Context())
			defer stop()
			server := &Server{
				ctx:        serverCtx,
				jobManager: manager,
				logger:     hclog.New(&hclog.LoggerOptions{Output: logs, JSONFormat: true, Level: hclog.Trace}),
			}
			stream := newQueuedTestStream(t, events)
			if tt.clientLeft {
				stream.sendErr = status.Error(codes.Unavailable, "transport is closing")
			}

			returned := runJobStream(t, server, stream)
			stream.queue(t, extendLockRequest(1, time.Minute))
			waitClosed(t, manager.extending, "the lock extension did not reach the job manager")
			// a request gRPC received behind the one in progress
			stream.queue(t, subscriptionRequest(proto.StreamSubscriptionRequest_TYPE_SUBSCRIBE))
			if tt.clientLeft {
				stream.leave()
			} else {
				stop()
			}
			// the handler closes the gate before the extension ends: otherwise
			// the receive loop could carry out the queued request first
			waitForGateClose(t)
			assert.Never(t, func() bool { return isClosed(returned) }, 100*time.Millisecond, 5*time.Millisecond,
				"the handler returned while a request was in progress")
			close(manager.extended)
			waitClosed(t, returned, "the handler did not return once the request was carried out")

			assert.Equal(t, []string{"ExtendJobLockReq", "Send", "RemoveClient"}, events.list(),
				"the request in progress is answered before the client is removed, and the next one is not carried out")
			if tt.clientLeft {
				// the answer fails, which ends the receive loop before it
				// receives the next request
				assert.Equal(t, "debug", logs.levelOf(sendFailureMessage), "an answer to a client that left is no error; log: %s", logs)
			} else {
				require.Eventually(t, func() bool { return logs.entryOf(droppedRequestMessage) != nil }, 5*time.Second, 5*time.Millisecond, "log: %s", logs)
				dropped := logs.entryOf(droppedRequestMessage)
				assert.Equal(t, "debug", dropped["@level"])
				assert.Equal(t, "job-a", dropped["jobType"], "the log names what was dropped")
				assert.Equal(t, []string{"ExtendJobLockReq", "Send", "RemoveClient"}, events.list(), "the dropped request was not carried out")
				assert.NotContains(t, logs.String(), `"@level":"error"`, "a stopping server logs no error")
			}
		})
	}
}

// TestJobStreamOfAStoppingServerReturnsWhileItsClientIsIdle verifies that the
// handler of a stream returns when this server stops, although the stream
// goes on and its Recv blocks.
func TestJobStreamOfAStoppingServerReturnsWhileItsClientIsIdle(t *testing.T) {
	events := &testEvents{}
	stopped, stop := context.WithCancel(t.Context())
	stop()
	server := &Server{ctx: stopped, jobManager: &orderingJobStreamTestManager{events: events}, logger: hclog.NewNullLogger()}
	stream := newQueuedTestStream(t, events)

	waitClosed(t, runJobStream(t, server, stream), "the handler waited for a request that never came")

	assert.Equal(t, []string{"RemoveClient"}, events.list())
}

// TestJobStreamRemovesTheClientAfterTheRequestInProgress runs a job stream
// over a real gRPC server whose stream ends while a lock extension is in
// progress: the client cancels its stream, closes its connection, or a job
// fails to send, which aborts the stream. The extension comes back a moment
// after the stream context ended, as a cancelled call to a partition leader
// does, and the client is removed only after it.
func TestJobStreamRemovesTheClientAfterTheRequestInProgress(t *testing.T) {
	tests := []struct {
		name string
		end  func(t *testing.T, cancel context.CancelFunc, conn *grpc.ClientConn, clientCh chan jobmanager.Job)
	}{
		{name: "the client cancels its stream", end: func(_ *testing.T, cancel context.CancelFunc, _ *grpc.ClientConn, _ chan jobmanager.Job) {
			cancel()
		}},
		{name: "the client closes its connection", end: func(t *testing.T, _ context.CancelFunc, conn *grpc.ClientConn, _ chan jobmanager.Job) {
			require.NoError(t, conn.Close())
		}},
		{name: "a job fails to send", end: func(t *testing.T, _ context.CancelFunc, _ *grpc.ClientConn, clientCh chan jobmanager.Job) {
			select {
			case clientCh <- jobmanager.Job{Key: 9, Type: "job-a", InputVariables: []byte(`{"payload":"` + strings.Repeat("x", 1024) + `"}`)}:
			case <-time.After(5 * time.Second):
				t.Fatal("the job stream did not take the job")
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			events := &testEvents{}
			manager := &lingeringExtendTestManager{events: events, added: make(chan chan jobmanager.Job, 1), extending: make(chan struct{})}
			server := &Server{ctx: t.Context(), jobManager: manager, logger: hclog.NewNullLogger()}
			conn := startJobStreamTestServer(t, server, grpc.MaxSendMsgSize(256))
			ctx, cancel := context.WithCancel(metadata.AppendToOutgoingContext(t.Context(), jobmanager.MetadataClientID, "client-1"))
			defer cancel()
			stream, err := proto.NewZenBpmClient(conn).JobStream(ctx)
			require.NoError(t, err)
			var clientCh chan jobmanager.Job
			select {
			case clientCh = <-manager.added:
			case <-time.After(5 * time.Second):
				t.Fatal("the job stream did not register its client")
			}
			require.NoError(t, stream.Send(extendLockRequest(1, time.Minute)))
			waitClosed(t, manager.extending, "the lock extension did not reach the job manager")

			tt.end(t, cancel, conn, clientCh)

			require.Eventually(t, func() bool { return slices.Contains(events.list(), "RemoveClient") }, 5*time.Second, 5*time.Millisecond,
				"the client was not removed; events: %v", events.list())
			assert.Equal(t, []string{"ExtendStart", "ExtendEnd", "RemoveClient"}, events.list())
		})
	}
}

// TestJobStreamRequestsRefusesRequestsOnceClosed verifies that the request
// gate of a job stream refuses a request once closed, that closing waits for
// the request in progress only, and that a request which panics leaves it
// usable.
func TestJobStreamRequestsRefusesRequestsOnceClosed(t *testing.T) {
	t.Run("a request after close is refused", func(t *testing.T) {
		requests := &jobStreamRequests{}
		requests.close()
		handled, more := requests.handle(func() bool {
			t.Error("a request was carried out after close")
			return true
		})
		assert.False(t, handled)
		assert.False(t, more)
	})
	t.Run("close waits for the request in progress and refuses those waiting", func(t *testing.T) {
		requests := &jobStreamRequests{}
		started, finish := make(chan struct{}), make(chan struct{})
		first := make(chan bool, 1)
		go func() {
			handled, more := requests.handle(func() bool {
				close(started)
				<-finish
				return true
			})
			first <- handled && more
		}()
		waitClosed(t, started, "the first request did not start")
		closed := make(chan struct{})
		go func() {
			requests.close()
			close(closed)
		}()
		require.Eventually(t, requests.closed.Load, 5*time.Second, time.Millisecond)

		// a request that comes while close waits is refused at once, not
		// carried out once the one in progress is done
		refused := make(chan struct{})
		go func() {
			handled, _ := requests.handle(func() bool {
				t.Error("a request was carried out after close")
				return true
			})
			assert.False(t, handled)
			close(refused)
		}()
		waitClosed(t, refused, "a request that came while close waited was not refused")
		assert.False(t, isClosed(closed), "close returned while a request was in progress")

		close(finish)
		waitClosed(t, closed, "close did not return once the request was carried out")
		assert.True(t, <-first)
	})
	t.Run("a request that waited for the request in progress before close is refused", func(t *testing.T) {
		requests := &jobStreamRequests{}
		started, finish := make(chan struct{}), make(chan struct{})
		go requests.handle(func() bool {
			close(started)
			<-finish
			return true
		})
		waitClosed(t, started, "the first request did not start")
		refused := make(chan struct{})
		go func() {
			handled, _ := requests.handle(func() bool {
				t.Error("a request was carried out after close")
				return true
			})
			assert.False(t, handled)
			close(refused)
		}()
		// let the second request wait for the lock before close is called
		assert.Never(t, func() bool { return isClosed(refused) }, 50*time.Millisecond, 5*time.Millisecond)
		closed := make(chan struct{})
		go func() {
			requests.close()
			close(closed)
		}()
		require.Eventually(t, requests.closed.Load, 5*time.Second, time.Millisecond)

		close(finish)
		waitClosed(t, refused, "the waiting request was not refused")
		waitClosed(t, closed, "close did not return")
	})
	t.Run("a request which panics leaves the gate usable", func(t *testing.T) {
		requests := &jobStreamRequests{}
		assert.Panics(t, func() { requests.handle(func() bool { panic("request failed") }) })
		done := make(chan struct{})
		go func() {
			defer close(done)
			handled, more := requests.handle(func() bool { return true })
			assert.True(t, handled)
			assert.True(t, more)
			requests.close()
		}()
		waitClosed(t, done, "the gate stayed locked after a request panicked")
	})
}

// runJobStream runs the handler of stream in a goroutine and returns a channel
// closed once it returned.
func runJobStream(t *testing.T, server *Server, stream grpc.BidiStreamingServer[proto.JobStreamRequest, proto.JobStreamResponse]) <-chan struct{} {
	t.Helper()
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		assert.NoError(t, server.JobStream(stream))
	}()
	return returned
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func waitClosed(t *testing.T, ch <-chan struct{}, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatal(msg)
	}
}

// waitForGateClose waits until a goroutine is blocked on the gate's mutex in
// jobStreamRequests.close, as the handler of a stream that ended is while a
// request is in progress. close marks the gate closed before it takes the
// mutex, so the receive loop then carries out no request after the one in
// progress. A goroutine merely inside close may not have marked it yet.
func waitForGateClose(t *testing.T) {
	t.Helper()
	buf := make([]byte, 1<<20)
	require.Eventually(t, func() bool {
		for _, g := range strings.Split(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
			header, frames, _ := strings.Cut(g, "\n")
			if strings.Contains(header, "[sync.Mutex.Lock") && strings.Contains(frames, "(*jobStreamRequests).close(") {
				return true
			}
		}
		return false
	}, 5*time.Second, time.Millisecond, "the handler did not close the gate")
}

// orderedTestStream is a job stream which records its sends in events. Its
// Recv returns the requests queued on it, as gRPC returns those it received,
// whether or not the stream context ended, and blocks while there is none,
// until the test ends.
type orderedTestStream struct {
	*jobStreamTestServer
	events   *testEvents
	requests chan *proto.JobStreamRequest
	ended    chan struct{}
	leave    context.CancelFunc
}

func newQueuedTestStream(t *testing.T, events *testEvents) *orderedTestStream {
	t.Helper()
	ctx, leave := context.WithCancel(context.Background())
	ended := make(chan struct{})
	t.Cleanup(func() {
		leave()
		close(ended)
	})
	stream := &orderedTestStream{
		jobStreamTestServer: newJobStreamTestServer(),
		events:              events,
		requests:            make(chan *proto.JobStreamRequest, 4),
		ended:               ended,
		leave:               leave,
	}
	stream.ctx = ctx
	return stream
}

// queue has Recv return req.
func (s *orderedTestStream) queue(t *testing.T, req *proto.JobStreamRequest) {
	t.Helper()
	select {
	case s.requests <- req:
	case <-time.After(5 * time.Second):
		t.Fatal("the request could not be queued")
	}
}

func (s *orderedTestStream) Recv() (*proto.JobStreamRequest, error) {
	select {
	case req := <-s.requests:
		return req, nil
	case <-s.ended:
		return nil, status.Error(codes.Canceled, "context canceled")
	}
}

func (s *orderedTestStream) Send(response *proto.JobStreamResponse) error {
	s.events.add("Send")
	return s.jobStreamTestServer.Send(response)
}

// orderingJobStreamTestManager records in events when it subscribes, extends a
// lock and removes the client. With extending set, it closes extending when a
// lock extension arrives and holds the extension until extended is closed.
type orderingJobStreamTestManager struct {
	jobStreamTestManager
	events    *testEvents
	extending chan struct{}
	extended  chan struct{}
}

func (m *orderingJobStreamTestManager) AddClientJobSub(context.Context, jobmanager.ClientID, jobmanager.JobType, jobmanager.SubscriptionSettings) error {
	m.events.add("AddClientJobSub")
	return nil
}

func (m *orderingJobStreamTestManager) ExtendJobLockReq(context.Context, jobmanager.ClientID, int64, time.Duration, *int64) (time.Time, error) {
	m.events.add("ExtendJobLockReq")
	if m.extending != nil {
		close(m.extending)
		<-m.extended
	}
	return time.Now().Add(time.Minute), nil
}

func (m *orderingJobStreamTestManager) RemoveClient(context.Context, jobmanager.ClientID) {
	m.events.add("RemoveClient")
}

// lingeringExtendTestManager hands the client channel of every added client
// to the test, and holds a lock extension until the stream context ended and
// a moment after it, as a cancelled call to a partition leader takes to come
// back. It records in events when the extension starts and ends and when the
// client is removed.
type lingeringExtendTestManager struct {
	jobStreamTestManager
	events    *testEvents
	added     chan chan jobmanager.Job
	extending chan struct{}
}

func (m *lingeringExtendTestManager) AddClient(_ context.Context, _ jobmanager.ClientID, ch chan jobmanager.Job) error {
	m.added <- ch
	return nil
}

func (m *lingeringExtendTestManager) ExtendJobLockReq(ctx context.Context, _ jobmanager.ClientID, _ int64, _ time.Duration, _ *int64) (time.Time, error) {
	m.events.add("ExtendStart")
	close(m.extending)
	<-ctx.Done()
	time.Sleep(20 * time.Millisecond)
	m.events.add("ExtendEnd")
	return time.Time{}, ctx.Err()
}

func (m *lingeringExtendTestManager) RemoveClient(context.Context, jobmanager.ClientID) {
	m.events.add("RemoveClient")
}

// testEvents is the order in which events of concurrent goroutines happened.
type testEvents struct {
	mu     sync.Mutex
	events []string
}

func (e *testEvents) add(event string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.events = append(e.events, event)
}

func (e *testEvents) list() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.events)
}
