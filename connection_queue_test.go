package acp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type asyncMessageReader struct {
	ch  chan []byte
	buf []byte
}

func newAsyncMessageReader(capacity int) *asyncMessageReader {
	return &asyncMessageReader{ch: make(chan []byte, capacity)}
}

func (r *asyncMessageReader) Read(p []byte) (int, error) {
	for len(r.buf) == 0 {
		next, ok := <-r.ch
		if !ok {
			return 0, io.EOF
		}
		r.buf = next
	}
	n := copy(p, r.buf)
	r.buf = r.buf[n:]
	return n, nil
}

func (r *asyncMessageReader) send(msg []byte) {
	r.ch <- msg
}

func (r *asyncMessageReader) close() {
	close(r.ch)
}

func sessionUpdateNotificationLine(t *testing.T, seq int) []byte {
	t.Helper()

	params, err := json.Marshal(SessionNotification{
		SessionId: SessionId("test-session"),
		Update:    UpdateAgentMessageText(fmt.Sprintf("update-%d", seq)),
	})
	if err != nil {
		t.Fatalf("marshal session/update params: %v", err)
	}

	line, err := json.Marshal(anyMessage{
		JSONRPC: "2.0",
		Method:  ClientMethodSessionUpdate,
		Params:  params,
	})
	if err != nil {
		t.Fatalf("marshal session/update notification: %v", err)
	}
	return append(line, '\n')
}

func TestConnectionMaxQueuedNotificationsOption(t *testing.T) {
	t.Run("default", func(t *testing.T) {
		c := NewConnection(func(context.Context, string, json.RawMessage) (any, *RequestError) {
			return nil, nil
		}, io.Discard, strings.NewReader(""))
		if got := cap(c.notificationQueue); got != defaultMaxQueuedNotifications {
			t.Fatalf("default notification queue cap = %d, want %d", got, defaultMaxQueuedNotifications)
		}
		if got := c.maxQueuedNotifications; got != defaultMaxQueuedNotifications {
			t.Fatalf("default max queued notifications = %d, want %d", got, defaultMaxQueuedNotifications)
		}
	})

	t.Run("non_positive_falls_back_to_default", func(t *testing.T) {
		c := NewConnection(func(context.Context, string, json.RawMessage) (any, *RequestError) {
			return nil, nil
		}, io.Discard, strings.NewReader(""), WithMaxQueuedNotifications(0))
		if got := cap(c.notificationQueue); got != defaultMaxQueuedNotifications {
			t.Fatalf("fallback notification queue cap = %d, want %d", got, defaultMaxQueuedNotifications)
		}
	})

	t.Run("agent_and_client_constructors_apply_option", func(t *testing.T) {
		clientConn := NewClientSideConnection(&clientFuncs{}, io.Discard, strings.NewReader(""), WithMaxQueuedNotifications(7))
		if got := cap(clientConn.conn.notificationQueue); got != 7 {
			t.Fatalf("client notification queue cap = %d, want 7", got)
		}

		agentConn := NewAgentSideConnection(&agentFuncs{}, io.Discard, strings.NewReader(""), WithMaxQueuedNotifications(9))
		if got := cap(agentConn.conn.notificationQueue); got != 9 {
			t.Fatalf("agent notification queue cap = %d, want 9", got)
		}
	})
}

func TestClientSideConnectionNotificationBurstQueueCapacity(t *testing.T) {
	const totalNotifications = defaultMaxQueuedNotifications + 128

	t.Run("default_capacity_overflows", func(t *testing.T) {
		reader := newAsyncMessageReader(totalNotifications)
		defer reader.close()

		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		var delivered atomic.Int64

		c := NewClientSideConnection(&clientFuncs{
			SessionUpdateFunc: func(context.Context, SessionNotification) error {
				if delivered.Add(1) == 1 {
					close(firstStarted)
					<-releaseFirst
				}
				return nil
			},
		}, io.Discard, reader)

		reader.send(sessionUpdateNotificationLine(t, 0))
		select {
		case <-firstStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for first session/update handler")
		}

		producerDone := make(chan struct{})
		go func() {
			defer close(producerDone)
			for i := 1; i < totalNotifications; i++ {
				reader.send(sessionUpdateNotificationLine(t, i))
			}
		}()

		select {
		case <-producerDone:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for notification producer")
		}

		select {
		case <-c.Done():
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for connection cancellation on queue overflow")
		}

		if cause := context.Cause(c.conn.ctx); !errors.Is(cause, ErrNotificationQueueOverflow) {
			t.Fatalf("connection cancellation cause = %v, want %v", cause, ErrNotificationQueueOverflow)
		}

		close(releaseFirst)
	})

	t.Run("configured_capacity_delivers_all_notifications", func(t *testing.T) {
		reader := newAsyncMessageReader(totalNotifications)
		defer reader.close()

		firstStarted := make(chan struct{})
		releaseFirst := make(chan struct{})
		var delivered atomic.Int64

		c := NewClientSideConnection(&clientFuncs{
			SessionUpdateFunc: func(context.Context, SessionNotification) error {
				if delivered.Add(1) == 1 {
					close(firstStarted)
					<-releaseFirst
				}
				return nil
			},
		}, io.Discard, reader, WithMaxQueuedNotifications(totalNotifications*2))

		reader.send(sessionUpdateNotificationLine(t, 0))
		select {
		case <-firstStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for first session/update handler")
		}

		producerDone := make(chan struct{})
		go func() {
			defer close(producerDone)
			for i := 1; i < totalNotifications; i++ {
				reader.send(sessionUpdateNotificationLine(t, i))
			}
		}()

		select {
		case <-producerDone:
		case <-time.After(2 * time.Second):
			t.Fatal("timeout waiting for notification producer")
		}

		select {
		case <-c.Done():
			t.Fatalf("connection closed while burst was queued: %v", context.Cause(c.conn.ctx))
		case <-time.After(50 * time.Millisecond):
		}

		close(releaseFirst)
		waitForDeliveredNotifications(t, &delivered, totalNotifications)

		select {
		case <-c.Done():
			t.Fatalf("connection closed after delivering burst: %v", context.Cause(c.conn.ctx))
		default:
		}
	})
}

func waitForDeliveredNotifications(t *testing.T, delivered *atomic.Int64, want int64) {
	t.Helper()

	deadline := time.After(2 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		if got := delivered.Load(); got == want {
			return
		}

		select {
		case <-deadline:
			t.Fatalf("delivered %d notifications, want %d", delivered.Load(), want)
		case <-ticker.C:
		}
	}
}

func sessionUpdateNotificationLineWithText(t *testing.T, text string) []byte {
	t.Helper()

	params, err := json.Marshal(SessionNotification{
		SessionId: SessionId("test-session"),
		Update:    UpdateAgentMessageText(text),
	})
	if err != nil {
		t.Fatalf("marshal session/update params: %v", err)
	}

	line, err := json.Marshal(anyMessage{
		JSONRPC: "2.0",
		Method:  ClientMethodSessionUpdate,
		Params:  params,
	})
	if err != nil {
		t.Fatalf("marshal session/update notification: %v", err)
	}
	return append(line, '\n')
}

// notificationRecorder records the payload of each delivered session/update in
// order and blocks the first one until released.
type notificationRecorder struct {
	mu      sync.Mutex
	texts   []string
	started chan struct{}
	release chan struct{}
}

func newNotificationRecorder() *notificationRecorder {
	return &notificationRecorder{started: make(chan struct{}), release: make(chan struct{})}
}

func (r *notificationRecorder) handle(ctx context.Context, method string, params json.RawMessage) (any, *RequestError) {
	if method != ClientMethodSessionUpdate {
		return nil, nil
	}
	var notification SessionNotification
	if err := json.Unmarshal(params, &notification); err != nil {
		return nil, NewInvalidParams(map[string]any{"error": err.Error()})
	}
	text := ""
	if notification.Update.AgentMessageChunk != nil && notification.Update.AgentMessageChunk.Content.Text != nil {
		text = notification.Update.AgentMessageChunk.Content.Text.Text
	}

	r.mu.Lock()
	first := len(r.texts) == 0
	r.texts = append(r.texts, text)
	r.mu.Unlock()
	if first {
		close(r.started)
		<-r.release
	}
	return nil, nil
}

func (r *notificationRecorder) delivered() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.texts...)
}

func (r *notificationRecorder) unblock() {
	select {
	case <-r.release:
	default:
		close(r.release)
	}
}

// TestConnectionPausesReceiveAtNotificationByteBudget proves that a peer
// writing large notifications is stopped once queued notification bytes reach
// the configured budget, and that releasing the handler delivers every
// notification in order without an overflow close.
func TestConnectionPausesReceiveAtNotificationByteBudget(t *testing.T) {
	const (
		budget      = 1 << 20
		total       = 128
		payloadSize = 64 << 10
	)

	lines := make([][]byte, total)
	for i := range lines {
		lines[i] = sessionUpdateNotificationLineWithText(t, fmt.Sprintf("update-%03d-%s", i, strings.Repeat("x", payloadSize)))
	}
	totalBytes := 0
	for _, line := range lines {
		totalBytes += len(line)
	}

	peerReader, peerWriter := io.Pipe()
	recorder := newNotificationRecorder()
	conn := NewConnection(recorder.handle, io.Discard, peerReader,
		WithMaxQueuedNotificationBytes(budget),
		WithMaxQueuedNotifications(total*2),
	)
	t.Cleanup(func() {
		recorder.unblock()
		_ = peerWriter.Close()
		_ = peerReader.Close()
	})

	var wrote atomic.Int64
	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		for _, line := range lines {
			n, err := peerWriter.Write(line)
			wrote.Add(int64(n))
			if err != nil {
				return
			}
		}
	}()

	select {
	case <-recorder.started:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for the first session/update handler")
	}

	waitForWriteProgress(t, &wrote, budget)

	// The consumer is stalled and the queue holds at least the byte budget, so
	// the peer cannot complete every write. Without the budget all writes
	// succeed because the queue only counts notifications.
	select {
	case <-writeDone:
		t.Fatalf("peer wrote all %d bytes while the consumer was stalled", totalBytes)
	case <-time.After(100 * time.Millisecond):
	}

	if got := wrote.Load(); got >= int64(totalBytes) {
		t.Fatalf("peer wrote %d bytes, the full burst is %d", got, totalBytes)
	}

	recorder.unblock()
	select {
	case <-writeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for the peer to finish after the handler was released")
	}

	waitForDeliveredTexts(t, recorder, total)

	delivered := recorder.delivered()
	for i, text := range delivered {
		want := fmt.Sprintf("update-%03d-", i)
		if !strings.HasPrefix(text, want) {
			t.Fatalf("notification %d = %.16q, want prefix %q", i, text, want)
		}
	}

	select {
	case <-conn.Done():
		t.Fatalf("connection closed while draining a bounded queue: %v", context.Cause(conn.ctx))
	default:
	}
}

// TestConnectionByteBudgetAdmitsOversizedAlone proves that one notification
// larger than the budget is processed when nothing else is charged.
func TestConnectionByteBudgetAdmitsOversizedAlone(t *testing.T) {
	const budget = 4 << 10

	oversized := sessionUpdateNotificationLineWithText(t, "oversized-"+strings.Repeat("x", 64<<10))
	small := sessionUpdateNotificationLineWithText(t, "small-after-oversized")

	recorder := newNotificationRecorder()
	recorder.unblock()
	peerReader, peerWriter := io.Pipe()
	conn := NewConnection(recorder.handle, io.Discard, peerReader,
		WithMaxQueuedNotificationBytes(budget),
		WithMaxQueuedNotifications(8),
	)
	t.Cleanup(func() {
		_ = peerWriter.Close()
		_ = peerReader.Close()
	})

	// The peer stays connected so a close would prove an oversized message was
	// rejected rather than the reader reaching EOF.
	go func() {
		for _, line := range [][]byte{oversized, small} {
			if _, err := peerWriter.Write(line); err != nil {
				return
			}
		}
	}()

	waitForDeliveredTexts(t, recorder, 2)

	delivered := recorder.delivered()
	if !strings.HasPrefix(delivered[0], "oversized-") || delivered[1] != "small-after-oversized" {
		t.Fatalf("delivered order = %q, %q", delivered[0][:min(len(delivered[0]), 16)], delivered[1])
	}

	select {
	case <-conn.Done():
		t.Fatalf("connection closed on an oversized notification: %v", context.Cause(conn.ctx))
	default:
	}
}

// TestConnectionByteBudgetWaiterReleasedOnClose proves that a paused receiver
// resumes once the consumer drains, and that peer EOF then ends the connection
// with no writer goroutine left behind.
func TestConnectionByteBudgetWaiterReleasedOnClose(t *testing.T) {
	const (
		budget = 64 << 10
		total  = 32
	)

	lines := make([][]byte, total)
	for i := range lines {
		lines[i] = sessionUpdateNotificationLineWithText(t, fmt.Sprintf("update-%03d-%s", i, strings.Repeat("x", 16<<10)))
	}

	peerReader, peerWriter := io.Pipe()
	recorder := newNotificationRecorder()
	conn := NewConnection(recorder.handle, io.Discard, peerReader,
		WithMaxQueuedNotificationBytes(budget),
		WithMaxQueuedNotifications(total*2),
	)
	t.Cleanup(func() {
		recorder.unblock()
		_ = peerWriter.Close()
		_ = peerReader.Close()
	})

	var wrote atomic.Int64
	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		for _, line := range lines {
			n, err := peerWriter.Write(line)
			wrote.Add(int64(n))
			if err != nil {
				return
			}
		}
		if err := peerWriter.Close(); err != nil {
			return
		}
	}()

	select {
	case <-recorder.started:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for the first session/update handler")
	}
	waitForWriteProgress(t, &wrote, budget)

	// Releasing the consumer drains the queue, which resumes the paused
	// receiver. Closing the writer then delivers EOF, so the connection ends.
	recorder.unblock()

	select {
	case <-writeDone:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for the peer writer after the handler was released")
	}
	select {
	case <-conn.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for connection shutdown after peer EOF")
	}
	select {
	case <-conn.NotificationsDone():
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for the notification worker to finish")
	}

	delivered := recorder.delivered()
	if len(delivered) != total {
		t.Fatalf("delivered %d notifications, want %d", len(delivered), total)
	}
}

// waitForWriteProgress waits until the peer has written at least want bytes.
func waitForWriteProgress(t *testing.T, wrote *atomic.Int64, want int64) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for wrote.Load() < want {
		if time.Now().After(deadline) {
			t.Fatalf("peer wrote %d bytes, want at least %d", wrote.Load(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

func waitForDeliveredTexts(t *testing.T, recorder *notificationRecorder, want int) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for len(recorder.delivered()) < want {
		if time.Now().After(deadline) {
			t.Fatalf("delivered %d notifications, want %d", len(recorder.delivered()), want)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestInboundMessageBytesReportsParamsSize proves that handlers can read the
// encoded params size the byte budget charged.
func TestInboundMessageBytesReportsParamsSize(t *testing.T) {
	line := sessionUpdateNotificationLineWithText(t, "sized-payload")

	sizes := make(chan int, 1)
	NewConnection(func(ctx context.Context, method string, params json.RawMessage) (any, *RequestError) {
		if InboundMessageBytes(ctx) != len(params) {
			t.Errorf("InboundMessageBytes(ctx) = %d, want %d", InboundMessageBytes(ctx), len(params))
		}
		select {
		case sizes <- InboundMessageBytes(ctx):
		default:
		}
		return nil, nil
	}, io.Discard, bytes.NewReader(line), WithMaxQueuedNotificationBytes(1<<20))

	select {
	case size := <-sizes:
		if size <= 0 {
			t.Fatalf("InboundMessageBytes = %d, want a positive size", size)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for the session/update handler")
	}
}
