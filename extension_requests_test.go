package acp

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

type clearOnlyDeadlineWriter struct{ io.Writer }

func (w clearOnlyDeadlineWriter) SetWriteDeadline(deadline time.Time) error {
	if deadline.IsZero() {
		return nil
	}
	return os.ErrNoDeadline
}

func TestBoundedExtensionWriterCapability(t *testing.T) {
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	for _, tc := range []struct {
		name string
		w    io.Writer
		want bool
	}{
		{"deadline-capable", conn, true},
		{"undeadlined", io.Discard, false},
		{"clear-only", clearOnlyDeadlineWriter{io.Discard}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, w := io.Pipe()
			defer r.Close()
			defer w.Close()
			client := NewClientSideConnection(nil, tc.w, r, WithBoundedExtensionWrites(time.Time{}))
			if got := client.SupportsBoundedExtensionRequests(context.Background()); got != tc.want {
				t.Fatalf("bounded extension writer support = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestBoundedExtensionRejectsDirectTLS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	server := httptest.NewTLSServer(nil)
	defer server.Close()
	config := server.Client().Transport.(*http.Transport).TLSClientConfig
	transport, err := tls.Dial("tcp", server.Listener.Addr().String(), config)
	if err != nil {
		t.Fatal(err)
	}
	defer transport.Close()
	client := NewClientSideConnection(nil, transport, transport, WithBoundedExtensionWrites(time.Time{}))
	if client.SupportsBoundedExtensionRequests(ctx) {
		t.Fatal("advertised bounded writes on a direct TLS connection")
	}
	result := boundedResult(t, ctx, beginBounded(client, ctx, nil, nil))
	checkNotSent(t, result.err, ErrBoundedWriteUnsupported)
	if result.request != nil {
		t.Fatal("returned a bounded handle on a direct TLS connection")
	}
}

type partialOrdinaryWriter struct {
	net.Conn
	calls int
}

func (w *partialOrdinaryWriter) Write([]byte) (int, error) {
	w.calls++
	return 1, io.ErrUnexpectedEOF
}

func TestBoundedExtensionRejectsWriterAfterOrdinaryPartialWrite(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	writer := &partialOrdinaryWriter{Conn: conn}
	client := NewClientSideConnection(nil, writer, conn, WithBoundedExtensionWrites(time.Time{}))
	if _, err := client.CallExtension(ctx, "_legacy", nil); err == nil ||
		!strings.Contains(err.Error(), io.ErrUnexpectedEOF.Error()) {
		t.Fatalf("ordinary extension lost write error: %v", err)
	}
	result := boundedResult(t, ctx, beginBounded(client, ctx, nil, nil))
	checkNotSent(t, result.err, ErrPeerDisconnected)
	if result.request != nil || writer.calls != 1 {
		t.Fatalf("bounded request used corrupted writer: handle=%v writes=%d", result.request, writer.calls)
	}
}

func TestBoundedExtensionPreservesWriterBaseline(t *testing.T) {
	baseline := time.Unix(1, 0)
	for _, tc := range []struct {
		name string
		opts []ConnectionOption
	}{
		{name: "without opt-in"},
		{name: "with opt-in", opts: []ConnectionOption{WithBoundedExtensionWrites(baseline)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			conn, peer := net.Pipe()
			defer conn.Close()
			defer peer.Close()
			if err := conn.SetWriteDeadline(baseline); err != nil {
				t.Fatal(err)
			}
			// A waiting peer would receive the frame if the expired baseline
			// were cleared or extended to the later request deadline.
			go func() {
				var frame [256]byte
				_, _ = peer.Read(frame[:])
			}()
			client := NewClientSideConnection(nil, conn, conn, tc.opts...)
			enabled := len(tc.opts) != 0
			if got := client.SupportsBoundedExtensionRequests(ctx); got != enabled {
				t.Fatalf("bounded extension writer support = %v, want %v", got, enabled)
			}
			result := boundedResult(t, ctx, beginBounded(client, ctx, nil, nil))
			if enabled {
				if result.request == nil || !errors.Is(result.err, os.ErrDeadlineExceeded) {
					t.Fatalf("bounded write did not respect the expired baseline: %v", result.err)
				}
			} else {
				checkNotSent(t, result.err, ErrBoundedWriteUnsupported)
			}
			if _, err := client.CallExtension(ctx, "_legacy", nil); err == nil ||
				!strings.Contains(err.Error(), os.ErrDeadlineExceeded.Error()) {
				t.Fatalf("ordinary extension did not respect the original deadline: %v", err)
			}
		})
	}
}

type failedDeadlineSetupWriter struct {
	net.Conn
	setupErr, restoreErr error
	changesDeadline      bool
}

func (w failedDeadlineSetupWriter) SetWriteDeadline(deadline time.Time) error {
	if !w.changesDeadline {
		return w.setupErr
	}
	if deadline.IsZero() {
		if w.restoreErr != nil {
			return w.restoreErr
		}
		return w.Conn.SetWriteDeadline(deadline)
	}
	// Model a setter that changes the underlying stream then reports failure.
	if err := w.Conn.SetWriteDeadline(time.Unix(1, 0)); err != nil {
		return err
	}
	return w.setupErr
}

func TestBoundedExtensionFailedProbeClosesWriterIfBaselineCannotBeRestored(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	baseline, _ := ctx.Deadline()
	if err := conn.SetWriteDeadline(baseline); err != nil {
		t.Fatal(err)
	}
	writer := failedDeadlineSetupWriter{Conn: conn, setupErr: io.ErrUnexpectedEOF, changesDeadline: true}
	client := NewClientSideConnection(nil, writer, conn, WithBoundedExtensionWrites(baseline))
	if client.SupportsBoundedExtensionRequests(ctx) {
		t.Fatal("probe reported support despite failing to set the deadline")
	}
	select {
	case <-client.Done():
	default:
		t.Fatal("connection remained open with an unrecovered write deadline")
	}
	if _, err := client.CallExtension(ctx, "_legacy", nil); !errors.Is(err, ErrPeerDisconnected) {
		t.Fatalf("ordinary extension after failed probe and rollback: %v, want peer disconnect", err)
	}
}

func TestBoundedExtensionDeadlineSetupFailure(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		setupErr, restoreErr error
		changesDeadline      bool
	}{
		{name: "baseline restored", setupErr: io.ErrUnexpectedEOF, changesDeadline: true},
		{name: "setup reports unsupported after changing deadline", setupErr: errors.ErrUnsupported, changesDeadline: true},
		{name: "rollback fails", setupErr: io.ErrUnexpectedEOF, restoreErr: io.ErrClosedPipe, changesDeadline: true},
		{name: "no deadline support", setupErr: os.ErrNoDeadline},
		{name: "unsupported operation", setupErr: errors.ErrUnsupported},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			conn, peer := net.Pipe()
			defer conn.Close()
			defer peer.Close()
			deadline, _ := ctx.Deadline()
			if err := peer.SetReadDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			writer := failedDeadlineSetupWriter{conn, tc.setupErr, tc.restoreErr, tc.changesDeadline}
			client := NewClientSideConnection(nil, writer, conn, WithBoundedExtensionWrites(time.Time{}))
			result := boundedResult(t, ctx, beginBounded(client, ctx, nil, nil))
			checkNotSent(t, result.err, tc.setupErr)
			wantUnsupported := tc.setupErr == os.ErrNoDeadline || tc.setupErr == errors.ErrUnsupported
			if got := errors.Is(result.err, ErrBoundedWriteUnsupported); got != wantUnsupported {
				t.Fatalf("unsupported deadline classification = %v, want %v: %v", got, wantUnsupported, result.err)
			}
			if result.request != nil {
				t.Fatal("deadline setup failure returned a request handle")
			}

			if tc.restoreErr != nil {
				if _, err := client.CallExtension(ctx, "_legacy", nil); !errors.Is(err, ErrPeerDisconnected) {
					t.Fatalf("ordinary extension after failed rollback: %v, want peer disconnect", err)
				}
				return
			}
			legacy := make(chan error, 1)
			go func() { legacy <- client.NotifyExtension(ctx, "_legacy", nil) }()
			readRPC(t, bufio.NewReader(peer), "_legacy")
			if err := <-legacy; err != nil {
				t.Fatal(err)
			}
		})
	}
}

type boundedTestResult struct {
	request *BoundedExtensionRequest
	err     error
}

func testBoundedRPC(t *testing.T) (context.Context, *ClientSideConnection, net.Conn, *bufio.Reader) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	conn, peer := net.Pipe()
	t.Cleanup(func() {
		cancel()
		_ = conn.Close()
		_ = peer.Close()
	})
	deadline, _ := ctx.Deadline()
	if err := peer.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	return ctx, NewClientSideConnection(nil, conn, conn, WithBoundedExtensionWrites(time.Time{})), peer, bufio.NewReader(peer)
}

func beginBounded(client *ClientSideConnection, ctx context.Context, beforeWrite func(context.Context) (func(), error), params any) <-chan boundedTestResult {
	done := make(chan boundedTestResult, 1)
	go func() {
		request, err := client.BeginBoundedExtension(ctx, "_session/steering", params, beforeWrite)
		done <- boundedTestResult{request, err}
	}()
	return done
}

func readRPC(t *testing.T, peer *bufio.Reader, wantMethod string) json.RawMessage {
	t.Helper()
	line, err := peer.ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	var msg struct {
		Method string          `json:"method"`
		ID     json.RawMessage `json:"id"`
	}
	if err := json.Unmarshal(line, &msg); err != nil || msg.Method != wantMethod {
		t.Fatalf("frame = %s, want %s: %v", line, wantMethod, err)
	}
	return msg.ID
}

func sendRPC(t *testing.T, peer net.Conn, frame string, args ...any) {
	t.Helper()
	if _, err := fmt.Fprintf(peer, frame+"\n", args...); err != nil {
		t.Fatal(err)
	}
}

func boundedResult(t *testing.T, ctx context.Context, done <-chan boundedTestResult) boundedTestResult {
	t.Helper()
	select {
	case result := <-done:
		if result.request != nil {
			t.Cleanup(result.request.Close)
		}
		return result
	case <-ctx.Done():
		t.Fatal("bounded call did not return")
		return boundedTestResult{}
	}
}

const boundedResultFrame = `{"id":%s,"jsonrpc":"2.0","result":{"outcome":"injected"}}`

func TestBoundedExtensionResponseScope(t *testing.T) {
	for _, tc := range []struct {
		name  string
		frame string
		code  int
	}{
		{"valid rejection", `{"id":%s,"jsonrpc":"2.0","error":{"code":-32602,"message":"invalid"}}`, -32602},
		{"wrong version", `{"id":%s,"jsonrpc":"1.0","error":{"code":-32602,"message":"invalid"}}`, 0},
		{"non-string version", `{"id":%s,"jsonrpc":2,"error":{"code":-32602,"message":"invalid"}}`, 0},
		{"contradictory", `{"id":%s,"jsonrpc":"2.0","result":null,"error":{"code":-32602,"message":"invalid"}}`, 0},
		{"null error with result", `{"id":%s,"jsonrpc":"2.0","result":{},"error":null}`, 0},
		{"response has method", `{"id":%s,"jsonrpc":"2.0","method":"_other","result":{}}`, 0},
		{"missing result and error", `{"id":%s,"jsonrpc":"2.0"}`, 0},
		{"null error message", `{"id":%s,"jsonrpc":"2.0","error":{"code":-32602,"message":null}}`, 0},
		{"duplicate error code", `{"id":%s,"jsonrpc":"2.0","error":{"code":1,"code":-32602,"message":"invalid"}}`, 0},
		{"duplicate result", `{"id":%s,"jsonrpc":"2.0","result":{},"result":{}}`, 0},
		{"aliased result with error", `{"id":%s,"jsonrpc":"2.0","Result":{},"error":{"code":-32602,"message":"invalid"}}`, 0},
		{"aliased error with result", `{"id":%s,"jsonrpc":"2.0","result":{},"Error":{"code":-32602,"message":"invalid"}}`, 0},
		{"aliased result with inbound method", `{"id":%s,"jsonrpc":"2.0","method":"_other","Result":{}}`, 0},
		{"aliased id", `{"id":%[1]s,"ID":%[1]s,"jsonrpc":"2.0","result":{}}`, 0},
		{"aliased error code", `{"id":%s,"jsonrpc":"2.0","error":{"code":-32602,"Code":-32601,"message":"invalid"}}`, 0},
		{"non-JSON trailing whitespace", `{"id":%s,"jsonrpc":"2.0","error":{"code":-32602,"message":"invalid"}}` + "\u00a0", 0},
		{"missing comma before id", `{"result":{"nested":[{}]} "id":%s,"jsonrpc":"2.0"}`, 0},
		{"missing colon before id", `{"jsonrpc" "2.0","id":%s,"result":{}}`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, client, peer, reader := testBoundedRPC(t)
			legacy := make(chan error, 1)
			go func() { legacy <- promptOnce(ctx, client) }()
			legacyID := readRPC(t, reader, AgentMethodSessionPrompt)
			start := beginBounded(client, ctx, nil, nil)
			id := readRPC(t, reader, "_session/steering")
			result := boundedResult(t, ctx, start)
			if result.err != nil {
				t.Fatal(result.err)
			}
			// A valid envelope for an unknown ID cannot settle the steer.
			sendRPC(t, peer, boundedResultFrame, "700")
			sendRPC(t, peer, `{"id":%s,"jsonrpc":"1.0","error":{"code":-32602,"message":"legacy"}}`, legacyID)
			requireRemoteOrigin(t, <-legacy, true)
			sendRPC(t, peer, tc.frame, id)
			raw, err := result.request.Wait(ctx)
			requireRemoteOrigin(t, err, tc.code != 0)
			if raw != nil {
				t.Fatalf("error envelope returned a result: %s", raw)
			}
			if tc.code != 0 {
				var requestErr *RequestError
				if !errors.As(err, &requestErr) || requestErr.Code != tc.code {
					t.Fatalf("response error = %v, want code %d", err, tc.code)
				}
			}
		})
	}
}

func TestBoundedExtensionConflictingIDDoesNotSettleOrdinaryRequest(t *testing.T) {
	for _, field := range []string{"ID", "id", `\u0069\u0064`} {
		t.Run(field, func(t *testing.T) {
			ctx, client, peer, reader := testBoundedRPC(t)
			legacy := make(chan error, 1)
			go func() { legacy <- promptOnce(ctx, client) }()
			legacyID := readRPC(t, reader, AgentMethodSessionPrompt)
			start := beginBounded(client, ctx, nil, nil)
			id := readRPC(t, reader, "_session/steering")
			result := boundedResult(t, ctx, start)
			if result.err != nil {
				t.Fatal(result.err)
			}
			sendRPC(t, peer, `{"result":{"nested":[{"ID":0,"text":"\"}]"}]},"%s":%s,"id":%s,"jsonrpc":"2.0"}`, field, id, legacyID)
			_, err := result.request.Wait(ctx)
			requireRemoteOrigin(t, err, false)

			sendRPC(t, peer, `{"id":%s,"jsonrpc":"2.0","error":{"code":-32602,"message":"legacy"}}`, legacyID)
			requireRemoteOrigin(t, <-legacy, true)
			sendRPC(t, peer, boundedResultFrame, id)
			if raw, err := result.request.Wait(ctx); err != nil || string(raw) != `{"outcome":"injected"}` {
				t.Fatalf("valid bounded reply after conflicting ID = %s, %v", raw, err)
			}
		})
	}
}

func TestBoundedExtensionResponseRequiresCompleteFrame(t *testing.T) {
	ctx, client, peer, reader := testBoundedRPC(t)
	start := beginBounded(client, ctx, nil, nil)
	id := readRPC(t, reader, "_session/steering")
	result := boundedResult(t, ctx, start)
	if result.err != nil {
		t.Fatal(result.err)
	}
	if _, err := fmt.Fprintf(peer, `{"id":%s,"jsonrpc":"2.0","error":{"code":-32602,"message":"invalid"}}`, id); err != nil {
		t.Fatal(err)
	}
	if err := peer.Close(); err != nil {
		t.Fatal(err)
	}
	_, err := result.request.Wait(ctx)
	requireRemoteOrigin(t, err, false)
}

func TestBoundedExtensionWaitPrefersPeerDisconnect(t *testing.T) {
	for _, tc := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
	}{
		{
			name: "caller canceled",
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()
				return ctx, cancel
			},
		},
		{
			name: "caller deadline expired",
			ctx: func() (context.Context, context.CancelFunc) {
				return context.WithDeadline(context.Background(), time.Unix(1, 0))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			connCtx, disconnect := context.WithCancelCause(context.Background())
			disconnect(ErrPeerDisconnected)
			ctx, cancel := tc.ctx()
			defer cancel()
			request := &BoundedExtensionRequest{
				conn:    &Connection{ctx: connCtx},
				replies: make(chan boundedExtensionReply),
				closed:  make(chan struct{}),
			}

			_, err := request.Wait(ctx)
			if !errors.Is(err, ErrPeerDisconnected) {
				t.Fatalf("Wait error = %v, want peer disconnect", err)
			}
		})
	}
}

func TestBoundedExtensionWaitPreservesBufferedReplyOnCancellation(t *testing.T) {
	connCtx, disconnect := context.WithCancelCause(context.Background())
	disconnect(ErrPeerDisconnected)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	request := &BoundedExtensionRequest{
		conn:    &Connection{ctx: connCtx},
		replies: make(chan boundedExtensionReply, 1),
		closed:  make(chan struct{}),
	}
	request.replies <- boundedExtensionReply{
		result:   json.RawMessage("{\"outcome\":\"injected\"}"),
		observed: time.Now(),
	}

	if _, err := request.Wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("first Wait error = %v, want caller cancellation", err)
	}
	if raw, err := request.Wait(context.Background()); err != nil ||
		string(raw) != "{\"outcome\":\"injected\"}" {
		t.Fatalf("buffered reply after cancellation = %s, %v", raw, err)
	}
}

func TestBoundedExtensionLateResponse(t *testing.T) {
	ctx, client, peer, reader := testBoundedRPC(t)
	start := beginBounded(client, ctx, nil, nil)
	id := readRPC(t, reader, "_session/steering")
	result := boundedResult(t, ctx, start)
	if result.err != nil {
		t.Fatal(result.err)
	}
	waitCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := result.request.Wait(waitCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled wait = %v", err)
	}
	// A real peer request can use the same ID in the opposite direction.
	sendRPC(t, peer, `{"id":%s,"jsonrpc":"2.0","method":"_unrecognized"}`, id)
	frame, err := reader.ReadBytes('\n')
	if err != nil {
		t.Fatal(err)
	}
	var response struct {
		ID    json.RawMessage `json:"id"`
		Error *RequestError   `json:"error"`
	}
	if err := json.Unmarshal(frame, &response); err != nil || string(response.ID) != string(id) ||
		response.Error == nil || response.Error.Code != -32601 {
		t.Fatalf("same-ID inbound call did not get its own response: %s (%v)", frame, err)
	}
	sendRPC(t, peer, `{"id":%s "jsonrpc":"2.0","result":{}}`, id)
	_, err = result.request.Wait(ctx)
	requireRemoteOrigin(t, err, false)
	sendRPC(t, peer, boundedResultFrame+" \t\r", id)
	if raw, err := result.request.Wait(ctx); err != nil || string(raw) != `{"outcome":"injected"}` {
		t.Fatalf("late validated result = %s, %v", raw, err)
	}
}

func TestBoundedExtensionResponseDeadline(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(fmt.Sprintf("late=%v", late), func(t *testing.T) {
			ctx, client, peer, reader := testBoundedRPC(t)
			start := beginBounded(client, ctx, nil, nil)
			id := readRPC(t, reader, "_session/steering")
			result := boundedResult(t, ctx, start)
			if result.err != nil {
				t.Fatal(result.err)
			}
			deadline := time.Now()
			sendRPC(t, peer, boundedResultFrame, id)
			if err := peer.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-client.Done():
			case <-ctx.Done():
				t.Fatal("receiver did not drain before disconnect")
			}
			if !late {
				deadline = time.Now()
			}
			wait, cancel := context.WithDeadline(ctx, deadline)
			defer cancel()
			if late {
				if raw, err := result.request.Wait(wait); raw != nil || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("unsuitable late result = %s, %v", raw, err)
				}
				wait = ctx
			}
			if raw, err := result.request.Wait(wait); err != nil || string(raw) != `{"outcome":"injected"}` {
				t.Fatalf("buffered result = %s, %v", raw, err)
			}
		})
	}
}

type uncertainWriter struct{ net.Conn }

func (w uncertainWriter) Write(b []byte) (int, error) {
	n, err := w.Conn.Write(b)
	if err != nil {
		return n, err
	}
	return n, io.ErrUnexpectedEOF
}

func TestBoundedExtensionPreservesCorrelationAfterWriteError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, peer := net.Pipe()
	defer conn.Close()
	defer peer.Close()
	deadline, _ := ctx.Deadline()
	if err := peer.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	client := NewClientSideConnection(nil, uncertainWriter{Conn: conn}, conn, WithBoundedExtensionWrites(time.Time{}))
	start := beginBounded(client, ctx, nil, nil)
	id := readRPC(t, bufio.NewReader(peer), "_session/steering")
	result := boundedResult(t, ctx, start)
	if !errors.Is(result.err, io.ErrUnexpectedEOF) || result.request == nil {
		t.Fatalf("ambiguous write did not retain correlation: %v", result.err)
	}
	sendRPC(t, peer, boundedResultFrame, id)
	if raw, err := result.request.Wait(ctx); err != nil || string(raw) != `{"outcome":"injected"}` {
		t.Fatalf("post-write-error result = %s, %v", raw, err)
	}
}

type observedWriter struct {
	net.Conn
	writes chan struct{}
}

func (w observedWriter) Write(b []byte) (int, error) {
	w.writes <- struct{}{}
	return w.Conn.Write(b)
}

type admissionContext struct {
	context.Context
	observed chan struct{}
	once     sync.Once
}

func (c *admissionContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.observed) })
	return c.Context.Done()
}

func TestBoundedExtensionWriterAdmission(t *testing.T) {
	for _, ownerReplaced := range []bool{false, true} {
		name := "deadline while another frame owns the writer"
		if ownerReplaced {
			name = "owner changes while another frame owns the writer"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			conn, peer := net.Pipe()
			defer conn.Close()
			defer peer.Close()
			reader := bufio.NewReader(peer)
			deadline, _ := ctx.Deadline()
			if err := peer.SetDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			w := observedWriter{Conn: conn, writes: make(chan struct{}, 4)}
			client := NewClientSideConnection(nil, w, conn, WithBoundedExtensionWrites(time.Time{}))
			legacy := make(chan error, 1)
			go func() { legacy <- client.NotifyExtension(ctx, "_hold", nil) }()
			select {
			case <-w.writes:
			case <-ctx.Done():
				t.Fatal("ordinary notification never started writing")
			}

			ownerLost := errors.New("owner replaced")
			owner := make(chan struct{})
			checked := make(chan struct{}, 1)
			before := func(context.Context) (func(), error) {
				checked <- struct{}{}
				select {
				case <-owner:
					return nil, ownerLost
				default:
					return nil, nil
				}
			}
			requestCtx := ctx
			if !ownerReplaced {
				short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
				defer cancel()
				requestCtx = short
			}
			admission := &admissionContext{Context: requestCtx, observed: make(chan struct{})}
			start := beginBounded(client, admission, before, nil)
			guard, stop := context.WithTimeout(ctx, time.Second)
			defer stop()
			select {
			case <-admission.observed:
			case <-guard.Done():
				t.Fatal("request did not wait for the writer with its context")
			}
			select {
			case <-checked:
				t.Fatal("owner checked before writer admission")
			default:
			}
			if ownerReplaced {
				close(owner)
				readRPC(t, reader, "_hold")
				checkNotSent(t, boundedResult(t, ctx, start).err, ownerLost)
				select {
				case <-checked:
				default:
					t.Fatal("owner was not checked at admission")
				}
			} else {
				checkNotSent(t, boundedResult(t, guard, start).err, context.DeadlineExceeded)
				select {
				case <-checked:
					t.Fatal("expired request reached the owner check")
				default:
				}
				readRPC(t, reader, "_hold")
			}
			if err := <-legacy; err != nil {
				t.Fatal(err)
			}
			go func() { legacy <- client.NotifyExtension(ctx, "_next", nil) }()
			readRPC(t, reader, "_next")
			if err := <-legacy; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func checkNotSent(t *testing.T, err, cause error) {
	t.Helper()
	var notSent *RequestNotSentError
	if !errors.As(err, &notSent) || !errors.Is(err, cause) {
		t.Fatalf("request start error = %v, want proven unsent with cause %v", err, cause)
	}
}

func TestBoundedExtensionRechecksAfterOwnerCheck(t *testing.T) {
	ctx, client, _, reader := testBoundedRPC(t)
	startCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	released := make(chan struct{})
	start := beginBounded(client, startCtx, func(context.Context) (func(), error) {
		cancel()
		return func() { close(released) }, nil
	}, nil)
	checkNotSent(t, boundedResult(t, ctx, start).err, context.Canceled)
	select {
	case <-released:
	default:
		t.Fatal("canceled admission did not release its owner guard")
	}
	next := make(chan error, 1)
	go func() { next <- client.NotifyExtension(ctx, "_next", nil) }()
	readRPC(t, reader, "_next")
	if err := <-next; err != nil {
		t.Fatal(err)
	}
}

func TestBoundedExtensionDrainsNotificationsAfterCanceledAdmission(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	reader, peer := net.Pipe()
	defer reader.Close()
	defer peer.Close()
	deadline, _ := ctx.Deadline()
	if err := peer.SetWriteDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	handled := make(chan struct{}, 2)
	release := make(chan struct{})
	conn := NewConnection(func(context.Context, string, json.RawMessage) (any, *RequestError) {
		handled <- struct{}{}
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil, nil
	}, io.Discard, reader, WithMaxQueuedNotificationBytes(2))
	const notification = `{"jsonrpc":"2.0","method":"_update","params":{}}`
	sendRPC(t, peer, notification)
	select {
	case <-handled:
	case <-ctx.Done():
		t.Fatal("notification handler did not start")
	}
	// Drive the byte-budget cancellation path independently of the earlier
	// broken-writer check in the receive loop.
	conn.cancel(io.ErrShortWrite)
	sendRPC(t, peer, notification)
	close(release)
	select {
	case <-conn.NotificationsDone():
	case <-ctx.Done():
		t.Fatal("notification worker did not drain after canceled admission")
	}
	select {
	case <-handled:
		t.Fatal("notification was admitted after cancellation")
	default:
	}
}

func TestBoundedExtensionPartialWrite(t *testing.T) {
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second)
	defer stop()
	peer, stdin, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	defer stdin.Close()
	stdout, out := io.Pipe()
	defer stdout.Close()
	defer out.Close()
	client := NewClientSideConnection(nil, stdin, stdout, WithBoundedExtensionWrites(time.Time{}))
	if !client.SupportsBoundedExtensionRequests(ctx) {
		if runtime.GOOS == "linux" {
			t.Fatal("Linux stdio pipe did not support write deadlines")
		}
		_, err := client.BeginBoundedExtension(ctx, "_session/steering", nil, nil)
		checkNotSent(t, err, ErrBoundedWriteUnsupported)
		return
	}
	readDeadline, _ := ctx.Deadline()
	if err := peer.SetReadDeadline(readDeadline); err != nil {
		t.Fatal(err)
	}
	deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	released := make(chan struct{})
	start := beginBounded(client, deadline, func(context.Context) (func(), error) {
		return func() { close(released) }, nil
	}, strings.Repeat("x", 256<<10))
	var prefix [1]byte
	if _, err := peer.Read(prefix[:]); err != nil || prefix[0] != '{' {
		t.Fatalf("frame did not start: %q, %v", prefix, err)
	}
	select {
	case <-released:
		t.Fatal("owner guard was released while frame was blocked")
	default:
	}
	var notSent *RequestNotSentError
	if result := boundedResult(t, ctx, start); !errors.Is(result.err, os.ErrDeadlineExceeded) || errors.As(result.err, &notSent) {
		t.Fatalf("partial write must be ambiguous: %v", result.err)
	}
	select {
	case <-released:
	default:
		t.Fatal("owner guard still held after the write ended")
	}
	select {
	case <-client.Done():
	default:
		t.Fatal("partial frame did not invalidate the connection")
	}
	if _, err := client.CallExtension(ctx, "_next", unexpectedBoundedParams{}); !errors.Is(err, ErrPeerDisconnected) {
		t.Fatalf("ordinary extension after partial write: %v, want peer disconnect", err)
	}
	if err := client.conn.SendRequestNoResult(ctx, "_next", unexpectedBoundedParams{}); !errors.Is(err, ErrPeerDisconnected) {
		t.Fatalf("no-result request after partial write: %v, want peer disconnect", err)
	}
	if err := client.NotifyExtension(deadline, "_next", nil); !errors.Is(err, ErrPeerDisconnected) {
		t.Fatalf("ordinary notification after partial write: %v, want peer disconnect", err)
	}
}

type unexpectedBoundedParams struct{}

func (unexpectedBoundedParams) MarshalJSON() ([]byte, error) {
	panic("parameters must not be encoded for a rejected request")
}

func TestBoundedExtensionPreflightBeforeEncoding(t *testing.T) {
	ctx, client, _, _ := testBoundedRPC(t)
	expired, cancel := context.WithDeadline(ctx, time.Unix(1, 0))
	defer cancel()
	r, err := client.BeginBoundedExtension(expired, "_steer", unexpectedBoundedParams{}, nil)
	checkNotSent(t, err, context.DeadlineExceeded)
	if r != nil {
		t.Fatal("expired request returned a handle")
	}

	r, err = client.BeginBoundedExtension(context.Background(), "_steer", unexpectedBoundedParams{}, nil)
	var unsent *RequestNotSentError
	if r != nil || !errors.As(err, &unsent) {
		t.Fatalf("request without deadline = %v, %v; want no handle and an unsent error", r, err)
	}

	reader, writer := io.Pipe()
	defer reader.Close()
	defer writer.Close()
	unsupported := NewClientSideConnection(nil, io.Discard, reader, WithBoundedExtensionWrites(time.Time{}))
	r, err = unsupported.BeginBoundedExtension(ctx, "_steer", unexpectedBoundedParams{}, nil)
	checkNotSent(t, err, ErrBoundedWriteUnsupported)
	if r != nil {
		t.Fatal("unsupported writer returned a handle")
	}
}
