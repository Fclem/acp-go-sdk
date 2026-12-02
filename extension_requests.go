package acp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"
)

// BoundedExtensionRequest tracks the response to an extension request. The
// caller must Close it when it no longer needs a response.
type BoundedExtensionRequest struct {
	conn            *Connection
	id              string
	replies         chan boundedExtensionReply
	closed          chan struct{}
	once            sync.Once
	replyMu         sync.Mutex
	lateReply       boundedExtensionReply // waiter only
	invalidReported bool                  // receive goroutine only
}

// RequestNotSentError describes a pre-write failure. For BeginBoundedExtension,
// only a nil handle together with this error type proves no write was attempted.
// Errors from a writer can themselves wrap this type from another operation.
type RequestNotSentError struct{ cause error }

func (e *RequestNotSentError) Error() string { return "request not sent: " + e.cause.Error() }
func (e *RequestNotSentError) Unwrap() error { return e.cause }

// ErrBoundedWriteUnsupported indicates that bounded writes are unavailable
// for the configured transport or were not enabled.
var ErrBoundedWriteUnsupported = errors.New("bounded extension writes are disabled or unsupported")

type writeDeadlineSetter interface {
	SetWriteDeadline(time.Time) error
}

func writeDeadlineUnsupported(err error) bool {
	return errors.Is(err, os.ErrNoDeadline) || errors.Is(err, errors.ErrUnsupported)
}

// WithBoundedExtensionWrites gives the connection control of its writer's
// deadline for bounded extension requests. baseline must be the writer's
// existing deadline, or zero if none. The connection uses the earlier of the
// baseline and request deadlines, and restores the baseline before other
// writes can proceed. The caller must not change the writer deadline after
// opting in. Without this option, the connection leaves the deadline alone.
// A writer that cannot set deadlines should report os.ErrNoDeadline or
// errors.ErrUnsupported without changing its deadline.
//
// The write deadline must bound the entire synchronous Write, including work
// done by wrappers, and must not affect read-side protocol work. Direct
// *tls.Conn writers do not support bounded writes, even after handshake.
// Wrappers around TLS are not detected: do not opt in if they pass a temporary
// write deadline through to the TLS stream.
func WithBoundedExtensionWrites(baseline time.Time) ConnectionOption {
	return func(o *connectionOptions) {
		o.boundedWriteBaseline = &baseline
	}
}

// SupportsBoundedExtensionRequests reports whether WithBoundedExtensionWrites
// is enabled and a finite write deadline can be set and the baseline restored.
// Call during initialization, before advertising bounded delivery.
// The probe checks the setter, not whether a wrapper's Write honors it.
// If the baseline cannot be restored, Done closes.
func (c *ClientSideConnection) SupportsBoundedExtensionRequests(ctx context.Context) bool {
	w, ok := c.conn.w.(writeDeadlineSetter)
	baseline := c.conn.boundedWriteBaseline
	if !ok || baseline == nil || c.conn.acquireWriter(ctx) != nil {
		return false
	}
	defer func() { <-c.conn.writeGate }()
	probeDeadline := time.Now()
	if !baseline.IsZero() && baseline.Before(probeDeadline) {
		probeDeadline = *baseline
	}
	setupErr := w.SetWriteDeadline(probeDeadline)
	restoreErr := c.conn.restoreWriteDeadline(w, *baseline, setupErr)
	return setupErr == nil && restoreErr == nil
}

// restoreWriteDeadline runs with the writer gate held.
func (c *Connection) restoreWriteDeadline(w writeDeadlineSetter, baseline time.Time, setupErr error) error {
	err := w.SetWriteDeadline(baseline)
	// A writer that rejected both operations as unsupported has no deadline
	// state to restore. Other errors may leave it changed.
	if err == nil || (writeDeadlineUnsupported(setupErr) && writeDeadlineUnsupported(err)) {
		return nil
	}
	c.invalidateWriter(err)
	return err
}

func (c *Connection) acquireWriter(ctx context.Context) error {
	select {
	case c.writeGate <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-c.writeGate
			return err
		}
		if c.ctx.Err() != nil {
			<-c.writeGate
			return ErrPeerDisconnected
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-c.Done():
		return ErrPeerDisconnected
	}
}

// BeginBoundedExtension writes an underscore-prefixed request and returns its
// strictly validated response handle. ctx must have a deadline and the
// connection must opt into WithBoundedExtensionWrites. beforeWrite runs after
// writer admission and may acquire an owner guard and return its
// release function. It must honor ctx and must not call back into the
// connection. The guard is released before this method returns.
// Parameters are encoded synchronously before admission; cancellation cannot
// interrupt a custom JSON marshaler once it has started.
// A nil handle and an error matching *RequestNotSentError prove that this
// request did not reach Write. Any non-nil handle means Write was attempted:
// do not replay based on the returned error, even if it wraps that type.
// The caller must Close any non-nil handle when it is no longer needed,
// including when this method returns an error.
//
// The connection borrows its streams. Done closes if a partial write
// invalidates framing or the writer's deadline state cannot be restored.
// The owner remains responsible for closing the streams.
func (c *ClientSideConnection) BeginBoundedExtension(ctx context.Context, method string, params any, beforeWrite func(context.Context) (release func(), err error)) (*BoundedExtensionRequest, error) {
	if err := validateExtensionMethodName(method); err != nil {
		return nil, &RequestNotSentError{err}
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return nil, &RequestNotSentError{errors.New("bounded extension requires a context deadline")}
	}
	w, ok := c.conn.w.(writeDeadlineSetter)
	if !ok || c.conn.boundedWriteBaseline == nil {
		return nil, &RequestNotSentError{ErrBoundedWriteUnsupported}
	}
	if err := c.conn.checkWriteAdmission(ctx, deadline); err != nil {
		return nil, &RequestNotSentError{err}
	}
	msg, id, err := c.conn.prepareRequest(method, params)
	if err != nil {
		return nil, &RequestNotSentError{err}
	}
	frame, err := json.Marshal(msg)
	if err != nil {
		return nil, &RequestNotSentError{err}
	}
	frame = append(frame, '\n')
	r := &BoundedExtensionRequest{
		conn: c.conn, id: id, replies: make(chan boundedExtensionReply, 2), closed: make(chan struct{}),
	}
	started, err := c.conn.writeBoundedExtension(ctx, w, deadline, frame, r, beforeWrite)
	if !started {
		r.Close()
		return nil, err
	}
	return r, err
}

func (c *Connection) writeBoundedExtension(ctx context.Context, w writeDeadlineSetter, deadline time.Time, frame []byte, r *BoundedExtensionRequest, beforeWrite func(context.Context) (func(), error)) (started bool, err error) {
	baseline := c.boundedWriteBaseline
	if err := c.acquireWriter(ctx); err != nil {
		return false, &RequestNotSentError{err}
	}
	defer func() { <-c.writeGate }()

	writeDeadline := deadline
	if !baseline.IsZero() && baseline.Before(deadline) {
		writeDeadline = *baseline
	}
	setupErr := w.SetWriteDeadline(writeDeadline)
	defer func() {
		if restoreErr := c.restoreWriteDeadline(w, *baseline, setupErr); err == nil {
			err = restoreErr
		}
	}()
	if setupErr != nil {
		if writeDeadlineUnsupported(setupErr) {
			return false, &RequestNotSentError{fmt.Errorf("%w: %w", ErrBoundedWriteUnsupported, setupErr)}
		}
		return false, &RequestNotSentError{setupErr}
	}
	if err := c.checkWriteAdmission(ctx, deadline); err != nil {
		return false, &RequestNotSentError{err}
	}
	if beforeWrite != nil {
		release, err := beforeWrite(ctx)
		if release != nil {
			defer release()
		}
		if err != nil {
			return false, &RequestNotSentError{err}
		}
	}

	c.mu.Lock()
	if c.pendingBounded == nil {
		c.pendingBounded = make(map[string]*BoundedExtensionRequest)
	}
	c.pendingBounded[r.id] = r
	c.hasPendingBounded.Store(true)
	c.mu.Unlock()
	if err := c.checkWriteAdmission(ctx, deadline); err != nil {
		return false, &RequestNotSentError{err}
	}

	return true, c.writeFrame(frame)
}

func (c *Connection) checkWriteAdmission(ctx context.Context, deadline time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	if c.ctx.Err() != nil {
		return ErrPeerDisconnected
	}
	return nil
}

// invalidateWriter runs with the writer gate held.
func (c *Connection) invalidateWriter(err error) {
	if !c.writeBroken.Load() {
		c.writeFailure = err
		c.writeBroken.Store(true)
		c.cancel(err)
	}
}

// Wait observes a correlated response without a notification delivery barrier.
// WithMaxQueuedNotificationBytes can still pause the shared receiver before it
// reads the reply. A notification handler must not wait for that receiver to
// advance while the handler itself is holding up byte admission.
//
// Timing out does not send cancellation or retire the request: the owner can
// call Wait again for a late reply. Use one waiter at a time.
// A response validated before the wait's deadline can be read after it.
// The first malformed reply that the receiver can correlate yields a local
// RequestError without retiring the request. Further malformed replies are
// ignored. Syntax errors can prevent ID discovery.
// The first valid envelope ends correlation.
func (r *BoundedExtensionRequest) Wait(ctx context.Context) (json.RawMessage, error) {
	select {
	case <-r.closed:
		return nil, context.Canceled
	default:
	}
	if !r.lateReply.observed.IsZero() {
		return r.takeReply(ctx, r.lateReply, true)
	}
	if ctx.Err() == context.Canceled {
		return r.drainReply(ctx, context.Canceled)
	}
	select {
	case <-r.closed:
		return nil, context.Canceled
	case resp, ok := <-r.replies:
		return r.takeReply(ctx, resp, ok)
	case <-ctx.Done():
		return r.drainReply(ctx, ctx.Err())
	case <-r.conn.Done():
		return r.drainReply(ctx, ErrPeerDisconnected)
	}
}

func (r *BoundedExtensionRequest) drainReply(ctx context.Context, wakeErr error) (json.RawMessage, error) {
	r.replyMu.Lock()
	defer r.replyMu.Unlock()
	select {
	case resp, ok := <-r.replies:
		if !ok {
			return nil, io.EOF
		}
		return r.takeReply(ctx, resp, ok)
	default:
	}
	select {
	case <-r.conn.Done():
		return nil, ErrPeerDisconnected
	default:
	}
	return nil, wakeErr
}

func (r *BoundedExtensionRequest) takeReply(ctx context.Context, reply boundedExtensionReply, ok bool) (json.RawMessage, error) {
	if !ok {
		return nil, io.EOF
	}
	if ctx.Err() == context.Canceled {
		r.lateReply = reply
		return nil, context.Canceled
	}
	if deadline, bounded := ctx.Deadline(); bounded && !reply.observed.Before(deadline) {
		r.lateReply = reply
		return nil, context.DeadlineExceeded
	}
	r.lateReply = boundedExtensionReply{}
	if reply.err != nil {
		return nil, reply.err
	}
	return reply.result, nil
}

// Close retires the correlation and wakes a waiter. It does not cancel remote
// work. It is safe to call more than once or concurrently with Wait.
func (r *BoundedExtensionRequest) Close() {
	r.once.Do(func() {
		close(r.closed)
		r.retireResponse()
	})
}

func (r *BoundedExtensionRequest) retireResponse() bool {
	c := r.conn
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pendingBounded[r.id] != r {
		return false
	}
	delete(c.pendingBounded, r.id)
	if len(c.pendingBounded) == 0 {
		c.hasPendingBounded.Store(false)
	}
	return true
}
