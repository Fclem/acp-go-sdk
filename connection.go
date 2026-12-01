package acp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	notificationQueueDrainTimeout = 5 * time.Second
	defaultMaxQueuedNotifications = 1024
	initialReadBufferSize         = 1024 * 1024
	maxJSONRPCLineBytes           = 64 * 1024 * 1024
)

// ErrNotificationQueueOverflow is the cancellation cause used when the inbound
// notification queue reaches its configured per-connection capacity.
var ErrNotificationQueueOverflow = errors.New("notification queue overflow")

var errNotificationQueueOverflow = ErrNotificationQueueOverflow

type connectionOptions struct {
	maxQueuedNotifications        int
	maxQueuedNotificationBytes    int64
	allowedExtensionNotifications map[string]struct{}
	strictResponses               bool
	boundedWriteBaseline          *time.Time
}

// ConnectionOption configures a Connection.
type ConnectionOption func(*connectionOptions)

// WithMaxQueuedNotifications sets the per-connection capacity of the inbound
// notification queue. Values less than or equal to zero use the default.
//
// This bounds inbound notification buffering only; outbound notifications and
// requests are unaffected.
func WithMaxQueuedNotifications(n int) ConnectionOption {
	return func(o *connectionOptions) {
		o.maxQueuedNotifications = n
	}
}

// WithStrictResponses validates response envelopes and preserves numbers in
// error data as json.Number. Invalid responses produce a local RequestError.
// Inbound error logs omit peer data.
func WithStrictResponses() ConnectionOption {
	return func(o *connectionOptions) { o.strictResponses = true }
}

// WithMaxQueuedNotificationBytes bounds the encoded params bytes of inbound
// notifications that are queued but not yet handled. When the budget is
// reached, the receive loop stops reading from the peer until earlier
// notifications finish. One notification larger than the budget is admitted
// when nothing else is charged.
//
// Values less than or equal to zero keep the unbounded-by-bytes behavior.
// This bound is independent of WithMaxQueuedNotifications and does not change
// the count-overflow fail-fast path.
func WithMaxQueuedNotificationBytes(n int64) ConnectionOption {
	return func(o *connectionOptions) {
		o.maxQueuedNotificationBytes = n
	}
}

// WithAllowedExtensionNotifications opts a client-side connection into receiving
// exact inbound notification method names outside the underscore extension
// namespace. Names are matched exactly; no prefix or wildcard matching applies.
//
// The option only affects agent-to-client notifications. Default unknown
// notification handling, request routing, and outbound extension validation
// remain unchanged.
func WithAllowedExtensionNotifications(methods ...string) ConnectionOption {
	return func(o *connectionOptions) {
		if len(methods) == 0 {
			return
		}
		if o.allowedExtensionNotifications == nil {
			o.allowedExtensionNotifications = make(map[string]struct{}, len(methods))
		}
		for _, method := range methods {
			if method == "" {
				continue
			}
			o.allowedExtensionNotifications[method] = struct{}{}
		}
	}
}

func newConnectionOptions(opts ...ConnectionOption) connectionOptions {
	options := connectionOptions{maxQueuedNotifications: defaultMaxQueuedNotifications}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	if options.maxQueuedNotifications <= 0 {
		options.maxQueuedNotifications = defaultMaxQueuedNotifications
	}
	if options.maxQueuedNotificationBytes < 0 {
		options.maxQueuedNotificationBytes = 0
	}
	return options
}

type anyMessage struct {
	JSONRPC string           `json:"jsonrpc"`
	ID      *json.RawMessage `json:"id,omitempty"`
	Method  string           `json:"method,omitempty"`
	Params  json.RawMessage  `json:"params,omitempty"`
	Result  json.RawMessage  `json:"result,omitempty"`
	Error   *RequestError    `json:"error,omitempty"`

	invalidResponse bool
}

func (m *anyMessage) unmarshalStrict(data []byte) error {
	wire := struct {
		*anyMessage
		Error json.RawMessage `json:"error"`
	}{anyMessage: m}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	if m.ID == nil || m.Method != "" {
		return nil
	}
	if m.JSONRPC != "2.0" || (m.Result == nil) == (wire.Error == nil) {
		m.invalidResponse = true
		m.Error = NewInternalError(map[string]any{"error": "invalid JSON-RPC response envelope"})
		return nil
	}
	if wire.Error != nil {
		var result struct {
			Code    *int    `json:"code"`
			Message *string `json:"message"`
			Data    any     `json:"data"`
		}
		if err := decodeOpaqueJSONField(wire.Error, &result); err != nil || result.Code == nil || result.Message == nil {
			m.invalidResponse = true
			m.Error = NewInternalError(map[string]any{"error": "invalid JSON-RPC error object"})
			return nil
		}
		m.Error = &RequestError{Code: *result.Code, Message: *result.Message, Data: result.Data}
	}
	return nil
}

type queuedNotification struct {
	seq   uint64
	bytes int64
	msg   *anyMessage
}

type responseEnvelope struct {
	msg                   anyMessage
	notificationWatermark uint64
}

type pendingResponse struct {
	ch chan responseEnvelope
}

type cancelRequestParams struct {
	RequestID json.RawMessage `json:"requestId"`
}

type MethodHandler func(ctx context.Context, method string, params json.RawMessage) (any, *RequestError)

type inboundRequestContextKey struct{}

func withInboundRequestContext(ctx context.Context, isRequest bool) context.Context {
	return context.WithValue(ctx, inboundRequestContextKey{}, isRequest)
}

// IsInboundRequest reports whether the transport passed this context to the
// handler of an inbound JSON-RPC request.
func IsInboundRequest(ctx context.Context) bool {
	isRequest, _ := ctx.Value(inboundRequestContextKey{}).(bool)
	return isRequest
}

type inboundMessageBytesContextKey struct{}

func withInboundMessageBytes(ctx context.Context, size int) context.Context {
	return context.WithValue(ctx, inboundMessageBytesContextKey{}, size)
}

// InboundMessageBytes reports the encoded params size, in bytes, of the inbound
// message whose handler received ctx. It returns zero for contexts the
// transport did not create.
//
// Handlers that hold a message after the handler returns can use this value to
// bound their own queues with the same measure as
// WithMaxQueuedNotificationBytes.
func InboundMessageBytes(ctx context.Context) int {
	size, _ := ctx.Value(inboundMessageBytesContextKey{}).(int)
	return size
}

// Connection is a simple JSON-RPC 2.0 connection over line-delimited JSON.
type Connection struct {
	w       io.Writer
	r       io.Reader
	handler MethodHandler

	strictResponses      bool
	boundedWriteBaseline *time.Time

	mu                   sync.Mutex
	writeGate            chan struct{}
	writeBroken          atomic.Bool
	writeFailure         error // immutable once writeBroken is published
	nextID               atomic.Uint64
	pending              map[string]*pendingResponse
	pendingBounded       map[string]*BoundedExtensionRequest
	hasPendingBounded    atomic.Bool
	inflight             map[string]context.CancelCauseFunc
	pendingCancelRequest []string
	cancelRequestSignal  chan struct{}

	// ctx/cancel govern connection lifetime and are used for Done() and for canceling
	// callers waiting on responses when the peer disconnects.
	ctx    context.Context
	cancel context.CancelCauseFunc

	// inboundCtx/inboundCancel are used when invoking the inbound MethodHandler.
	// This ctx is intentionally kept alive long enough to process notifications
	// that were successfully received and queued just before a peer disconnect.
	// Otherwise, handlers that respect context cancellation may drop end-of-connection
	// messages that we already read off the wire.
	inboundCtx    context.Context
	inboundCancel context.CancelCauseFunc

	logger *slog.Logger

	notifyMu sync.Mutex
	// notifyCond coordinates response-scoped waits for sequential notification processing.
	notifyCond *sync.Cond
	// invariant: completedNotificationSeq <= lastEnqueuedNotificationSeq.
	lastEnqueuedNotificationSeq uint64
	completedNotificationSeq    uint64

	// notificationQueue serializes notification processing to maintain order.
	// It is bounded to keep memory usage predictable.
	maxQueuedNotifications int
	notificationQueue      chan queuedNotification
	notificationsDone      chan struct{}

	// maxQueuedNotificationBytes bounds queuedNotificationBytes, the sum of the
	// encoded params sizes of notifications accepted by receive but not yet
	// handled. Zero disables the byte bound. receive pauses at the bound so the
	// peer's pipe applies backpressure instead of the heap absorbing it.
	maxQueuedNotificationBytes int64
	queuedNotificationBytes    int64
}

func NewConnection(handler MethodHandler, peerInput io.Writer, peerOutput io.Reader, opts ...ConnectionOption) *Connection {
	return newConnection(handler, peerInput, peerOutput, newConnectionOptions(opts...))
}

func newConnection(handler MethodHandler, peerInput io.Writer, peerOutput io.Reader, options connectionOptions) *Connection {
	ctx, cancel := context.WithCancelCause(context.Background())
	inboundCtx, inboundCancel := context.WithCancelCause(context.Background())
	c := &Connection{
		w:                      peerInput,
		r:                      peerOutput,
		handler:                handler,
		strictResponses:        options.strictResponses,
		boundedWriteBaseline:   options.boundedWriteBaseline,
		writeGate:              make(chan struct{}, 1),
		pending:                make(map[string]*pendingResponse),
		inflight:               make(map[string]context.CancelCauseFunc),
		cancelRequestSignal:    make(chan struct{}, 1),
		ctx:                    ctx,
		cancel:                 cancel,
		inboundCtx:             inboundCtx,
		inboundCancel:          inboundCancel,
		maxQueuedNotifications: options.maxQueuedNotifications,
		notificationQueue:      make(chan queuedNotification, options.maxQueuedNotifications),
		notificationsDone:      make(chan struct{}),

		maxQueuedNotificationBytes: options.maxQueuedNotificationBytes,
	}
	c.notifyCond = sync.NewCond(&c.notifyMu)
	go func() {
		<-c.ctx.Done()
		c.notifyMu.Lock()
		c.notifyCond.Broadcast()
		c.notifyMu.Unlock()
	}()
	go c.sendCancelRequests()
	go c.receive()
	go c.processNotifications()
	return c
}

// SetLogger installs a logger used for internal connection diagnostics.
// If unset, logs are written via the default logger.
func (c *Connection) SetLogger(l *slog.Logger) { c.logger = l }

func (c *Connection) loggerOrDefault() *slog.Logger {
	if c.logger != nil {
		return c.logger
	}
	return slog.Default()
}

func (c *Connection) logInboundError(message string, err error, field string, payload []byte) {
	logger := c.loggerOrDefault()
	if c.strictResponses {
		logger.Error(message)
		return
	}
	var details []slog.Attr
	if err != nil {
		details = append(details, slog.Any("err", err))
	}
	if field != "" {
		details = append(details, slog.String(field, string(payload)))
	}
	logger.LogAttrs(context.Background(), slog.LevelError, message, details...)
}

const (
	maxCanonicalJSONRPCIDKeyLen   = 4096
	maxCanonicalJSONRPCIDAbsExp10 = 4096
	maxPendingCancelRequests      = 1024
)

var (
	errInvalidJSONRPCNumericID  = errors.New("invalid json-rpc numeric id")
	errJSONRPCNumericIDTooLarge = errors.New("json-rpc numeric id too large")
)

func canonicalJSONRPCIDKey(raw json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", errors.New("empty json-rpc id")
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var id any
	if err := dec.Decode(&id); err != nil {
		return "", err
	}

	// Ensure the id contains a single JSON value.
	var trailing any
	if err := dec.Decode(&trailing); err == nil {
		return "", errors.New("invalid json-rpc id: trailing data")
	} else if !errors.Is(err, io.EOF) {
		return "", err
	}

	switch v := id.(type) {
	case nil:
		return "null", nil
	case string:
		canon, err := json.Marshal(v)
		if err != nil {
			return "", err
		}
		return string(canon), nil
	case json.Number:
		return canonicalJSONRPCNumericIDKey(v)
	default:
		return "", errors.New("json-rpc id must be string, number, or null")
	}
}

func canonicalJSONRPCNumericIDKey(v json.Number) (string, error) {
	raw := strings.TrimSpace(v.String())
	if raw == "" {
		return "", errInvalidJSONRPCNumericID
	}

	negative, digits, exp10, err := parseJSONRPCNumericID(raw)
	if err != nil {
		return "", err
	}

	return formatCanonicalJSONRPCNumericID(negative, digits, exp10)
}

func parseJSONRPCNumericID(raw string) (negative bool, digits string, exp10 int, err error) {
	i := 0
	if raw[i] == '-' {
		negative = true
		i++
		if i >= len(raw) {
			return false, "", 0, errInvalidJSONRPCNumericID
		}
	}

	intStart := i
	switch {
	case raw[i] == '0':
		i++
		if i < len(raw) && isASCIIDigit(raw[i]) {
			return false, "", 0, errInvalidJSONRPCNumericID
		}
	case raw[i] >= '1' && raw[i] <= '9':
		for i < len(raw) && isASCIIDigit(raw[i]) {
			i++
		}
	default:
		return false, "", 0, errInvalidJSONRPCNumericID
	}
	intDigits := raw[intStart:i]

	fracDigits := ""
	if i < len(raw) && raw[i] == '.' {
		i++
		fracStart := i
		for i < len(raw) && isASCIIDigit(raw[i]) {
			i++
		}
		if fracStart == i {
			return false, "", 0, errInvalidJSONRPCNumericID
		}
		fracDigits = raw[fracStart:i]
	}

	exponent := 0
	if i < len(raw) && (raw[i] == 'e' || raw[i] == 'E') {
		i++
		if i >= len(raw) {
			return false, "", 0, errInvalidJSONRPCNumericID
		}

		exponentSign := 1
		if raw[i] == '+' || raw[i] == '-' {
			if raw[i] == '-' {
				exponentSign = -1
			}
			i++
			if i >= len(raw) {
				return false, "", 0, errInvalidJSONRPCNumericID
			}
		}

		exponentStart := i
		for i < len(raw) && isASCIIDigit(raw[i]) {
			i++
		}
		if exponentStart == i {
			return false, "", 0, errInvalidJSONRPCNumericID
		}

		exponentMagnitude, parseErr := parseBoundedInt(raw[exponentStart:i], maxCanonicalJSONRPCIDAbsExp10)
		if parseErr != nil {
			return false, "", 0, parseErr
		}
		exponent = exponentSign * exponentMagnitude
	}

	if i != len(raw) {
		return false, "", 0, errInvalidJSONRPCNumericID
	}

	digits = strings.TrimLeft(intDigits+fracDigits, "0")
	if digits == "" {
		return false, "", 0, nil
	}
	if len(digits) > maxCanonicalJSONRPCIDKeyLen {
		return false, "", 0, errJSONRPCNumericIDTooLarge
	}

	exp10 = exponent - len(fracDigits)
	return negative, digits, exp10, nil
}

func parseBoundedInt(raw string, max int) (int, error) {
	if raw == "" {
		return 0, errInvalidJSONRPCNumericID
	}

	value := 0
	for i := 0; i < len(raw); i++ {
		if !isASCIIDigit(raw[i]) {
			return 0, errInvalidJSONRPCNumericID
		}
		digit := int(raw[i] - '0')
		if value > (max-digit)/10 {
			return 0, errJSONRPCNumericIDTooLarge
		}
		value = value*10 + digit
	}
	return value, nil
}

func isASCIIDigit(ch byte) bool {
	return ch >= '0' && ch <= '9'
}

func formatCanonicalJSONRPCNumericID(negative bool, digits string, exp10 int) (string, error) {
	for len(digits) > 0 && digits[len(digits)-1] == '0' {
		digits = digits[:len(digits)-1]
		exp10++
	}

	if digits == "" {
		return "0", nil
	}

	sign := ""
	if negative {
		sign = "-"
	}

	if exp10 >= 0 {
		if exp10 > maxCanonicalJSONRPCIDKeyLen-len(digits) {
			return "", errJSONRPCNumericIDTooLarge
		}
		result := digits + strings.Repeat("0", exp10)
		if sign != "" {
			result = sign + result
		}
		if len(result) > maxCanonicalJSONRPCIDKeyLen+len(sign) {
			return "", errJSONRPCNumericIDTooLarge
		}
		return result, nil
	}

	scale := -exp10
	if scale > maxCanonicalJSONRPCIDKeyLen {
		return "", errJSONRPCNumericIDTooLarge
	}

	if len(digits) > scale {
		intPart := digits[:len(digits)-scale]
		fracPart := digits[len(digits)-scale:]
		if len(intPart)+1+len(fracPart) > maxCanonicalJSONRPCIDKeyLen {
			return "", errJSONRPCNumericIDTooLarge
		}
		result := intPart + "." + fracPart
		if sign != "" {
			result = sign + result
		}
		return result, nil
	}

	leadingZeros := scale - len(digits)
	if leadingZeros > maxCanonicalJSONRPCIDKeyLen-len(digits)-2 {
		return "", errJSONRPCNumericIDTooLarge
	}
	result := "0." + strings.Repeat("0", leadingZeros) + digits
	if sign != "" {
		result = sign + result
	}
	return result, nil
}

func (c *Connection) receive() {
	reader := bufio.NewReaderSize(c.r, initialReadBufferSize)

	for {
		line, err := readJSONRPCLine(reader, maxJSONRPCLineBytes)
		if c.writeBroken.Load() {
			c.shutdownReceive(c.writeFailure)
			return
		}
		if err != nil {
			cause := errors.New("peer connection closed")
			if !errors.Is(err, io.EOF) {
				cause = err
			}
			c.shutdownReceive(cause)
			return
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}

		var msg anyMessage
		if c.strictResponses {
			err = msg.unmarshalStrict(line)
		} else {
			err = json.Unmarshal(line, &msg)
		}
		if c.hasPendingBounded.Load() && c.handleBoundedResponse(msg.Method, line) {
			continue
		}
		if msg.ID != nil && msg.Method == "" && err == nil {
			c.handleResponse(&msg)
			continue
		}
		if err != nil {
			c.logInboundError("failed to parse incoming message", err, "raw", line)
			continue
		}

		// Handle $/cancel_request notifications synchronously so cancellations take effect
		// immediately and do not participate in notification ordering.
		if msg.ID == nil && msg.Method == "$/cancel_request" {
			c.handleCancelRequest(&msg)
			continue
		}

		switch {
		case msg.Method != "":
			if msg.ID != nil {
				idKey, err := canonicalJSONRPCIDKey(*msg.ID)
				if err != nil {
					c.logInboundError("failed to canonicalize inbound request id", err, "id", *msg.ID)
					idKey = string(*msg.ID)
				}
				reqCtx, cancel := context.WithCancelCause(c.ctx)

				c.mu.Lock()
				c.inflight[idKey] = cancel
				c.mu.Unlock()

				m := msg
				go func(m *anyMessage, idKey string, reqCtx context.Context, cancel context.CancelCauseFunc) {
					defer func() {
						c.mu.Lock()
						delete(c.inflight, idKey)
						c.mu.Unlock()

						cancel(nil)
					}()
					c.handleInbound(reqCtx, m)
				}(&m, idKey, reqCtx, cancel)
				continue
			}

			// Queue the notification for sequential processing. The sequence number marks
			// the response-scoped barrier boundary for requests that observe later responses.
			m := msg
			size := int64(len(m.Params))
			c.notifyMu.Lock()
			if !c.admitNotificationBytesLocked(size) {
				c.notifyMu.Unlock()
				c.shutdownReceive(context.Cause(c.ctx))
				return
			}
			c.lastEnqueuedNotificationSeq++
			seq := c.lastEnqueuedNotificationSeq
			select {
			case c.notificationQueue <- queuedNotification{seq: seq, bytes: size, msg: &m}:
				c.queuedNotificationBytes += size
				c.notifyMu.Unlock()
			default:
				if c.lastEnqueuedNotificationSeq != seq {
					c.notifyMu.Unlock()
					panic("notification sequence advanced while receive goroutine was queueing")
				}
				c.lastEnqueuedNotificationSeq--
				// invariant: completedNotificationSeq never exceeds the highest accepted enqueue.
				if c.completedNotificationSeq > c.lastEnqueuedNotificationSeq {
					c.notifyMu.Unlock()
					panic("completed notification sequence exceeded enqueued notification sequence")
				}
				c.notifyMu.Unlock()
				c.loggerOrDefault().Error("failed to queue notification; closing connection", "err", errNotificationQueueOverflow, "capacity", cap(c.notificationQueue), "queued", len(c.notificationQueue))
				c.shutdownReceive(errNotificationQueueOverflow)
				return
			}
		default:
			c.logInboundError("received message with neither id nor method", nil, "raw", line)
		}
	}
}

func readJSONRPCLine(r *bufio.Reader, maxBytes int) ([]byte, error) {
	var line []byte
	for {
		chunk, err := r.ReadSlice('\n')
		line = append(line, chunk...)
		if len(line) > maxBytes {
			return nil, fmt.Errorf("json-rpc message line exceeds %d bytes", maxBytes)
		}
		switch {
		case err == nil:
			return line, nil
		case errors.Is(err, bufio.ErrBufferFull):
			continue
		case errors.Is(err, io.EOF) && len(line) > 0:
			return line, nil
		default:
			return nil, err
		}
	}
}

// admitNotificationBytesLocked waits until size bytes can be charged without
// exceeding maxQueuedNotificationBytes. It reports false when the connection is
// shutting down, in which case the caller must not enqueue. The caller must hold
// notifyMu.
//
// The wait admits one oversized notification when nothing else is charged, so a
// single valid large message still makes progress.
func (c *Connection) admitNotificationBytesLocked(size int64) bool {
	if c.maxQueuedNotificationBytes <= 0 {
		return true
	}
	for c.ctx.Err() == nil && c.queuedNotificationBytes > 0 &&
		c.queuedNotificationBytes+size > c.maxQueuedNotificationBytes {
		c.notifyCond.Wait()
	}
	return c.ctx.Err() == nil
}

func (c *Connection) shutdownReceive(cause error) {
	if cause == nil {
		cause = errors.New("connection closed")
	}

	// First, signal disconnect to callers waiting on responses.
	c.cancel(cause)

	// Then close the notification queue so already-received messages can drain.
	// IMPORTANT: Do not block this receive goroutine waiting for the drain to complete;
	// notification handlers may legitimately block until their context is canceled.
	close(c.notificationQueue)

	// Allow the handlers to finish processing queued notifications before
	// cancellation. The timer releases handlers that are waiting on their context.
	go func() {
		timer := time.NewTimer(notificationQueueDrainTimeout)
		defer timer.Stop()
		select {
		case <-c.notificationsDone:
		case <-timer.C:
		}
		c.inboundCancel(cause)
	}()

	c.loggerOrDefault().Info("connection closed", "cause", cause.Error())
}

// processNotifications processes notifications sequentially to maintain order.
// It terminates when notificationQueue is closed (e.g. on disconnect in receive()).
func (c *Connection) processNotifications() {
	defer close(c.notificationsDone)
	for queued := range c.notificationQueue {
		c.handleInbound(c.inboundCtx, queued.msg)

		c.notifyMu.Lock()
		c.queuedNotificationBytes -= queued.bytes
		if c.queuedNotificationBytes < 0 {
			c.notifyMu.Unlock()
			panic("released more notification bytes than charged")
		}
		expectedSeq := c.completedNotificationSeq + 1
		if queued.seq != expectedSeq {
			c.notifyMu.Unlock()
			panic("notification sequence completed out of order")
		}
		c.completedNotificationSeq = queued.seq
		if c.completedNotificationSeq > c.lastEnqueuedNotificationSeq {
			c.notifyMu.Unlock()
			panic("completed notification sequence exceeded enqueued notification sequence")
		}
		c.notifyCond.Broadcast()
		c.notifyMu.Unlock()
	}
}

func (c *Connection) handleResponse(msg *anyMessage) {
	idStr, err := canonicalJSONRPCIDKey(*msg.ID)
	if err != nil {
		c.logInboundError("failed to canonicalize response id", err, "id", *msg.ID)
		idStr = string(*msg.ID)
	}

	c.mu.Lock()
	pr := c.pending[idStr]
	if pr != nil {
		delete(c.pending, idStr)
	}
	c.mu.Unlock()

	if pr != nil {
		markRemoteErrorEnvelope(*msg)
		c.notifyMu.Lock()
		watermark := c.lastEnqueuedNotificationSeq
		if c.completedNotificationSeq > watermark {
			c.notifyMu.Unlock()
			panic("completed notification sequence exceeded response watermark")
		}
		c.notifyMu.Unlock()
		pr.ch <- responseEnvelope{msg: *msg, notificationWatermark: watermark}
	}
}

// markRemoteErrorEnvelope records response provenance for an error envelope
// that arrived for a pending request. A contradictory envelope that also
// carries a result payload establishes no provenance.
func markRemoteErrorEnvelope(msg anyMessage) {
	if msg.Error == nil || msg.invalidResponse || len(bytes.TrimSpace(msg.Result)) > 0 {
		return
	}
	msg.Error.remoteResponse = true
}

func (c *Connection) handleCancelRequest(msg *anyMessage) {
	var p cancelRequestParams
	if err := json.Unmarshal(msg.Params, &p); err != nil {
		c.logInboundError("failed to parse $/cancel_request params", err, "", nil)
		return
	}
	if len(bytes.TrimSpace(p.RequestID)) == 0 {
		c.loggerOrDefault().Error("received $/cancel_request without requestId")
		return
	}

	idKey, err := canonicalJSONRPCIDKey(p.RequestID)
	if err != nil {
		c.logInboundError("failed to canonicalize $/cancel_request requestId", err, "requestId", p.RequestID)
		idKey = string(p.RequestID)
	}

	c.mu.Lock()
	cancel := c.inflight[idKey]
	c.mu.Unlock()
	if cancel == nil {
		return
	}

	cancel(context.Canceled)
}

func (c *Connection) handleInbound(ctx context.Context, req *anyMessage) {
	res := anyMessage{JSONRPC: "2.0"}

	// copy ID if present
	if req.ID != nil {
		res.ID = req.ID
	}
	if c.handler == nil {
		if req.ID != nil {
			res.Error = NewMethodNotFound(req.Method)
			_ = c.sendMessage(res)
		}
		return
	}

	handlerCtx := withInboundRequestContext(ctx, req.ID != nil)
	handlerCtx = withInboundMessageBytes(handlerCtx, len(req.Params))
	result, err := c.handler(handlerCtx, req.Method, req.Params)
	if req.ID == nil {
		// Notification: no response is sent; log handler errors to surface decode failures.
		if err != nil {
			// Per ACP, unknown extension notifications should be ignored.
			if err.Code == -32601 && strings.HasPrefix(req.Method, "_") {
				return
			}
			c.logInboundError("failed to handle notification", err, "method", []byte(req.Method))
		}
		return
	}
	if err != nil {
		res.Error = err
	} else {
		// marshal result
		b, mErr := json.Marshal(result)
		if mErr != nil {
			res.Error = NewInternalError(map[string]any{"error": mErr.Error()})
		} else {
			res.Result = b
		}
	}
	_ = c.sendMessage(res)
}

func (c *Connection) sendMessage(msg anyMessage) error {
	msg.JSONRPC = "2.0"
	b, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	b = append(b, '\n')

	c.writeGate <- struct{}{}
	defer func() { <-c.writeGate }()
	if c.writeBroken.Load() {
		return ErrPeerDisconnected
	}
	return c.writeFrame(b)
}

// writeFrame runs with the writer gate held.
func (c *Connection) writeFrame(frame []byte) error {
	n, err := c.w.Write(frame)
	if c.boundedWriteBaseline != nil && n != len(frame) {
		if err == nil {
			err = io.ErrShortWrite
		}
		if n > 0 && n < len(frame) {
			c.invalidateWriter(err)
		}
	}
	return err
}

func requestSendError(err error) *RequestError {
	data := map[string]any{"error": err.Error()}
	if err == ErrPeerDisconnected {
		return newInternalErrorWithCause(data, ErrPeerDisconnected)
	}
	return NewInternalError(data)
}

// SendRequest sends a JSON-RPC request and returns a typed result.
// For methods that do not return a result, use SendRequestNoResult instead.
func SendRequest[T any](c *Connection, ctx context.Context, method string, params any) (T, error) {
	var result T
	if c.writeBroken.Load() {
		return result, requestSendError(ErrPeerDisconnected)
	}

	msg, idKey, err := c.prepareRequest(method, params)
	if err != nil {
		return result, err
	}

	pr := &pendingResponse{ch: make(chan responseEnvelope, 1)}
	c.mu.Lock()
	c.pending[idKey] = pr
	c.mu.Unlock()

	if err := c.sendMessage(msg); err != nil {
		c.cleanupPending(idKey)
		return result, requestSendError(err)
	}

	resp, err := c.waitForResponse(ctx, pr, idKey)
	if err != nil {
		return result, err
	}
	if err := c.waitNotificationsUpTo(ctx, resp.notificationWatermark); err != nil {
		return result, err
	}

	if resp.msg.Error != nil {
		return result, resp.msg.Error
	}

	if len(resp.msg.Result) > 0 {
		if err := json.Unmarshal(resp.msg.Result, &result); err != nil {
			return result, NewInternalError(map[string]any{"error": err.Error()})
		}
	}
	return result, nil
}

func (c *Connection) prepareRequest(method string, params any) (anyMessage, string, error) {
	id := c.nextID.Add(1)
	idRaw, _ := json.Marshal(id)

	msg := anyMessage{
		JSONRPC: "2.0",
		ID:      (*json.RawMessage)(&idRaw),
		Method:  method,
	}

	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return msg, "", NewInvalidParams(map[string]any{"error": err.Error()})
		}
		msg.Params = b
	}

	return msg, string(idRaw), nil
}

func (c *Connection) sendCancelRequests() {
	for {
		select {
		case <-c.Done():
			return
		case <-c.cancelRequestSignal:
			for {
				c.mu.Lock()
				if len(c.pendingCancelRequest) == 0 {
					c.mu.Unlock()
					break
				}
				idKey := c.pendingCancelRequest[0]
				c.pendingCancelRequest = c.pendingCancelRequest[1:]
				c.mu.Unlock()

				requestID := json.RawMessage(append([]byte(nil), idKey...))
				if err := c.SendNotification(context.Background(), "$/cancel_request", cancelRequestParams{RequestID: requestID}); err != nil {
					c.loggerOrDefault().Debug("failed to send $/cancel_request", "err", err)
				}
			}
		}
	}
}

func (c *Connection) sendCancelRequest(idKey string) {
	if strings.TrimSpace(idKey) == "" {
		return
	}

	select {
	case <-c.Done():
		return
	default:
	}

	queueFull := false
	c.mu.Lock()
	if len(c.pendingCancelRequest) >= maxPendingCancelRequests {
		queueFull = true
	} else {
		c.pendingCancelRequest = append(c.pendingCancelRequest, idKey)
	}
	c.mu.Unlock()

	if queueFull {
		c.loggerOrDefault().Debug("dropping $/cancel_request due to full queue", "queue_len", maxPendingCancelRequests)
		return
	}

	select {
	case c.cancelRequestSignal <- struct{}{}:
	default:
	}
}

func (c *Connection) waitForResponse(ctx context.Context, pr *pendingResponse, idKey string) (responseEnvelope, error) {
	peerDisconnectedErr := newInternalErrorWithCause(map[string]any{"error": "peer disconnected before response"}, ErrPeerDisconnected)

	select {
	case resp := <-pr.ch:
		return resp, nil
	case <-ctx.Done():
		// If the connection dropped at the same time, prefer reporting peer disconnect
		// and avoid queueing a best-effort cancel notification to a dead peer.
		select {
		case <-c.Done():
			c.cleanupPending(idKey)
			return responseEnvelope{}, peerDisconnectedErr
		default:
		}

		c.sendCancelRequest(idKey)
		c.cleanupPending(idKey)

		cause := context.Cause(ctx)
		if cause == nil {
			cause = ctx.Err()
		}
		if cause != nil {
			return responseEnvelope{}, toReqErr(cause)
		}
		return responseEnvelope{}, NewInternalError(map[string]any{"error": "request context ended without cause"})
	case <-c.Done():
		c.cleanupPending(idKey)
		return responseEnvelope{}, peerDisconnectedErr
	}
}

func (c *Connection) waitNotificationsUpTo(ctx context.Context, target uint64) error {
	if target == 0 {
		return nil
	}

	peerDisconnectedErr := newInternalErrorWithCause(map[string]any{"error": "peer disconnected while waiting for pre-response notifications"}, ErrPeerDisconnected)
	stopWake := make(chan struct{})
	defer close(stopWake)

	c.notifyMu.Lock()
	defer c.notifyMu.Unlock()
	if target > c.lastEnqueuedNotificationSeq {
		panic("response watermark exceeded last enqueued notification sequence")
	}

	go func() {
		select {
		case <-ctx.Done():
		case <-stopWake:
			return
		}
		c.notifyMu.Lock()
		c.notifyCond.Broadcast()
		c.notifyMu.Unlock()
	}()

	for c.completedNotificationSeq < target {
		if c.completedNotificationSeq > c.lastEnqueuedNotificationSeq {
			panic("completed notification sequence exceeded enqueued notification sequence while waiting")
		}

		select {
		case <-c.Done():
			return peerDisconnectedErr
		default:
		}
		select {
		case <-ctx.Done():
			select {
			case <-c.Done():
				return peerDisconnectedErr
			default:
			}
			cause := context.Cause(ctx)
			if cause == nil {
				cause = ctx.Err()
			}
			if cause != nil {
				return toReqErr(cause)
			}
			return NewInternalError(map[string]any{"error": "request context ended without cause while waiting for notifications"})
		default:
		}

		c.notifyCond.Wait()
	}
	return nil
}

func (c *Connection) cleanupPending(idKey string) {
	c.mu.Lock()
	delete(c.pending, idKey)
	c.mu.Unlock()
}

// SendRequestNoResult sends a JSON-RPC request that returns no result payload.
func (c *Connection) SendRequestNoResult(ctx context.Context, method string, params any) error {
	if c.writeBroken.Load() {
		return requestSendError(ErrPeerDisconnected)
	}
	msg, idKey, err := c.prepareRequest(method, params)
	if err != nil {
		return err
	}

	pr := &pendingResponse{ch: make(chan responseEnvelope, 1)}
	c.mu.Lock()
	c.pending[idKey] = pr
	c.mu.Unlock()

	if err := c.sendMessage(msg); err != nil {
		c.cleanupPending(idKey)
		return requestSendError(err)
	}

	resp, err := c.waitForResponse(ctx, pr, idKey)
	if err != nil {
		return err
	}
	if err := c.waitNotificationsUpTo(ctx, resp.notificationWatermark); err != nil {
		return err
	}

	if resp.msg.Error != nil {
		return resp.msg.Error
	}
	return nil
}

func (c *Connection) SendNotification(ctx context.Context, method string, params any) error {
	if c.writeBroken.Load() {
		return requestSendError(ErrPeerDisconnected)
	}
	select {
	case <-ctx.Done():
		return NewInternalError(map[string]any{"error": ctx.Err().Error()})
	default:
	}

	msg, err := c.prepareNotification(method, params)
	if err != nil {
		return err
	}

	if err := c.sendMessage(msg); err != nil {
		return requestSendError(err)
	}
	return nil
}

func (c *Connection) prepareNotification(method string, params any) (anyMessage, error) {
	msg := anyMessage{
		JSONRPC: "2.0",
		Method:  method,
	}

	if params != nil {
		b, err := json.Marshal(params)
		if err != nil {
			return msg, NewInvalidParams(map[string]any{"error": err.Error()})
		}
		msg.Params = b
	}

	return msg, nil
}

// Done signals that the connection is unusable, either because the receive
// loop is shutting down or because the writer was invalidated.
// It does not wait for the receive loop to exit.
func (c *Connection) Done() <-chan struct{} {
	return c.ctx.Done()
}

// NotificationsDone closes after the receive loop stops and the notification
// worker finishes handling all queued notifications.
// After writer invalidation, the stream owner must close or otherwise unblock
// the borrowed reader before waiting for NotificationsDone.
func (c *Connection) NotificationsDone() <-chan struct{} {
	return c.notificationsDone
}
