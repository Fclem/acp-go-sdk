package acp

import (
	"crypto/tls"
	"io"
	"log/slog"
)

// ClientSideConnection provides the client's view of the connection and implements Agent calls.
// ClientSideConnection represents the client's view of a connection to an agent.
type ClientSideConnection struct {
	conn                          *Connection
	client                        Client
	allowedExtensionNotifications map[string]struct{}
}

// NewClientSideConnection creates a new client-side connection bound to the
// provided Client implementation.
func NewClientSideConnection(client Client, peerInput io.Writer, peerOutput io.Reader, opts ...ConnectionOption) *ClientSideConnection {
	options := newConnectionOptions(opts...)
	// TLS uses write deadlines for read-side protocol work too, outside the
	// SDK's writer gate. Keep direct TLS on the ordinary transport path.
	// Wrappers are subject to the deadline contract in WithBoundedExtensionWrites.
	if _, ok := peerInput.(*tls.Conn); ok {
		options.boundedWriteBaseline = nil
	}
	csc := &ClientSideConnection{
		client:                        client,
		allowedExtensionNotifications: options.allowedExtensionNotifications,
	}
	csc.conn = newConnection(csc.handleWithExtensions, peerInput, peerOutput, options)
	return csc
}

// Done closes on receive shutdown or writer invalidation; it does not join the reader.
func (c *ClientSideConnection) Done() <-chan struct{} { return c.conn.Done() }

// SetLogger directs connection diagnostics to the provided logger.
func (c *ClientSideConnection) SetLogger(l *slog.Logger) { c.conn.SetLogger(l) }
