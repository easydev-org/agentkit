// Package ws adapts a WebSocket to agentkit's wire, so the SAME agent and client run over a
// WebSocket (a binary-frame stream) with no protocol change.
//
// This is the adapter a relay like ghactrl needs: the agent dials the relay's WebSocket, the relay
// forwards each binary message to the host, and on each end the bytes feed wire.Write/wire.Read. The
// adapter turns a message-oriented WebSocket into an io.ReadWriter over the concatenated binary
// payloads, which is exactly what wire.Conn wants.
package ws

import (
	"io"
	"sync"

	"github.com/gorilla/websocket"

	"github.com/easydev-org/agentkit/wire"
)

// Pipe is one end of a WebSocket as an io.ReadWriter.
type Pipe struct {
	ws *websocket.Conn

	readMu  sync.Mutex
	pending []byte // leftover bytes of the current binary message
	closed  bool

	writeMu sync.Mutex
}

// New wraps a WebSocket.
func New(ws *websocket.Conn) *Pipe {
	ws.SetReadLimit(wire.MaxFrame + 1024)
	return &Pipe{ws: ws}
}

// Read yields bytes from successive binary messages until it has filled p.
func (p *Pipe) Read(b []byte) (int, error) {
	p.readMu.Lock()
	defer p.readMu.Unlock()
	for len(p.pending) == 0 {
		if p.closed {
			return 0, io.EOF
		}
		_, msg, err := p.ws.ReadMessage()
		if err != nil {
			p.closed = true
			return 0, err
		}
		p.pending = msg
	}
	n := copy(b, p.pending)
	p.pending = p.pending[n:]
	return n, nil
}

// Write sends p as one binary message.
func (p *Pipe) Write(b []byte) (int, error) {
	dup := make([]byte, len(b))
	copy(dup, b)
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if err := p.ws.WriteMessage(websocket.BinaryMessage, dup); err != nil {
		return 0, err
	}
	return len(b), nil
}

// Close closes the WebSocket.
func (p *Pipe) Close() error { return p.ws.Close() }

// Conn is a wire.Conn over the WebSocket, ready for server.Serve or client.New.
func Conn(ws *websocket.Conn) *wire.Conn { return wire.NewConn(New(ws)) }
