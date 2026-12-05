// Package wire frames agentkit Frames over any io.Reader/io.Writer.
//
// protobuf is not self-delimiting, so each Frame is written as a varint length followed by exactly
// that many bytes. That is the only thing this package does, and it is transport-agnostic: a TCP
// connection, a WebSocket binary stream, a unix socket or a pipe are all just an io.Reader and an
// io.Writer, so the same code carries the protocol over any of them.
package wire

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"

	"google.golang.org/protobuf/proto"

	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
)

// MaxFrame is the largest single Frame read or written. A large file travels as many Chunks, so this
// only needs to be big enough for a sane chunk; 16 MiB allows an 8 MiB chunk plus control fields.
const MaxFrame = 16 << 20

// ErrBadFrame marks a framing failure (a zero length, a length past MaxFrame, a truncated body) as
// opposed to a clean EOF. errors.Is(err, ErrBadFrame) tells them apart.
var ErrBadFrame = errors.New("bad frame")

// Write serializes one Frame as varint(len) + payload.
func Write(w io.Writer, f *agentkitpb.Frame) error {
	body, err := proto.Marshal(f)
	if err != nil {
		return err
	}
	if len(body) > MaxFrame {
		return fmt.Errorf("%w: %d bytes exceeds the %d-byte limit", ErrBadFrame, len(body), MaxFrame)
	}
	// ONE Write call for header+body, not two: a WebSocket adapter maps one Write to one binary
	// message, so a split here would put the length prefix and the payload in separate frames.
	// (A relay that forwards whole messages relies on this: one frame = one Write.)
	frame := make([]byte, binary.MaxVarintLen64+len(body))
	n := binary.PutUvarint(frame, uint64(len(body)))
	copy(frame[n:], body)
	_, err = w.Write(frame[:n+len(body)])
	return err
}

// Read reads varint(len) + payload and decodes one Frame.
func Read(r *bufio.Reader) (*agentkitpb.Frame, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err // EOF or a truncated header: the connection is done
	}
	if n == 0 {
		return nil, fmt.Errorf("%w: zero-length frame", ErrBadFrame)
	}
	if n > MaxFrame {
		return nil, fmt.Errorf("%w: frame of %d bytes exceeds the %d-byte limit", ErrBadFrame, n, MaxFrame)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		return nil, fmt.Errorf("%w: body ended after %v", ErrBadFrame, err)
	}
	var f agentkitpb.Frame
	if err := proto.Unmarshal(buf, &f); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrBadFrame, err)
	}
	return &f, nil
}

// Conn is one framed connection: a locked Write plus a single Read. Reads must be serialized by the
// caller (one goroutine reading), while Writes are safe from several goroutines at once.
type Conn struct {
	r  *bufio.Reader
	w  io.Writer
	c  io.Closer // optional: the underlying connection, when it is a Closer
	mu sync.Mutex
}

func NewConn(rw io.ReadWriter) *Conn {
	c := &Conn{r: bufio.NewReader(rw), w: rw}
	if cl, ok := rw.(io.Closer); ok {
		c.c = cl
	}
	return c
}

// Close closes the underlying connection when it is a Closer.
func (c *Conn) Close() error {
	if c.c != nil {
		return c.c.Close()
	}
	return nil
}

// Read reads the next Frame.
func (c *Conn) Read() (*agentkitpb.Frame, error) { return Read(c.r) }

// Write writes one Frame. Safe for concurrent use.
func (c *Conn) Write(f *agentkitpb.Frame) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Write(c.w, f)
}
