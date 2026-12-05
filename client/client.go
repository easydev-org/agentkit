// Package client is the HOST side of agentkit: dial the agent, start jobs, read their output by
// offset, stop them, and move files (small inline, large streamed). It speaks the wire; it does not
// own any transport beyond the one you give it (by default a raw TCP connection).
package client

import (
	"bufio"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
	"github.com/easydev-org/agentkit/wire"
)

// Client is one connection to an agent. A goroutine reads replies and matches them to the request
// that is waiting by id, so several callers may run requests concurrently on one connection.
type Client struct {
	conn *wire.Conn
	tok  string

	mu      sync.Mutex
	nextID  uint64
	pending map[uint64]chan *agentkitpb.Frame
	readErr error
	closed  chan struct{}
}

// Dial connects to an agent over TCP and starts the reply pump.
func Dial(ctx context.Context, addr, token string) (*Client, error) {
	var d net.Dialer
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	return New(nc, token), nil
}

// New wraps an already-open connection (TCP, a WebSocket adapter, a pipe) and starts the pump.
func New(rw io.ReadWriter, token string) *Client {
	wc := wire.NewConn(rw)
	c := &Client{
		conn: wc, tok: token,
		pending: map[uint64]chan *agentkitpb.Frame{},
		closed:  make(chan struct{}),
	}
	go c.pump()
	return c
}

// Close closes the connection.
func (c *Client) Close() error {
	c.mu.Lock()
	select {
	case <-c.closed:
	default:
		close(c.closed)
	}
	c.mu.Unlock()
	return c.conn.Close()
}

func (c *Client) pump() {
	for {
		f, err := c.conn.Read()
		if err != nil {
			c.mu.Lock()
			c.readErr = err
			for id, ch := range c.pending {
				close(ch)
				delete(c.pending, id)
			}
			c.mu.Unlock()
			return
		}
		c.mu.Lock()
		ch := c.pending[f.GetId()]
		delete(c.pending, f.GetId())
		c.mu.Unlock()
		if ch != nil {
			ch <- f
		}
	}
}

// call sends one Request and returns the matching Reply, waiting up to ctx's deadline.
func (c *Client) call(ctx context.Context, req *agentkitpb.Request, id uint64) (*agentkitpb.Reply, error) {
	ch := make(chan *agentkitpb.Frame, 1)
	c.mu.Lock()
	c.pending[id] = ch
	c.mu.Unlock()

	if err := c.conn.Write(&agentkitpb.Frame{Id: id, Msg: &agentkitpb.Frame_Req{Req: req}}); err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return nil, err
	}

	select {
	case f, ok := <-ch:
		if !ok {
			return nil, c.err()
		}
		r := f.GetReply()
		if r == nil {
			return nil, fmt.Errorf("unexpected %T for id %d", f.GetMsg(), id)
		}
		if !r.GetOk() {
			return nil, &Error{Code: r.GetError().GetCode(), Message: r.GetError().GetMessage()}
		}
		return r, nil
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return nil, ctx.Err()
	case <-c.closed:
		return nil, io.ErrClosedPipe
	}
}

func (c *Client) err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.readErr != nil {
		return c.readErr
	}
	return io.EOF
}

func (c *Client) id() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextID++
	return c.nextID
}

// Error is a refusal from the agent.
type Error struct {
	Code    string
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("agentkit: %s: %s", e.Code, e.Message) }

// ---- control ----

// Ping checks the agent is alive.
func (c *Client) Ping(ctx context.Context) error {
	_, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_Ping{Ping: &agentkitpb.PingRequest{}}}, c.id())
	return err
}

// Shutdown asks the agent to finish cleanly: it replies, then exits with code 0. Use this instead of
// killing the runner, so the runner's job ends as SUCCESS rather than cancelled/failure.
func (c *Client) Shutdown(ctx context.Context) error {
	_, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_Shutdown{Shutdown: &agentkitpb.ShutdownRequest{}}}, c.id())
	return err
}

// Info describes the agent.
func (c *Client) Info(ctx context.Context) (*agentkitpb.InfoReply, error) {
	r, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_Info{Info: &agentkitpb.InfoRequest{}}}, c.id())
	if err != nil {
		return nil, err
	}
	return r.GetInfo(), nil
}

// ---- jobs ----

// Start runs a shell line as a job and returns at once with its id (the job keeps running).
func (c *Client) Start(ctx context.Context, shell string) (string, error) {
	return c.StartOpts(ctx, &agentkitpb.ExecRequest{Shell: shell})
}

// StartOpts starts a job from a fully-specified ExecRequest.
func (c *Client) StartOpts(ctx context.Context, req *agentkitpb.ExecRequest) (string, error) {
	r, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_Exec{Exec: req}}, c.id())
	if err != nil {
		return "", err
	}
	return r.GetExec().GetJobId(), nil
}

// RunScript runs a COMPLETE script (python / node / bash / sh / pwsh ...) as a job and returns at
// once with its id. `lang` names the interpreter (e.g. "python3", "node", "bash"); `args` are passed on
// the script's command line. Read the result with Job / Follow.
func (c *Client) RunScript(ctx context.Context, lang, source string, args ...string) (string, error) {
	return c.StartOpts(ctx, &agentkitpb.ExecRequest{Script: source, Lang: lang, Args: args})
}

// NetIfaces returns the agent machine's interfaces and their addresses (one shape on every OS).
func (c *Client) NetIfaces(ctx context.Context) ([]*agentkitpb.NetIface, error) {
	r, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_NetIfaces{NetIfaces: &agentkitpb.NetIfacesRequest{}}}, c.id())
	if err != nil {
		return nil, err
	}
	return r.GetNetIfaces().GetIfaces(), nil
}

// Interpreters reports which script languages this agent can run (from info).
func (c *Client) Interpreters(ctx context.Context) ([]*agentkitpb.Interpreter, error) {
	info, err := c.Info(ctx)
	if err != nil {
		return nil, err
	}
	return info.GetInterpreters(), nil
}

// Job reads one job from byte `since`; wait blocks until it finishes (bounded by ctx).
func (c *Client) Job(ctx context.Context, id string, since int64, wait bool) (*agentkitpb.JobInfo, error) {
	r, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_JobGet{JobGet: &agentkitpb.JobGetRequest{JobId: id, Since: since, Wait: wait}}}, c.id())
	if err != nil {
		return nil, err
	}
	return r.GetJobGet().GetJob(), nil
}

// Jobs lists every job the agent remembers (metadata only).
func (c *Client) Jobs(ctx context.Context) ([]*agentkitpb.JobInfo, error) {
	r, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_JobList{JobList: &agentkitpb.JobListRequest{}}}, c.id())
	if err != nil {
		return nil, err
	}
	return r.GetJobList().GetJobs(), nil
}

// Kill stops a job (its whole process group).
func (c *Client) Kill(ctx context.Context, id string) error {
	_, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_JobKill{JobKill: &agentkitpb.JobKillRequest{JobId: id}}}, c.id())
	return err
}

// Follow prints a job's output as it grows, calling emit with each new slice, until the job ends.
// It returns the final JobInfo.
func (c *Client) Follow(ctx context.Context, id string, emit func(string)) (*agentkitpb.JobInfo, error) {
	var printed int64
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		info, err := c.Job(ctx, id, printed, false)
		if err != nil {
			return nil, err
		}
		if info.Output != "" {
			emit(info.Output)
			printed += int64(len(info.Output))
		}
		if info.State != "running" {
			return info, nil
		}
		select {
		case <-ctx.Done():
			return info, ctx.Err()
		case <-tick.C:
		}
	}
}

// ---- files (small) ----

// Read reads a file (whole if count == 0).
func (c *Client) Read(ctx context.Context, path string) ([]byte, error) {
	r, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_FileRead{FileRead: &agentkitpb.FileReadRequest{Path: path}}}, c.id())
	if err != nil {
		return nil, err
	}
	return r.GetFileRead().GetData(), nil
}

// Write writes a whole file (creating parents); mode 0 => 0644.
func (c *Client) Write(ctx context.Context, path string, data []byte, mode uint32) error {
	_, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_FileWrite{FileWrite: &agentkitpb.FileWriteRequest{
			Path: path, Data: data, Mode: mode}}}, c.id())
	return err
}

// Stat stats a path.
func (c *Client) Stat(ctx context.Context, path string) (*agentkitpb.FileStatReply, error) {
	r, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_FileStat{FileStat: &agentkitpb.FileStatRequest{Path: path}}}, c.id())
	if err != nil {
		return nil, err
	}
	return r.GetFileStat(), nil
}

// List lists a directory (depth 1 by default).
func (c *Client) List(ctx context.Context, path string, depth int32) (*agentkitpb.FileListReply, error) {
	r, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_FileList{FileList: &agentkitpb.FileListRequest{Path: path, Depth: depth}}}, c.id())
	if err != nil {
		return nil, err
	}
	return r.GetFileList(), nil
}

// ---- files (streamed) ----

// Download streams a file to w in chunks (pull model: the agent holds one chunk at a time).
func (c *Client) Download(ctx context.Context, path string, w io.Writer) (int64, error) {
	openID := c.id()
	r, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_FileOpenRead{FileOpenRead: &agentkitpb.FileOpenReadRequest{Path: path}}}, openID)
	if err != nil {
		return 0, err
	}
	sid := r.GetFileOpen().GetStream()
	defer c.closeStream(ctx, sid)

	const chunk = 4 << 20
	var off int64
	var total int64
	for {
		f, err := c.callChunk(ctx, &agentkitpb.Request{Auth: c.tok,
			Op: &agentkitpb.Request_FilePull{FilePull: &agentkitpb.FilePullRequest{
				Stream: sid, Offset: uint64(off), Max: chunk}}})
		if err != nil {
			return total, err
		}
		data := f.GetChunk().GetData()
		if len(data) > 0 {
			if _, err := w.Write(data); err != nil {
				return total, err
			}
			off += int64(len(data))
			total += int64(len(data))
		}
		if f.GetChunk().GetEof() {
			return total, nil
		}
	}
}

// Upload streams src into a file on the agent, one chunk at a time (window = 1: send, wait for ack).
// It returns the sha256 the agent computed over everything it wrote.
func (c *Client) Upload(ctx context.Context, path string, src io.Reader) ([]byte, error) {
	r, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_FileOpenWrite{FileOpenWrite: &agentkitpb.FileOpenWriteRequest{Path: path}}}, c.id())
	if err != nil {
		return nil, err
	}
	sid := r.GetFileOpen().GetStream()

	const chunk = 4 << 20
	buf := make([]byte, chunk)
	var off uint64
	local := sha256.New()
	for {
		n, rerr := io.ReadFull(src, buf)
		if n > 0 {
			local.Write(buf[:n])
			if err := c.sendChunk(ctx, sid, off, buf[:n]); err != nil {
				return nil, err
			}
			off += uint64(n)
		}
		if rerr == io.EOF || rerr == io.ErrUnexpectedEOF {
			break
		}
		if rerr != nil {
			return nil, rerr
		}
	}
	cr, err := c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_FileClose{FileClose: &agentkitpb.FileCloseRequest{Stream: sid}}}, c.id())
	if err != nil {
		return nil, err
	}
	return cr.GetFileClose().GetSha256(), nil
}

// sendChunk writes one upload chunk and waits for the agent's ack (a Reply with the chunk's id).
// Window = 1: the next chunk is sent only after this one is acknowledged.
func (c *Client) sendChunk(ctx context.Context, sid uint32, off uint64, data []byte) error {
	id := c.id()
	ch := make(chan *agentkitpb.Frame, 1)
	c.mu.Lock()
	c.pending[id] = ch
	c.mu.Unlock()
	if err := c.conn.Write(&agentkitpb.Frame{Id: id, Msg: &agentkitpb.Frame_Chunk{Chunk: &agentkitpb.Chunk{
		Stream: sid, Offset: off, Data: data}}}); err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return err
	}
	select {
	case f, ok := <-ch:
		if !ok {
			return c.err()
		}
		if r := f.GetReply(); r != nil && !r.GetOk() {
			return &Error{Code: r.GetError().GetCode(), Message: r.GetError().GetMessage()}
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// callChunk sends a FilePull and waits for the agent's Chunk (not a Reply) with the same id.
func (c *Client) callChunk(ctx context.Context, req *agentkitpb.Request) (*agentkitpb.Frame, error) {
	id := c.id()
	ch := make(chan *agentkitpb.Frame, 1)
	c.mu.Lock()
	c.pending[id] = ch
	c.mu.Unlock()
	if err := c.conn.Write(&agentkitpb.Frame{Id: id, Msg: &agentkitpb.Frame_Req{Req: req}}); err != nil {
		c.mu.Lock()
		delete(c.pending, id)
		c.mu.Unlock()
		return nil, err
	}
	select {
	case f, ok := <-ch:
		if !ok {
			return nil, c.err()
		}
		if f.GetChunk() == nil {
			if r := f.GetReply(); r != nil && !r.GetOk() {
				return nil, &Error{Code: r.GetError().GetCode(), Message: r.GetError().GetMessage()}
			}
			return nil, fmt.Errorf("expected a chunk, got %T", f.GetMsg())
		}
		return f, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Client) closeStream(ctx context.Context, sid uint32) {
	_, _ = c.call(ctx, &agentkitpb.Request{Auth: c.tok,
		Op: &agentkitpb.Request_FileClose{FileClose: &agentkitpb.FileCloseRequest{Stream: sid}}}, c.id())
}

// ensure bufio is used (kept for future framing helpers over net.Conn wrappers)
var _ = bufio.NewReader
