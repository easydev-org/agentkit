// Package server is the AGENT side of agentkit: it serves the protocol on one connection.
//
// It is transport-agnostic. Serve takes a *wire.Conn (any io.ReadWriter) and runs until the
// connection ends. The same agent therefore runs over a TCP link, a WebSocket relay or a pipe, and
// nothing in this package imports a transport.
//
// = THE MODEL =========================================================================
//
// Every Request is handled concurrently (bounded), and a Reply is written under the connection's
// write lock, matched to its Request by id. A job is STARTED and acknowledged at once; it runs on its
// own and writes its output to a file, which the host reads by byte offset. A slow, backgrounded or
// very chatty command therefore never blocks another request and never grows agent memory.
package server

import (
	"fmt"
	"os"
	"runtime"
	"sync"
	"time"

	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
	"github.com/easydev-org/agentkit/wire"
)

// Version is stamped by the build; "dev" for a plain `go build`.
var Version = "dev"

// Protocol is the wire version this build speaks.
const Protocol = 1

// maxInFlight bounds how many requests are handled at once on one connection. It is the backpressure
// that stops a flood from spawning unbounded goroutines and child processes.
const maxInFlight = 64

// Options configures an Agent.
type Options struct {
	Token string // shared secret checked against every Request.auth; "" disables the check
	Root  string // working directory for relative cwd/paths; "" => the process working directory

	// OutputDir is where job output files live; "" => os.TempDir().
	OutputDir string
	// MaxOutputBytes caps one job's captured output (excess is discarded, the job is marked
	// truncated); 0 => 32 MiB.
	MaxOutputBytes int64
	// MaxJobs is how many FINISHED jobs are remembered; older ones are evicted (file removed);
	// 0 => 100.
	MaxJobs int
}

// Agent is one connection's server state: open jobs and open file streams.
type Agent struct {
	token    string
	root     string
	outDir   string
	maxBytes int64
	maxJobs  int

	mu      sync.Mutex
	jobs    map[string]*job
	jobSeq  uint64 // global, monotonic job-id counter
	streams map[uint32]*stream
	nextID  uint32

	shutdown chan struct{} // closed when the host asks the agent to finish; Run returns nil then
	shutOnce sync.Once
}

// ShutdownCh is closed when a host sends the Shutdown op (or Close is called). An embedding main can
// select on it to exit(0) cleanly - the graceful "done" that ends a runner's job as success.
func (a *Agent) ShutdownCh() <-chan struct{} { return a.shutdown }

func (a *Agent) requestShutdown() { a.shutOnce.Do(func() { close(a.shutdown) }) }

// New builds an Agent. It does not touch the network.
func New(opts Options) *Agent {
	root := opts.Root
	if root == "" {
		root, _ = os.Getwd()
	}
	maxBytes := opts.MaxOutputBytes
	if maxBytes <= 0 {
		maxBytes = defaultOutputBytes
	}
	maxJobs := opts.MaxJobs
	if maxJobs <= 0 {
		maxJobs = defaultMaxJobs
	}
	return &Agent{
		token:    opts.Token,
		root:     root,
		outDir:   opts.OutputDir,
		maxBytes: maxBytes,
		maxJobs:  maxJobs,
		jobs:     map[string]*job{},
		streams:  map[uint32]*stream{},
		shutdown: make(chan struct{}),
	}
}

// Serve reads Frames from conn and answers them until the connection ends. It returns the first
// fatal read error (io.EOF when the peer closed cleanly) after every in-flight handler has finished.
func (a *Agent) Serve(conn *wire.Conn) error {
	// Close the connection when a shutdown is requested, so a blocked Read returns and Serve ends.
	// The watcher also stops when Serve returns (serveDone), so it never leaks.
	serveDone := make(chan struct{})
	defer close(serveDone)
	go func() {
		select {
		case <-a.shutdown:
			_ = conn.Close()
		case <-serveDone:
		}
	}()
	sem := make(chan struct{}, maxInFlight)
	var wg sync.WaitGroup
	var (
		errMu sync.Mutex
		werr  error
	)
	setErr := func(e error) {
		errMu.Lock()
		if werr == nil {
			werr = e
		}
		errMu.Unlock()
	}

	for {
		f, err := conn.Read()
		if err != nil {
			wg.Wait()
			errMu.Lock()
			defer errMu.Unlock()
			if werr != nil {
				return werr
			}
			return err
		}

		sem <- struct{}{}
		wg.Add(1)
		go func(f *agentkitpb.Frame) {
			defer wg.Done()
			defer func() { <-sem }()

			// A Chunk carries stream data, not a Request; it has its own handler.
			var reply *agentkitpb.Frame
			if f.GetChunk() != nil {
				reply = a.handleChunk(f)
			} else {
				reply = a.handle(f)
			}

			if reply != nil {
				if err := conn.Write(reply); err != nil {
					setErr(err)
				}
			}
		}(f)

		// A Shutdown op was handled: stop reading so Serve returns and Run can exit cleanly.
		select {
		case <-a.shutdown:
			wg.Wait()
			return nil
		default:
		}
	}
}

// handle answers exactly one Request frame.
func (a *Agent) handle(f *agentkitpb.Frame) *agentkitpb.Frame {
	req := f.GetReq()
	if req == nil {
		return errFrame(f.GetId(), "bad_frame", "frame carries no `req`")
	}
	if a.token != "" && req.GetAuth() != a.token {
		return errFrame(f.GetId(), "unauth", "missing or wrong `auth`")
	}

	switch op := req.GetOp().(type) {
	case *agentkitpb.Request_Ping:
		return okFrame(f.GetId(), &agentkitpb.Reply_Ping{Ping: &agentkitpb.PingReply{Pong: true}})
	case *agentkitpb.Request_Info:
		return a.opInfo(f.GetId())
	case *agentkitpb.Request_NetIfaces:
		return a.opNetIfaces(f.GetId())
	case *agentkitpb.Request_Shutdown:
		a.requestShutdown()
		return okFrame(f.GetId(), &agentkitpb.Reply_Shutdown{Shutdown: &agentkitpb.ShutdownReply{Accepted: true}})
	case *agentkitpb.Request_Exec:
		return a.opExec(f.GetId(), op.Exec)
	case *agentkitpb.Request_JobList:
		return a.opJobList(f.GetId())
	case *agentkitpb.Request_JobGet:
		return a.opJobGet(f.GetId(), op.JobGet)
	case *agentkitpb.Request_JobKill:
		return a.opJobKill(f.GetId(), op.JobKill)
	case *agentkitpb.Request_FileStat:
		return a.opFileStat(f.GetId(), op.FileStat)
	case *agentkitpb.Request_FileList:
		return a.opFileList(f.GetId(), op.FileList)
	case *agentkitpb.Request_FileRead:
		return a.opFileRead(f.GetId(), op.FileRead)
	case *agentkitpb.Request_FileWrite:
		return a.opFileWrite(f.GetId(), op.FileWrite)
	case *agentkitpb.Request_FileDelete:
		return a.opFileDelete(f.GetId(), op.FileDelete)
	case *agentkitpb.Request_FileMove:
		return a.opFileMove(f.GetId(), op.FileMove)
	case *agentkitpb.Request_FileCopy:
		return a.opFileCopy(f.GetId(), op.FileCopy)
	case *agentkitpb.Request_FileOpenRead:
		return a.opFileOpen(f.GetId(), op.FileOpenRead.GetPath(), agentkitpb.StreamMode_READ)
	case *agentkitpb.Request_FileOpenWrite:
		return a.opFileOpen(f.GetId(), op.FileOpenWrite.GetPath(), agentkitpb.StreamMode_WRITE)
	case *agentkitpb.Request_FilePull:
		// A pull is answered with ONE Chunk frame (not a Reply): the file travels as many chunks, so a
		// large download never buffers the whole file on the agent.
		return a.opFilePull(f.GetId(), op.FilePull)
	case *agentkitpb.Request_FileClose:
		return a.opFileClose(f.GetId(), op.FileClose)
	}
	return errFrame(f.GetId(), "unknown_op", "this frame's op is not one this agent runs")
}

func (a *Agent) opInfo(id uint64) *agentkitpb.Frame {
	return okFrame(id, &agentkitpb.Reply_Info{Info: &agentkitpb.InfoReply{
		Version: Version, Protocol: Protocol, Os: runtime.GOOS, Arch: runtime.GOARCH,
		Privileged: isPrivileged(), Root: a.root, Ops: supportedOps(),
		Interpreters: interpretInfo(),
	}})
}

func supportedOps() []string {
	return []string{
		"ping", "info", "net_ifaces",
		"exec", "job_list", "job_get", "job_kill",
		"file_stat", "file_list", "file_read", "file_write", "file_delete", "file_move", "file_copy",
		"file_open_read", "file_pull", "file_open_write", "file_close",
	}
}

// ---- frame helpers ----

func okFrame(id uint64, body any) *agentkitpb.Frame {
	r := &agentkitpb.Reply{Ok: true}
	switch b := body.(type) {
	case *agentkitpb.Reply_Ping:
		r.Body = b
	case *agentkitpb.Reply_Info:
		r.Body = b
	case *agentkitpb.Reply_NetIfaces:
		r.Body = b
	case *agentkitpb.Reply_Shutdown:
		r.Body = b
	case *agentkitpb.Reply_Exec:
		r.Body = b
	case *agentkitpb.Reply_JobList:
		r.Body = b
	case *agentkitpb.Reply_JobGet:
		r.Body = b
	case *agentkitpb.Reply_FileStat:
		r.Body = b
	case *agentkitpb.Reply_FileList:
		r.Body = b
	case *agentkitpb.Reply_FileRead:
		r.Body = b
	case *agentkitpb.Reply_FileWrite:
		r.Body = b
	case *agentkitpb.Reply_FileDelete:
		r.Body = b
	case *agentkitpb.Reply_FileMove:
		r.Body = b
	case *agentkitpb.Reply_FileCopy:
		r.Body = b
	case *agentkitpb.Reply_FileOpen:
		r.Body = b
	case *agentkitpb.Reply_FileClose:
		r.Body = b
	case nil:
		// no body (e.g. ping/kill ack)
	default:
		panic(fmt.Sprintf("okFrame: unhandled body %T", body))
	}
	return &agentkitpb.Frame{Id: id, Msg: &agentkitpb.Frame_Reply{Reply: r}}
}

func errFrame(id uint64, code, msg string) *agentkitpb.Frame {
	return &agentkitpb.Frame{Id: id, Msg: &agentkitpb.Frame_Reply{Reply: &agentkitpb.Reply{
		Ok: false, Error: &agentkitpb.Error{Code: code, Message: msg}}}}
}
