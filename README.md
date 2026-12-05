# agentkit

The transport-agnostic core of a **remote agent**: an agent process dials **out** to a host, and the
host runs commands on it, reads their output as it grows, stops them, and moves files — over whatever
carries bytes (a TCP link, a WebSocket relay, a pipe).

It is a library, not a product. Two packages are the whole thing:

| package | side | what it is |
|---|---|---|
| `server` | agent (inside the machine you control) | serves the protocol on one connection |
| `client` | host (your machine / a relay) | dials, starts jobs, tails output, moves files |
| `wire` | both | length-prefixed protobuf framing over any `io.Reader`/`io.Writer` |
| `ws` | both | a WebSocket adapter, so the same agent runs over a relay |
| `cmd/agentkit-agent` | agent | a reference agent binary: `-connect host:port` + reconnect |
| `protocol` | both | the `.proto` (generated Go is committed; builds need no protoc) |

## The model (and why it is shaped this way)

- **Jobs, not calls; and many at once.** `exec` starts a job and is acknowledged **at once** with its
  id; the command runs in its own goroutine and its own process, writing to its **own** file. The
  operator may have several tasks in flight at the same time — each is a separate stream keyed by its
  id, and nothing bleeds between them. A slow, chatty or `nohup … &`-backgrounded command never blocks
  the connection or the next request. (It is one stream **per job**; N concurrent jobs are N streams,
  which is why each has its own id and file rather than one shared log.)
- **Bounded output.** Because jobs run concurrently, each job's file is capped (`Options.MaxOutputBytes`,
  32 MiB default; the job is marked `truncated` and the excess discarded), and only the most recent
  `Options.MaxJobs` (100 default) finished jobs are kept — older ones are evicted and their files
  removed. A running job is never evicted.
- **Tail by byte offset.** `job_get` takes a `since` offset and returns only the bytes after it, so
  you watch a running job's partial output without re-receiving everything it has printed.
- **Kill the tree.** Each job runs in its own process group; `job_kill` takes the whole tree.
- **Output to a file, never a pipe.** That is what makes a backgrounded grandchild harmless: the agent
  only waits for the direct child (the shell) to exit, so there is no pipe whose EOF a `nohup … &`
  child can hold open forever.
- **Scripts, not just shell lines.** `exec` takes `script` + `lang` (python3, python, node, bash, sh,
  pwsh, powershell, ruby, perl, php): the agent writes the COMPLETE source to a temp file with the
  extension the interpreter needs (and, for node, CJK/ESM by content) and runs it with the interpreter
  plus any `args`. `info.interpreters` says which languages exist on that machine and their exact
  command and version, so a caller picks one that is actually there.
- **Extra environment.** `exec.env` is a list of `"K=V"` ADDED to the agent's environment (PATH and the
  rest are kept; a later key wins), never a replacement.
- **Interfaces, normalised.** `net_ifaces` returns every interface and address in one shape on every OS,
  so you never write `ip addr` / `ifconfig` / `ipconfig` parsers.
- **Files inline or streamed.** Small files travel in one `file_read`/`file_write`; large ones stream
  as `Chunk` frames (pull to download, pushed one-at-a-time with an ack to upload), so the agent holds
  one chunk in memory at any file size and verifies a `sha256` on the way in.
- **Transport-agnostic.** `wire` is varint-length + protobuf over an `io.ReadWriter`. TCP is the
  default; `ws` turns a WebSocket into the same `io.ReadWriter`. A relay that forwards binary messages
  needs no protocol change.

## Use

```sh
go run ./examples/tcp     # an agent and a host on loopback: a job, a tail, an upload, a download
```

Agent side (inside the machine you want to drive). The simplest form is the bundled binary:

```sh
agentkit-agent -connect host:port -token "$AGENTKIT_TOKEN"
```

Or embed it: `server.Run` dials out and reconnects with backoff, reusing the same `Agent`, so jobs
started before a drop are still queryable after the next connection:

```go
ag := server.New(server.Options{Token: os.Getenv("AGENTKIT_TOKEN")}) // Root defaults to cwd
ag.Run(ctx, func(ctx context.Context) (io.ReadWriter, error) {       // dial OUT (TCP, WS, pipe)
    return net.Dial("tcp", hostAddr)
}, server.RunOptions{})
```

Or serve a single already-open connection with `ag.Serve(wire.NewConn(conn))`.

Host side:

```go
c, _ := client.Dial(ctx, agentAddr, token)

id, _ := c.Start(ctx, "make -j8 2>&1")           // returns at once; the job keeps running
c.Follow(ctx, id, func(s string) { fmt.Print(s) }) // tails output by offset until it ends

// or send a whole program instead of a shell line:
py, _ := c.RunScript(ctx, "python3", "import sys\nprint(sys.argv[1:])\n", "a", "b")
c.Follow(ctx, py, func(s string) { fmt.Print(s) })

c.Upload(ctx, "in.bin", f)                        // streamed; returns the agent's sha256
c.Download(ctx, "out.bin", w)                     // streamed
```

Over a WebSocket relay, only the connection changes:

```go
ag.Serve(ws.Conn(wsConn))          // agent, on the WebSocket it dialled
c := client.New(ws.New(wsConn), token) // host, on the WebSocket the relay handed it
```

## Build, test

```sh
make test          # unit + end-to-end over real TCP loopback
make proto         # regenerate protocol/gen (only after editing the .proto)
```

CI runs `go vet`, the tests and a six-platform cross build.

## What it is not

- It is not an authentication or authorisation system. One shared token guards the connection; who may
  reach the agent is the transport's job (a relay that checks its own key, a VPN, loopback).
- It is not a sandbox. A job runs with the agent's OS permissions, and file paths are resolved from the
  agent's root but not jailed to it.
- It is not a scheduler or a fleet. One host, one agent, one connection — compose it into whatever
  fleet you need.

## Licence

Apache-2.0. See [LICENSE](LICENSE).
