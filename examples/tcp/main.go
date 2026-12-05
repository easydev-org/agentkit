// Command agentkit-demo runs an agent and a host over TCP loopback, on one machine, so you can see
// the whole model without any infrastructure:
//
//	go run ./examples/tcp
//
// It starts a job (a shell line), tails its output as it grows, then does a streamed file upload and
// download and verifies the sha256 the agent computed.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"log"
	"net"
	"os"
	"time"

	"github.com/easydev-org/agentkit/client"
	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
	"github.com/easydev-org/agentkit/server"
	"github.com/easydev-org/agentkit/wire"
)

func main() {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	defer ln.Close()

	root, _ := os.MkdirTemp("", "agentkit-demo-*")
	defer os.RemoveAll(root)

	ag := server.New(server.Options{Token: "demo", Root: root})
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go ag.Serve(wire.NewConn(nc))
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	c, err := client.Dial(ctx, ln.Addr().String(), "demo")
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	info, _ := c.Info(ctx)
	fmt.Printf("agent: %s/%s protocol=%d root=%s\n", info.GetOs(), info.GetArch(), info.GetProtocol(), info.GetRoot())

	// 1. a job runs asynchronously; tail its output by id.
	id, err := c.Start(ctx, "for i in 1 2 3; do echo tick $i; sleep 1; done")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("job %s started\n", id)
	final, err := c.Follow(ctx, id, func(s string) { fmt.Print(s) })
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("job %s %s (exit %d)\n", id, final.State, final.Exit)

	// 1b. a COMPLETE script (not a shell line): send the program, the agent runs it with the right
	//     interpreter. `Interpreters` says what this machine has.
	for _, in := range info.GetInterpreters() {
		if in.GetAvailable() {
			fmt.Printf("interpreter %-10s %s\n", in.GetLang(), in.GetVersion())
		}
	}
	if py := pickInterpreter(info, "python3", "python"); py != "" {
		sid, err := c.RunScript(ctx, py, "import sys\nprint('script args:', sys.argv[1:])\n", "one", "two")
		if err != nil {
			log.Fatal(err)
		}
		sj, _ := c.Follow(ctx, sid, func(s string) { fmt.Print(s) })
		fmt.Printf("script job %s %s (exit %d)\n", sid, sj.State, sj.Exit)
	}

	// 1c. env is added (PATH kept); net_ifaces is one shape on every OS.
	eid, _ := c.StartOpts(ctx, &agentkitpb.ExecRequest{Shell: "echo GREETING=$GREETING",
		Env: []string{"GREETING=hello-from-host"}})
	ej, _ := c.Job(ctx, eid, 0, true)
	fmt.Print(ej.GetOutput())
	if ifs, err := c.NetIfaces(ctx); err == nil && len(ifs) > 0 {
		fmt.Printf("net_ifaces: %d interfaces, first=%s up=%v\n",
			len(ifs), ifs[0].GetName(), hasFlag(ifs[0], "up"))
	}

	// 2. streamed upload, checksummed by the agent; then download and compare.
	payload := bytes.Repeat([]byte("agentkit\n"), 400000) // ~3.6 MiB, spans chunks
	got, err := c.Upload(ctx, "blob.bin", bytes.NewReader(payload))
	if err != nil {
		log.Fatal(err)
	}
	want := sha256.Sum256(payload)
	fmt.Printf("uploaded %d bytes, agent sha256 matches: %v\n", len(payload), bytes.Equal(got, want[:]))

	var buf bytes.Buffer
	n, err := c.Download(ctx, "blob.bin", &buf)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("downloaded %d bytes, identical: %v\n", n, bytes.Equal(buf.Bytes(), payload))
}

func pickInterpreter(info *agentkitpb.InfoReply, langs ...string) string {
	for _, want := range langs {
		for _, in := range info.GetInterpreters() {
			if in.GetLang() == want && in.GetAvailable() {
				return want
			}
		}
	}
	return ""
}

func hasFlag(i *agentkitpb.NetIface, name string) bool {
	for _, f := range i.GetFlags() {
		if f == name {
			return true
		}
	}
	return false
}
