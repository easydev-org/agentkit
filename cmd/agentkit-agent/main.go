// Command agentkit-agent is a small, self-contained agent binary: it dials OUT to a host and serves
// the agentkit protocol, reconnecting forever. It is the reference for "how to run an agent"; embed
// server.New + server.Run if you need a custom transport or extra wiring.
//
//	agentkit-agent -connect host:port -token SECRET [-root DIR] [-output-dir DIR]
//
// Every flag falls back to an environment variable, which is how a systemd unit, a container, or a
// cloud-init snippet usually passes it:
//
//	-connect     AGENTKIT_CONNECT   host:port to dial OUT to (required)
//	-token       AGENTKIT_TOKEN     shared secret presented on every request ("" disables the check)
//	-root        AGENTKIT_ROOT      base directory for relative paths ("" => cwd)
//	-output-dir  AGENTKIT_OUTPUT    where job output files live ("" => os.TempDir)
//	-max-output  AGENTKIT_MAX_OUTPUT  per-job byte cap (default 32 MiB)
//	-max-jobs    AGENTKIT_MAX_JOBS    finished jobs kept (default 100)
package main

import (
	"context"
	"flag"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/easydev-org/agentkit/server"
)

var version = "dev"

func main() {
	connect := flag.String("connect", os.Getenv("AGENTKIT_CONNECT"),
		"host:port to dial OUT to (required)")
	token := flag.String("token", os.Getenv("AGENTKIT_TOKEN"),
		"shared secret presented on every request; empty disables the check")
	root := flag.String("root", os.Getenv("AGENTKIT_ROOT"),
		"base directory for relative paths; empty => cwd")
	outDir := flag.String("output-dir", os.Getenv("AGENTKIT_OUTPUT"),
		"where job output files live; empty => os.TempDir()")
	maxOutput := flag.Int64("max-output", 0,
		"per-job captured-output byte cap (0 => 32 MiB)")
	maxJobs := flag.Int("max-jobs", 0,
		"how many finished jobs to keep (0 => 100)")
	showVersion := flag.Bool("version", false, "print the version and exit")
	flag.Parse()

	if *showVersion {
		log.Printf("agentkit-agent %s (protocol %d)", version, server.Protocol)
		return
	}
	if *connect == "" {
		log.Fatal("agentkit-agent: -connect host:port is required (AGENTKIT_CONNECT)")
	}
	if _, _, err := net.SplitHostPort(*connect); err != nil {
		log.Fatalf("agentkit-agent: -connect needs host:port, got %q: %v", *connect, err)
	}

	agent := server.New(server.Options{
		Token: *token, Root: *root, OutputDir: *outDir,
		MaxOutputBytes: *maxOutput, MaxJobs: *maxJobs,
	})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	dial := func(ctx context.Context) (io.ReadWriter, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", *connect)
	}

	log.Printf("agentkit-agent %s starting; dialing %s", version, *connect)
	if err := agent.Run(ctx, dial, server.RunOptions{}); err != nil && ctx.Err() == nil {
		log.Fatalf("agentkit-agent: %v", err)
	}
}
