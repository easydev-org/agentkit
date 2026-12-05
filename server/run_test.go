package server

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/easydev-org/agentkit/client"
	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
)

// TestExecEnvIsAddedNotReplacing proves `env` is ADDED to the agent's environment: a caller key is
// visible inside the job, and PATH (which the agent provides) still works.
func TestExecEnvIsAddedNotReplacing(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	id, err := c.StartOpts(ctx, &agentkitpb.ExecRequest{
		Shell: `echo "foo=$FOO path_ok=$(command -v sh >/dev/null && echo yes || echo no)"; echo "bar=$BAR"`,
		Env:   []string{"FOO=hello", "BAR=world"},
	})
	if err != nil {
		t.Fatal(err)
	}
	j, err := c.Job(ctx, id, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(j.Output, "foo=hello") || !strings.Contains(j.Output, "bar=world") {
		t.Fatalf("caller env not visible: %q", j.Output)
	}
	if !strings.Contains(j.Output, "path_ok=yes") {
		t.Fatalf("PATH was lost when adding env: %q", j.Output)
	}
}

// TestExecEnvLaterWins: a later entry for the same key overrides an earlier one.
func TestExecEnvLaterWins(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()
	id, err := c.StartOpts(ctx, &agentkitpb.ExecRequest{
		Shell: "echo $K", Env: []string{"K=first", "K=second"},
	})
	if err != nil {
		t.Fatal(err)
	}
	j, _ := c.Job(ctx, id, 0, true)
	if strings.TrimSpace(j.Output) != "second" {
		t.Fatalf("got %q, want second", j.Output)
	}
}

// TestNetIfaces returns at least one interface with a name, and a loopback among them on any sane host.
func TestNetIfaces(t *testing.T) {
	c, done := pair(t)
	defer done()
	ifaces, err := c.NetIfaces(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(ifaces) == 0 {
		t.Fatal("no interfaces returned")
	}
	sawLoop := false
	for _, i := range ifaces {
		if i.GetName() == "" {
			t.Fatalf("interface with no name: %+v", i)
		}
		for _, f := range i.GetFlags() {
			if f == "loopback" {
				sawLoop = true
			}
		}
		// Every address must be labelled ipv4 or ipv6.
		for _, a := range i.GetAddresses() {
			if a.GetType() != "ipv4" && a.GetType() != "ipv6" {
				t.Fatalf("address %q has type %q", a.GetIp(), a.GetType())
			}
		}
	}
	if !sawLoop {
		t.Log("no loopback flag seen (unusual, but not fatal)")
	}
}

// TestRunReconnectsAndKeepsJobs proves server.Run dials out, reconnects after the host drops the
// connection, and that a job started on the first connection is still queryable on the second.
func TestRunReconnectsAndKeepsJobs(t *testing.T) {
	// The HOST listens; the AGENT dials out (server.Run) and serves one connection. The host accepts,
	// wraps it in a client, and drives it. Dropping the connection must make the agent dial again, and
	// the same Agent must keep the job started on the first connection.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	ag := New(Options{Token: "t", Root: t.TempDir()})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go ag.Run(ctx, func(ctx context.Context) (io.ReadWriter, error) {
		var d net.Dialer
		return d.DialContext(ctx, "tcp", ln.Addr().String())
	}, RunOptions{MinBackoff: 20 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
		Logf: func(string, ...any) {}})

	accept := func() *client.Client {
		type result struct {
			c   net.Conn
			err error
		}
		ch := make(chan result, 1)
		go func() { c, err := ln.Accept(); ch <- result{c, err} }()
		select {
		case r := <-ch:
			if r.err != nil {
				t.Fatalf("accept: %v", r.err)
			}
			return client.New(r.c, "t")
		case <-time.After(5 * time.Second):
			t.Fatal("agent did not dial in")
			return nil
		}
	}

	// first session
	c1 := accept()
	id, err := c1.Start(ctx, "echo from-first-session")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c1.Job(ctx, id, 0, true); err != nil {
		t.Fatal(err)
	}

	// drop the connection; Run must reconnect and the SAME Agent keeps the job.
	c1.Close()
	c2 := accept()
	defer c2.Close()

	j, err := c2.Job(ctx, id, 0, false)
	if err != nil {
		t.Fatalf("job from the first session is gone after reconnect: %v", err)
	}
	if !strings.Contains(j.Output, "from-first-session") {
		t.Fatalf("output = %q", j.Output)
	}
}

// TestJobIDsAreUniqueAcrossConnections proves a job id never repeats even when each connection is a
// fresh client (the ghactrl case: one CLI process per command). A per-frame id would collide on "j2".
func TestJobIDsAreUniqueAcrossConnections(t *testing.T) {
	ln := listen(t)
	ag := New(Options{Token: "t", Root: t.TempDir()})
	go serveLoop(ag, ln)
	defer ln.Close()

	seen := map[string]bool{}
	for i := 0; i < 5; i++ {
		c := dial(t, ln.Addr().String(), "t") // a NEW connection each time
		ctx := context.Background()
		id, err := c.Start(ctx, "echo once")
		if err != nil {
			t.Fatal(err)
		}
		if seen[id] {
			t.Fatalf("job id %q reused across connections", id)
		}
		seen[id] = true
		c.Close()
	}
}
