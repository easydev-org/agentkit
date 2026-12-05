package server

import (
	"bytes"
	"crypto/sha256"
	"net"
	"strings"
	"testing"
	"time"

	"context"

	"github.com/easydev-org/agentkit/client"
	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
)

// pair starts an Agent over a real TCP loopback and returns a connected client.
func pair(t *testing.T) (*client.Client, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	ag := New(Options{Token: "tok", Root: root})
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			go ag.Serve(wireConn(nc))
		}
	}()
	c, err := client.Dial(context.Background(), ln.Addr().String(), "tok")
	if err != nil {
		ln.Close()
		t.Fatal(err)
	}
	return c, func() { c.Close(); ln.Close() }
}

func TestPingAndInfo(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()
	if err := c.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	info, err := c.Info(ctx)
	if err != nil {
		t.Fatalf("info: %v", err)
	}
	if info.Protocol != 1 {
		t.Fatalf("protocol = %d", info.Protocol)
	}
	if len(info.Ops) == 0 {
		t.Fatal("info listed no ops")
	}
}

func TestJobAsyncAndOffsetTail(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	id, err := c.StartOpts(ctx, &agentkitpb.ExecRequest{
		Shell: "echo one; sleep 1; echo two; exit 3"})
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	if id == "" {
		t.Fatal("no job id")
	}

	// Immediately: running, maybe partial output.
	j, err := c.Job(ctx, id, 0, false)
	if err != nil {
		t.Fatalf("job: %v", err)
	}
	if j.State != "running" && j.State != "exited" {
		t.Fatalf("state = %q", j.State)
	}

	// Wait for exit and read from the start.
	j, err = c.Job(ctx, id, 0, true)
	if err != nil {
		t.Fatalf("job wait: %v", err)
	}
	if j.State != "exited" || j.Exit != 3 {
		t.Fatalf("state=%q exit=%d", j.State, j.Exit)
	}
	if !strings.Contains(j.Output, "one") || !strings.Contains(j.Output, "two") {
		t.Fatalf("output = %q", j.Output)
	}

	// byte offset: from len("one\n") the reply must be exactly the rest.
	tail, err := c.Job(ctx, id, int64(len("one\n")), false)
	if err != nil {
		t.Fatalf("job since: %v", err)
	}
	if tail.Output != j.Output[len("one\n"):] {
		t.Fatalf("since output = %q, want %q", tail.Output, j.Output[len("one\n"):])
	}
}

func TestSlowJobDoesNotBlockOthers(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	slow, err := c.Start(ctx, "sleep 2")
	if err != nil {
		t.Fatal(err)
	}
	// right after starting the slow job, a fast command must answer quickly.
	begin := time.Now()
	fast, err := c.Start(ctx, "echo hi")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Job(ctx, fast, 0, true); err != nil {
		t.Fatal(err)
	}
	if time.Since(begin) > 1500*time.Millisecond {
		t.Fatalf("fast job waited %v behind the slow one", time.Since(begin))
	}
	_ = slow
}

func TestBackgroundReturnsAtOnce(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	begin := time.Now()
	id, err := c.Start(ctx, `nohup sh -c 'sleep 30; echo done' >/dev/null 2>&1 & echo launched`)
	if err != nil {
		t.Fatal(err)
	}
	j, err := c.Job(ctx, id, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(begin) > 3*time.Second {
		t.Fatalf("backgrounded command took %v", time.Since(begin))
	}
	if !strings.Contains(j.Output, "launched") {
		t.Fatalf("output = %q", j.Output)
	}
}

func TestJobKill(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()
	id, err := c.Start(ctx, "sleep 30")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(ctx, id); err != nil {
		t.Fatal(err)
	}
	j, err := c.Job(ctx, id, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if j.State != "killed" {
		t.Fatalf("state = %q, want killed", j.State)
	}
}

func TestFileSmallOps(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	if err := c.Write(ctx, "a/b.txt", []byte("hello"), 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	b, err := c.Read(ctx, "a/b.txt")
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(b) != "hello" {
		t.Fatalf("read = %q", b)
	}
	st, err := c.Stat(ctx, "a/b.txt")
	if err != nil || st.Size != 5 {
		t.Fatalf("stat = %+v err %v", st, err)
	}
	ls, err := c.List(ctx, "a", 1)
	if err != nil || len(ls.Entries) != 1 || ls.Entries[0].Name != "b.txt" {
		t.Fatalf("list = %+v err %v", ls, err)
	}
}

func TestFileStreamedRoundTrip(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	// 10 MiB pseudo-random payload, so multiple chunks are exercised.
	payload := make([]byte, 10<<20)
	for i := range payload {
		payload[i] = byte(i*31 + 7)
	}
	want := sha256.Sum256(payload)
	got, err := c.Upload(ctx, "big.bin", bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	if !bytes.Equal(got, want[:]) {
		t.Fatalf("agent sha256 = %x, want %x", got, want)
	}

	var buf bytes.Buffer
	n, err := c.Download(ctx, "big.bin", &buf)
	if err != nil {
		t.Fatalf("download: %v", err)
	}
	if n != int64(len(payload)) || !bytes.Equal(buf.Bytes(), payload) {
		t.Fatalf("downloaded %d bytes, equal=%v", n, bytes.Equal(buf.Bytes(), payload))
	}
}
