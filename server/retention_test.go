package server

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/easydev-org/agentkit/client"
)

// pairOpts is pair() with explicit Agent options and a chosen output dir.
func pairOpts(t *testing.T, opts Options) (*client.Client, string, func()) {
	t.Helper()
	ln := listen(t)
	outDir := t.TempDir()
	opts.OutputDir = outDir
	ag := New(opts)
	go serveLoop(ag, ln)
	c := dial(t, ln.Addr().String(), opts.Token)
	return c, outDir, func() { c.Close(); ln.Close() }
}

// TestOutputCapTruncates proves a runaway command cannot grow its file without bound: with a small
// cap, the job is marked truncated and the file stays at the cap.
func TestOutputCapTruncates(t *testing.T) {
	dir := t.TempDir()
	ln := listen(t)
	ag := New(Options{Token: "t", OutputDir: dir, MaxOutputBytes: 4096})
	go serveLoop(ag, ln)
	defer ln.Close()
	c := dial(t, ln.Addr().String(), "t")
	defer c.Close()
	ctx := context.Background()

	// print ~1 MiB, far past the 4 KiB cap
	id, err := c.Start(ctx, "yes 0123456789 | head -c 1000000; echo DONE")
	if err != nil {
		t.Fatal(err)
	}
	j, err := c.Job(ctx, id, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if !j.Truncated {
		t.Fatalf("job not marked truncated (output_bytes=%d)", j.OutputBytes)
	}
	if j.OutputBytes > 4096+64 { // the file must not exceed the cap by more than one write
		t.Fatalf("output_bytes=%d exceeds the 4096 cap", j.OutputBytes)
	}
	// And the file on disk is bounded too.
	entries, _ := os.ReadDir(dir)
	var total int64
	for _, e := range entries {
		if fi, err := e.Info(); err == nil {
			total += fi.Size()
		}
	}
	if total > 8192 {
		t.Fatalf("job files total %d bytes, want <= ~4096", total)
	}
}

// TestFinishedJobsAreEvicted proves finished job records/files do not accumulate forever.
func TestFinishedJobsAreEvicted(t *testing.T) {
	dir := t.TempDir()
	ln := listen(t)
	ag := New(Options{Token: "t", OutputDir: dir, MaxJobs: 3})
	go serveLoop(ag, ln)
	defer ln.Close()
	c := dial(t, ln.Addr().String(), "t")
	defer c.Close()
	ctx := context.Background()

	var ids []string
	for i := 0; i < 8; i++ {
		id, err := c.Start(ctx, "echo job")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Job(ctx, id, 0, true); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
		time.Sleep(5 * time.Millisecond) // ensure distinct ended times for a deterministic eviction order
	}

	jobs, err := c.Jobs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobs) > 3 {
		t.Fatalf("%d finished jobs remembered, want <= 3", len(jobs))
	}
	// The most recent must still be there; the oldest should be gone.
	if _, err := c.Job(ctx, ids[len(ids)-1], 0, false); err != nil {
		t.Fatalf("newest job was evicted: %v", err)
	}
	if _, err := c.Job(ctx, ids[0], 0, false); err == nil {
		t.Fatalf("oldest job %s should have been evicted", ids[0])
	}
}

// TestOutputDirIsUsed proves job files land in Options.OutputDir, not the system temp dir.
func TestOutputDirIsUsed(t *testing.T) {
	c, dir, done := pairOpts(t, Options{Token: "t"})
	defer done()
	ctx := context.Background()
	id, err := c.Start(ctx, "echo placed")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Job(ctx, id, 0, true); err != nil {
		t.Fatal(err)
	}
	entries, _ := os.ReadDir(dir)
	found := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "agentkit-job-") && filepath.Ext(e.Name()) == "" {
			found++
		}
	}
	if found == 0 {
		t.Fatalf("no job file in OutputDir %s (entries=%v)", dir, entries)
	}
}
