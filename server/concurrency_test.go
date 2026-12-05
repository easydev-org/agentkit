package server

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/easydev-org/agentkit/client"
	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
)

// TestManyConcurrentJobsDoNotCross proves the core requirement: the operator sends SEVERAL tasks at
// once, the agent runs each in its own goroutine/process writing to its own file, and each task's
// output comes back under its own id — nothing bleeds into another task's stream.
func TestManyConcurrentJobsDoNotCross(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	const n = 12
	ids := make([]string, n)
	// Start all n jobs back-to-back WITHOUT waiting: they must all be in flight at once.
	start := time.Now()
	for i := 0; i < n; i++ {
		// Each job prints its own marker 5 times; a crossed stream would show another marker.
		line := fmt.Sprintf(`for k in 1 2 3 4 5; do echo "MARK-%02d-$k"; done`, i)
		id, err := c.Start(ctx, line)
		if err != nil {
			t.Fatalf("start %d: %v", i, err)
		}
		ids[i] = id
	}
	// 12 trivial jobs, if serialized naively they'd still be fast; assert they were started quickly.
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("starting %d jobs took %v (should be near-instant; exec must not block)", n, d)
	}

	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			j, err := c.Job(ctx, ids[i], 0, true)
			if err != nil {
				errs <- fmt.Errorf("job %d: %w", i, err)
				return
			}
			if j.State != "exited" || j.Exit != 0 {
				errs <- fmt.Errorf("job %d state=%s exit=%d", i, j.State, j.Exit)
				return
			}
			// Exactly this job's 5 markers, and NO other job's marker.
			for k := 1; k <= 5; k++ {
				want := fmt.Sprintf("MARK-%02d-%d", i, k)
				if !strings.Contains(j.Output, want) {
					errs <- fmt.Errorf("job %d missing %q in %q", i, want, j.Output)
					return
				}
			}
			for other := 0; other < n; other++ {
				if other == i {
					continue
				}
				if strings.Contains(j.Output, fmt.Sprintf("MARK-%02d-", other)) {
					errs <- fmt.Errorf("job %d output contains job %d's marker: %q", i, other, j.Output)
					return
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}

// TestConcurrentJobsOverlapInTime proves they really run AT THE SAME TIME (not one after another):
// five 1-second sleeps started together must all finish in ~1s, not ~5s.
func TestConcurrentJobsOverlapInTime(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	const n = 5
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		id, err := c.Start(ctx, "sleep 1")
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	begin := time.Now()
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			if _, err := c.Job(ctx, id, 0, true); err != nil {
				t.Error(err)
			}
		}(ids[i])
	}
	wg.Wait()
	elapsed := time.Since(begin)
	// Serialized would be ~5s; overlapped is ~1s. Allow a generous margin for CI.
	if elapsed > 2500*time.Millisecond {
		t.Fatalf("%d one-second jobs took %v: they ran one after another, not concurrently", n, elapsed)
	}
}

// TestKillOneJobLeavesOthersRunning: killing one task must not touch another still running.
func TestKillOneJobLeavesOthersRunning(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	victim, err := c.Start(ctx, "sleep 30")
	if err != nil {
		t.Fatal(err)
	}
	survivor, err := c.Start(ctx, "sleep 30")
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Kill(ctx, victim); err != nil {
		t.Fatal(err)
	}
	v, err := c.Job(ctx, victim, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if v.State != "killed" {
		t.Fatalf("victim state = %q, want killed", v.State)
	}
	// The survivor must still be running.
	s, err := c.Job(ctx, survivor, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if s.State != "running" {
		t.Fatalf("survivor state = %q, want running (kill crossed into another job)", s.State)
	}
	_ = c.Kill(ctx, survivor)
	_ = agentkitpb.JobInfo{}
	_ = client.Error{}
}
