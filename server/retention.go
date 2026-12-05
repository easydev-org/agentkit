// Output retention for jobs — because several jobs run at once, each writing its OWN file. Without a
// bound, N concurrent commands can fill the disk (a stray `yes`, a very chatty build), and finished
// jobs' files would accumulate forever. Two independent bounds keep it safe:
//
//   1. PER-JOB byte cap — a job's file stops growing at maxOutputBytes; the job is marked truncated
//      and the excess is discarded (the command keeps running; only its captured output is capped);
//   2. FINISHED-job count cap — at most maxJobs finished jobs are kept; the oldest finished ones are
//      evicted (record forgotten, file removed) beyond the limit.
//
// A running job is never evicted.

package server

import (
	"os"
	"sort"
	"time"
)

// defaultOutputBytes / defaultMaxJobs are the caps when Options leaves them at 0.
const (
	defaultOutputBytes int64 = 32 << 20 // 32 MiB of output per job
	defaultMaxJobs     int   = 100      // finished jobs remembered
)

// capWriter writes to a file but stops at limit, recording that it truncated. It is a job's stdout and
// stderr, so a runaway command cannot grow its file without bound.
type capWriter struct {
	f         *os.File
	limit     int64
	written   int64
	truncated bool
}

func (w *capWriter) Write(p []byte) (int, error) {
	if w.written >= w.limit {
		w.truncated = true
		return len(p), nil // accept and discard: the child sees success, we stop storing
	}
	if room := w.limit - w.written; int64(len(p)) > room {
		n, err := w.f.Write(p[:room])
		w.written += int64(n)
		w.truncated = true
		return len(p), err // report the rest as written so the child does not fail on a short write
	}
	n, err := w.f.Write(p)
	w.written += int64(n)
	return n, err
}

// evictOldFinished keeps at most maxJobs finished jobs, deleting the oldest ones' files. It is safe to
// call at any time; a running job is never touched.
func (a *Agent) evictOldFinished() {
	type snap struct {
		j     *job
		ended time.Time
		path  string
	}
	a.mu.Lock()
	var finished []snap
	for _, j := range a.jobs {
		j.mu.Lock()
		if j.state != "running" {
			finished = append(finished, snap{j: j, ended: j.ended, path: j.path})
		}
		j.mu.Unlock()
	}
	limit := a.maxJobs
	a.mu.Unlock()

	if len(finished) <= limit {
		return
	}
	sort.Slice(finished, func(i, k int) bool { return finished[i].ended.Before(finished[k].ended) })
	for i := 0; i < len(finished)-limit; i++ {
		s := finished[i]
		a.mu.Lock()
		delete(a.jobs, s.j.id)
		a.mu.Unlock()
		if s.path != "" {
			_ = os.Remove(s.path)
		}
	}
}
