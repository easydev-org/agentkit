// The JOB model: an Exec starts a job and is acknowledged at once. The job runs in its OWN process
// group, writing stdout+stderr to a temp FILE (not a pipe). Running to a file is what makes a
// backgrounded grandchild harmless: os/exec only has to wait for the direct child (the shell) to
// exit, and a `nohup ... &` child that inherits the write end cannot stall it, because there is no
// pipe whose EOF the parent waits on.

package server

import (
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
)

// maxJobReply caps the output read back in one job_get. The job keeps writing to its file; a caller
// tails the rest with `since`. output_bytes always reports the true length.
const maxJobReply = 8 << 20

type job struct {
	id         string
	name       string
	command    string
	pid        int
	started    time.Time
	path       string // the output file
	scriptPath string // the temp script, when the job was a `script`

	cap *capWriter // owns the file writes; its truncated flag is authoritative

	mu    sync.Mutex
	state string // "running" | "exited" | "killed"
	exit  int
	ended time.Time
	done  chan struct{} // closed when the job is no longer running
}

func (a *Agent) opExec(id uint64, b *agentkitpb.ExecRequest) *agentkitpb.Frame {
	// Exactly one of shell / argv / script.
	kinds := 0
	if b.GetShell() != "" {
		kinds++
	}
	if len(b.GetArgv()) > 0 {
		kinds++
	}
	if b.GetScript() != "" {
		kinds++
	}
	if kinds == 0 {
		return errFrame(id, "bad_body", "`exec` needs `shell`, `argv` or `script`")
	}
	if kinds > 1 {
		return errFrame(id, "bad_body", "`exec` takes only one of `shell`, `argv`, `script`")
	}

	var command string
	var scriptPath string // when a script was written, remove it when the job ends
	var argv []string
	switch {
	case b.GetScript() != "":
		// A whole program: write it with the interpreter's extension, then run it.
		if b.GetLang() == "" {
			return errFrame(id, "bad_body", "`script` needs `lang` (e.g. python3, node, bash)")
		}
		p, err := writeScript(a.outDir, b.GetLang(), b.GetScript())
		if err != nil {
			return errFrame(id, "no_interpreter", err.Error())
		}
		scriptPath = p
		argv = scriptCommand(p, b.GetLang(), b.GetArgs())
		if argv == nil {
			os.Remove(p)
			return errFrame(id, "no_interpreter", "language is not available: "+b.GetLang())
		}
		command = b.GetLang() + " " + filepath.Base(p)
	case len(b.GetArgv()) > 0:
		argv = append([]string{}, b.GetArgv()...)
		command = strings.Join(b.GetArgv(), " ")
	default:
		argv = append(shellPrefix(), b.GetShell())
		command = b.GetShell()
	}
	// sudo: run the WHOLE job as root (wrap in `sudo -E` so the caller's env, incl PATH, is preserved).
	// Unix only; on Windows the runner user already has the rights local work needs.
	if b.GetSudo() && runtime.GOOS != "windows" {
		argv = append([]string{"sudo", "-E"}, argv...)
		command = "sudo " + command
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	if b.GetCwd() != "" {
		cmd.Dir = a.resolve(b.GetCwd())
	}
	// Always hand the child a usable environment (an agent started by a bare `nohup`/service can lack
	// a PATH), then ADD the caller's env: overwrite a key it names, keep the rest. Appending after
	// shellEnv() means a later "K=V" wins for that key while PATH and everything else survives.
	cmd.Env = append(shellEnv(), b.GetEnv()...)

	f, err := os.CreateTemp(a.outDir, "agentkit-job-*")
	if err != nil {
		return errFrame(id, "bad_body", "creating the output file: "+err.Error())
	}
	// A job's stdout+stderr go through a capping writer, so a runaway command cannot fill the disk.
	cw := &capWriter{f: f, limit: a.maxBytes}
	cmd.Stdout, cmd.Stderr = cw, cw
	isolate(cmd) // its own process group, so a kill takes the whole tree

	if err := cmd.Start(); err != nil {
		f.Close()
		os.Remove(f.Name())
		if scriptPath != "" {
			os.Remove(scriptPath)
		}
		return errFrame(id, "bad_body", "starting the command: "+err.Error())
	}

	j := &job{
		id: a.nextJobID(), name: b.GetName(), command: command,
		pid: cmd.Process.Pid, started: time.Now(), path: f.Name(), scriptPath: scriptPath,
		state: "running", done: make(chan struct{}), cap: cw,
	}
	a.evictOldFinished()
	a.mu.Lock()
	a.jobs[j.id] = j
	a.mu.Unlock()

	go func() {
		err := cmd.Wait()
		f.Close()
		if scriptPath != "" {
			os.Remove(scriptPath)
		}
		j.mu.Lock()
		if j.state == "running" { // a kill may have set "killed" already
			j.state = "exited"
			j.exit = exitCode(err)
		}
		j.ended = time.Now()
		j.mu.Unlock()
		close(j.done)
		a.evictOldFinished()
	}()

	if b.GetTimeoutMs() > 0 {
		t := time.Duration(b.GetTimeoutMs()) * time.Millisecond
		go func() {
			select {
			case <-j.done:
			case <-time.After(t):
				j.kill()
			}
		}()
	}

	return okFrame(id, &agentkitpb.Reply_Exec{Exec: &agentkitpb.ExecReply{JobId: j.id, Pid: int64(j.pid)}})
}

func (a *Agent) opJobList(id uint64) *agentkitpb.Frame {
	a.mu.Lock()
	jobs := make([]*job, 0, len(a.jobs))
	for _, j := range a.jobs {
		jobs = append(jobs, j)
	}
	a.mu.Unlock()

	out := &agentkitpb.JobListReply{}
	for _, j := range jobs {
		info := j.info(0, false)
		info.Output = "" // a listing is metadata only
		out.Jobs = append(out.Jobs, info)
	}
	return okFrame(id, &agentkitpb.Reply_JobList{JobList: out})
}

func (a *Agent) opJobGet(id uint64, b *agentkitpb.JobGetRequest) *agentkitpb.Frame {
	j := a.getJob(b.GetJobId())
	if j == nil {
		return errFrame(id, "no_job", "no job "+b.GetJobId())
	}
	if b.GetWait() {
		<-j.done
	}
	return okFrame(id, &agentkitpb.Reply_JobGet{JobGet: &agentkitpb.JobReply{Job: j.info(b.GetSince(), true)}})
}

func (a *Agent) opJobKill(id uint64, b *agentkitpb.JobKillRequest) *agentkitpb.Frame {
	j := a.getJob(b.GetJobId())
	if j == nil {
		return errFrame(id, "no_job", "no job "+b.GetJobId())
	}
	j.kill()
	return okFrame(id, nil)
}

func (a *Agent) getJob(id string) *job {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.jobs[id]
}

// info snapshots the job, reading output from `since` (capped at maxJobReply when withOutput).
func (j *job) info(since int64, withOutput bool) *agentkitpb.JobInfo {
	j.mu.Lock()
	st, code, pid, ended := j.state, j.exit, j.pid, j.ended
	j.mu.Unlock()

	info := &agentkitpb.JobInfo{
		JobId: j.id, Name: j.name, Command: j.command, State: st, Exit: int32(code),
		StartedUnix: j.started.Unix(), Pid: int64(pid),
	}
	if j.cap != nil {
		info.Truncated = j.cap.truncated
	}
	if !ended.IsZero() {
		info.EndedUnix = ended.Unix()
	}
	if !withOutput {
		return info
	}

	if f, err := os.Open(j.path); err == nil {
		defer f.Close()
		if fi, e := f.Stat(); e == nil {
			info.OutputBytes = fi.Size()
		}
		if since < 0 {
			since = 0
		}
		if since < info.OutputBytes {
			if _, e := f.Seek(since, io.SeekStart); e == nil {
				b, _ := io.ReadAll(io.LimitReader(f, maxJobReply))
				info.Output = string(b)
				info.Truncated = info.Truncated || info.OutputBytes-since > int64(len(b))
			}
		}
	}
	return info
}

// kill stops a running job by killing its process group. State is set to "killed" BEFORE the kill so
// the Wait goroutine (which only promotes "running" -> "exited") cannot lose the race and record it
// as a normal exit.
func (j *job) kill() {
	j.mu.Lock()
	if j.state != "running" {
		j.mu.Unlock()
		return
	}
	j.state = "killed"
	j.exit = -1
	pid := j.pid
	j.mu.Unlock()
	killGroup(pid)
}

// nextJobID returns an id unique across the WHOLE agent process (not per connection), so a job keeps
// its identity across reconnects and two connections can never collide on "j2".
func (a *Agent) nextJobID() string {
	n := atomic.AddUint64(&a.jobSeq, 1)
	return "j" + strconv.FormatUint(n, 10)
}

func exitCode(err error) int {
	if err == nil {
		return 0
	}
	if ee, ok := err.(*exec.ExitError); ok {
		return ee.ExitCode()
	}
	return 127
}
