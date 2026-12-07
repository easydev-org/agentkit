// SCRIPT execution: a caller may send a COMPLETE program (python / node / sh / bash / pwsh ...)
// instead of a one-line shell command. The agent writes it to a temp file with the extension the
// interpreter expects, then runs `<interp> <file> <args...>`.
//
// The set of languages is NOT hard-coded to "installed": the agent probes PATH for each interpreter
// (python3, python, node, bash, sh, pwsh, powershell, ruby, perl, php) and `info` reports what it
// found and the exact command, so a caller picks a `lang` that exists on that machine.

package server

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"

	agentkitpb "github.com/easydev-org/agentkit/protocol/gen"
)

// interpSpec is one script language: the name a caller sends, the executable candidates to look for
// on PATH, and the file extension to write the source to.
type interpSpec struct {
	lang string
	exes []string // in preference order; the first found wins
	ext  string
}

// scriptLangs is the vocabulary. Order is informational; `info` reports availability per entry.
var scriptLangs = []interpSpec{
	{"python3", []string{"python3"}, ".py"},
	{"python", []string{"python"}, ".py"},
	{"node", []string{"node", "nodejs"}, ".js"},
	{"bash", []string{"bash"}, ".sh"},
	{"sh", []string{"sh"}, ".sh"},
	{"pwsh", []string{"pwsh"}, ".ps1"},                               // PowerShell 7 (cross-platform)
	{"powershell", []string{"powershell", "powershell.exe"}, ".ps1"}, // Windows PowerShell
	{"cmd", []string{"cmd"}, ".bat"},                                 // Windows cmd.exe (a .bat script)
	{"ruby", []string{"ruby"}, ".rb"},
	{"perl", []string{"perl"}, ".pl"},
	{"php", []string{"php"}, ".php"},
}

// resolved is a language the agent can run: its spec and the exact executable found.
type resolved struct {
	spec interpSpec
	exe  string
}

var (
	probeOnce sync.Once
	probed    []resolved
	probeByID map[string]resolved
)

// probeInterpreters looks up each language ONCE (LookPath is cheap but not free) and caches it.
func probeInterpreters() []resolved {
	probeOnce.Do(func() {
		probeByID = map[string]resolved{}
		for _, sp := range scriptLangs {
			for _, exe := range sp.exes {
				if p, err := exec.LookPath(exe); err == nil {
					r := resolved{spec: sp, exe: p}
					probed = append(probed, r)
					probeByID[sp.lang] = r
					break
				}
			}
		}
	})
	return probed
}

// lookupInterpreter returns the resolved interpreter for a lang, or ok=false when it is not available.
func lookupInterpreter(lang string) (resolved, bool) {
	probeInterpreters()
	r, ok := probeByID[normalizeLang(lang)]
	// cmd.exe is Windows-only; never report it elsewhere even if a stray "cmd" is on PATH.
	if ok && r.spec.lang == "cmd" && runtime.GOOS != "windows" {
		return resolved{}, false
	}
	return r, ok
}

// normalizeLang folds the common aliases a caller might send.
func normalizeLang(lang string) string {
	l := strings.ToLower(strings.TrimSpace(lang))
	switch l {
	case "py", "python3.x":
		return "python3"
	case "js", "javascript", "nodejs":
		return "node"
	case "shell", "posix":
		return "sh"
	case "ps", "ps1":
		if runtime.GOOS == "windows" {
			return "powershell"
		}
		return "pwsh"
	}
	return l
}

// interpretInfo builds the `info` list: every known language, whether it exists here, and its version.
func interpretInfo() []*agentkitpb.Interpreter {
	out := make([]*agentkitpb.Interpreter, 0, len(scriptLangs))
	probeInterpreters()
	for _, sp := range scriptLangs {
		if sp.lang == "cmd" && runtime.GOOS != "windows" {
			continue
		}
		r, ok := probeByID[sp.lang]
		it := &agentkitpb.Interpreter{Lang: sp.lang, Available: ok}
		if ok {
			it.Command = r.exe
			it.Version = interpreterVersion(r.exe)
		}
		out = append(out, it)
	}
	return out
}

// interpreterVersion asks an interpreter for its version, best-effort. It is bounded and never fatal.
func interpreterVersion(exe string) string {
	// Each of these prints its version to stdout or stderr; try the usual flags.
	flags := [][]string{{"--version"}, {"-V"}, {"-v"}}
	for _, f := range flags {
		c := exec.Command(exe, f...)
		b, err := c.CombinedOutput()
		if err == nil && len(b) > 0 {
			s := strings.TrimSpace(string(b))
			if i := strings.IndexByte(s, '\n'); i > 0 {
				s = s[:i]
			}
			return s
		}
	}
	return ""
}

// nodeExtension picks the file extension a Node source needs, so the caller does not have to think
// about module systems: a source that uses `require(...)` is CommonJS (.cjs), one that uses
// `import`/`export` is ESM (.mjs), anything else is the default .js (CommonJS).
func nodeExtension(source string) string {
	esm := false
	for _, line := range strings.Split(source, "\n") {
		t := strings.TrimSpace(line)
		if strings.HasPrefix(t, "import ") || strings.HasPrefix(t, "export ") ||
			strings.HasPrefix(t, "import{") || strings.HasPrefix(t, "export{") {
			esm = true
		}
	}
	if esm {
		return ".mjs"
	}
	if strings.Contains(source, "require(") || strings.Contains(source, "module.exports") {
		return ".cjs"
	}
	return ".js"
}

// writeScript writes the script source to a temp file with the language's extension and returns its
// path. The caller removes it when the job ends.
func writeScript(dir, lang, source string) (string, error) {
	sp, ok := lookupInterpreter(lang)
	if !ok {
		return "", &scriptError{lang: lang}
	}
	ext := sp.spec.ext
	if sp.spec.lang == "node" {
		ext = nodeExtension(source)
	}
	f, err := os.CreateTemp(dir, "agentkit-script-*"+ext)
	if err != nil {
		return "", err
	}
	if _, err := f.WriteString(source); err != nil {
		f.Close()
		os.Remove(f.Name())
		return "", err
	}
	if err := f.Close(); err != nil {
		os.Remove(f.Name())
		return "", err
	}
	// Executable bit so `<interp> file` and (for sh) a shebang both work.
	_ = os.Chmod(f.Name(), 0o755)
	return f.Name(), nil
}

type scriptError struct{ lang string }

func (e *scriptError) Error() string {
	var have []string
	for _, r := range probeInterpreters() {
		have = append(have, r.spec.lang)
	}
	return "language " + strconv.Quote(e.lang) + " is not available on this agent (have: " +
		strings.Join(have, ", ") + ")"
}

// scriptCommand is the argv for a script job: the interpreter, the script file, then the extra args.
func scriptCommand(scriptPath, lang string, extra []string) []string {
	r, ok := lookupInterpreter(lang)
	if !ok {
		return nil
	}
	argv := []string{r.exe}
	// PowerShell wants -File for a script path; the others take the file directly.
	base := strings.ToLower(filepath.Base(r.exe))
	if strings.HasPrefix(base, "pwsh") || strings.HasPrefix(base, "powershell") {
		argv = append(argv, "-NoProfile", "-ExecutionPolicy", "Bypass", "-File")
	}
	if strings.HasPrefix(base, "cmd") {
		// cmd.exe runs a batch FILE via: cmd /d /s /c "<file>"
		argv = append(argv, "/d", "/s", "/c")
	}
	argv = append(argv, scriptPath)
	argv = append(argv, extra...)
	return argv
}
