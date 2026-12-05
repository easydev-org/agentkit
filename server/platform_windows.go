//go:build windows

package server

import (
	"os"
	"os/exec"
	"strconv"
	"syscall"
)

// shellPrefix is the argv prefix a `shell` line is appended to: `cmd /d /s /c <line>`.
func shellPrefix() []string { return []string{"cmd.exe", "/d", "/s", "/c"} }

// shellEnv is os.Environ(): a Windows service always has a usable PATH (SystemRoot\System32).
func shellEnv() []string { return os.Environ() }

// isolate hides the console window a child would otherwise flash; Windows has no portable process
// group, so a kill uses taskkill /T (which walks the tree).
func isolate(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
}

// killGroup terminates the job's whole process tree.
func killGroup(pid int) {
	if pid > 0 {
		_ = exec.Command("taskkill.exe", "/F", "/T", "/PID", strconv.Itoa(pid)).Run()
	}
}

func isPrivileged() bool { return true }
