//go:build !windows

package server

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
)

// shellPrefix is the argv prefix a `shell` line is appended to. It is chosen by what EXISTS, so one
// static binary serves Linux, the BSDs, illumos and Android (/system/bin/sh) alike.
func shellPrefix() []string {
	for _, sh := range []string{"/bin/sh", "/system/bin/sh", "/usr/bin/sh"} {
		if fi, err := os.Stat(sh); err == nil && !fi.IsDir() {
			return []string{sh, "-c"}
		}
	}
	return []string{"/bin/sh", "-c"}
}

// shellEnv returns the environment a `shell` line runs with, ensuring a usable PATH even when the
// agent was started by a bare `nohup` with none.
func shellEnv() []string {
	env := os.Environ()
	for _, e := range env {
		if len(e) > 5 && e[:5] == "PATH=" {
			return env
		}
	}
	var dirs []string
	for _, d := range []string{"/system/bin", "/system/xbin", "/vendor/bin", "/product/bin",
		"/run/current-system/sw/bin", "/usr/local/sbin", "/usr/local/bin", "/usr/sbin", "/usr/bin",
		"/sbin", "/bin"} {
		if fi, err := os.Stat(d); err == nil && fi.IsDir() {
			dirs = append(dirs, d)
		}
	}
	if len(dirs) == 0 {
		return env
	}
	path := ""
	for i, d := range dirs {
		if i > 0 {
			path += string(filepath.ListSeparator)
		}
		path += d
	}
	return append(env, "PATH="+path)
}

// isolate puts the command in its OWN process group, so a kill takes every child it spawned.
func isolate(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
}

// killGroup kills the whole process group started by isolate (a negative pid means "the group").
func killGroup(pid int) {
	if pid > 0 {
		_ = syscall.Kill(-pid, syscall.SIGKILL)
	}
}

func isPrivileged() bool { return os.Geteuid() == 0 }
