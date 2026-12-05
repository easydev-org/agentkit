package server

import (
	"context"
	"strings"
	"testing"

	"github.com/easydev-org/agentkit/client"
)

// TestScriptPython runs a complete python program (not a shell line) and checks its output and args.
func TestScriptPython(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	if !hasLang(t, c, "python3") && !hasLang(t, c, "python") {
		t.Skip("no python on this machine")
	}
	lang := "python3"
	if !hasLang(t, c, "python3") {
		lang = "python"
	}
	src := `import sys, json
print("ran-as-script")
print(json.dumps({"argv": sys.argv[1:], "ok": True}))
`
	id, err := c.RunScript(ctx, lang, src, "alpha", "beta")
	if err != nil {
		t.Fatalf("run script: %v", err)
	}
	j, err := c.Job(ctx, id, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if j.State != "exited" || j.Exit != 0 {
		t.Fatalf("state=%s exit=%d out=%q", j.State, j.Exit, j.Output)
	}
	if !strings.Contains(j.Output, "ran-as-script") {
		t.Fatalf("output = %q", j.Output)
	}
	if !strings.Contains(j.Output, `"alpha"`) || !strings.Contains(j.Output, `"beta"`) {
		t.Fatalf("args not passed to the script: %q", j.Output)
	}
}

// TestScriptBash proves a multi-line shell PROGRAM (not a one-liner) runs, with functions etc.
func TestScriptBash(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	src := `#!/usr/bin/env bash
greet() { echo "hello $1"; }
for name in world bash; do greet "$name"; done
`
	id, err := c.RunScript(ctx, "bash", src)
	if err != nil {
		t.Fatalf("run script: %v", err)
	}
	j, err := c.Job(ctx, id, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if j.Exit != 0 || !strings.Contains(j.Output, "hello world") || !strings.Contains(j.Output, "hello bash") {
		t.Fatalf("state=%s exit=%d out=%q", j.State, j.Exit, j.Output)
	}
}

// TestScriptNode runs a node program when node is installed.
func TestScriptNode(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()
	if !hasLang(t, c, "node") {
		t.Skip("no node on this machine")
	}
	src := `const fs = require("fs"); // CommonJS
console.log("node-ok", process.argv.slice(2).join(","));
`
	id, err := c.RunScript(ctx, "node", src, "x", "y")
	if err != nil {
		t.Fatalf("run script: %v", err)
	}
	j, err := c.Job(ctx, id, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if j.Exit != 0 || !strings.Contains(j.Output, "node-ok x,y") {
		t.Fatalf("state=%s exit=%d out=%q", j.State, j.Exit, j.Output)
	}
}

// TestScriptNodeESM proves an ESM node source works too (chosen by content, not by the caller).
func TestScriptNodeESM(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()
	if !hasLang(t, c, "node") {
		t.Skip("no node on this machine")
	}
	src := `import os from "node:os";
console.log("esm-ok", process.argv.slice(2).join(","));
`
	id, err := c.RunScript(ctx, "node", src, "p", "q")
	if err != nil {
		t.Fatalf("run script: %v", err)
	}
	j, err := c.Job(ctx, id, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if j.Exit != 0 || !strings.Contains(j.Output, "esm-ok p,q") {
		t.Fatalf("state=%s exit=%d out=%q", j.State, j.Exit, j.Output)
	}
}

// TestScriptFAIL carries the script's nonzero exit code and stderr back.
func TestScriptExitCodeAndStderr(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()

	src := "import sys\nsys.stderr.write('boom\\n')\nsys.exit(7)\n"
	if !hasLang(t, c, "python3") {
		t.Skip("no python3")
	}
	id, err := c.RunScript(ctx, "python3", src)
	if err != nil {
		t.Fatal(err)
	}
	j, err := c.Job(ctx, id, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if j.Exit != 7 {
		t.Fatalf("exit = %d, want 7", j.Exit)
	}
	if !strings.Contains(j.Output, "boom") {
		t.Fatalf("stderr missing from output: %q", j.Output)
	}
}

// TestScriptUnknownLangRefused: an unavailable interpreter is a clean error, not a hang or crash.
func TestScriptUnknownLangRefused(t *testing.T) {
	c, done := pair(t)
	defer done()
	ctx := context.Background()
	_, err := c.RunScript(ctx, "cobol", "DISPLAY 'hi'.")
	if err == nil {
		t.Fatal("expected an error for an unavailable language")
	}
	ae, ok := err.(*client.Error)
	if !ok || ae.Code != "no_interpreter" {
		t.Fatalf("err = %v, want a no_interpreter refusal", err)
	}
}

func hasLang(t *testing.T, c *client.Client, lang string) bool {
	t.Helper()
	ii, err := c.Interpreters(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, i := range ii {
		if i.GetLang() == lang {
			return i.GetAvailable()
		}
	}
	return false
}
