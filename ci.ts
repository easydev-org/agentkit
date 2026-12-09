// agentkit's CI — written as an easy-action-engine plan (replaces the Go-native ci.yml).
//
// Runs ON THIS runner (not orchd children): agentkit is a Go library, all we do is vet / race-test /
// run the TCP example / cross-compile for 6 platform pairs. `runPlan()` runs here when EAE_LOCAL=1
// (set by the workflow), or drives children when GHA_CONTROL is set.
import { plan, core, runPlan } from "easy-action-engine";

const p = plan("agentkit")
  // vet + tests (race detector) + the real-TCP example, in one Linux job.
  .guest("test", "ubuntu-26.04")
    .build()
      .step(core.sh({ run: "go vet ./..." }))
      .step(core.sh({ run: "go test -race ./..." }))
      .step(core.sh({ run: "go run ./examples/tcp" }))

  // cross-compile the whole module for every platform pair (matrix → one task).
  .guest("cross", "ubuntu-26.04")
    .build()
      .step(core.sh({
        run: [
          "set -euo pipefail",
          "for pair in linux/amd64 linux/arm64 windows/amd64 windows/arm64 darwin/amd64 darwin/arm64; do",
          '  os="${pair%/*}"; arch="${pair#*/}"',
          '  echo "build $os/$arch"',
          "  CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build ./...",
          "done",
        ].join("\n"),
      }))

  .preset("all", ["test", "cross"]);

export default p;

// Under CI (EAE_LOCAL=1 on a plain runner, or GHA_CONTROL under orchestrate) run the plan; else no-op.
await runPlan(p, { local: process.env.EAE_LOCAL === "1" });
