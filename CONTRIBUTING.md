# Contributing

Thanks for taking the time to improve raftlab.

## Development

raftlab uses only the Go standard library. You need Go 1.25 or newer and,
for linting, golangci-lint v2.

```sh
make fmt vet lint test   # or the individual go commands
make demo                # dashboard with token "demo"
```

The dashboard lives in `internal/server/ui` as plain HTML, CSS and
JavaScript. There is no build step: edit, rebuild the binary, reload.

## Guidelines

- Keep commits small and focused; use Conventional Commit messages
  (`feat(raft): ...`, `fix(ui): ...`, `test(check): ...`).
- The simulator must stay deterministic. Never read the wall clock, iterate
  a map where order matters, or use an unseeded random source inside
  `internal/raft`, `internal/cluster` or `internal/sim`. The digest tests
  catch most slips.
- A change to the Raft rules needs a test in `internal/raft` and must keep
  `internal/check` and `internal/scenario` green across every seed they try.
- New faults go in `internal/cluster/spec.go` (action) and `faults.go`
  (behaviour), with a scenario or test that exercises them.
- Do not add third-party dependencies.
