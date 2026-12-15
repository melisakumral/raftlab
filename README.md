<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/wordmark-dark.svg">
    <img src="docs/assets/wordmark-light.svg" alt="raftlab" width="300">
  </picture>
</p>

<p align="center">Watch the Raft consensus algorithm elect leaders, replicate logs and survive crashes and network splits, on a deterministic simulator you can rewind.</p>

<p align="center">
  <a href="https://github.com/melisakumral/raftlab/actions/workflows/ci.yml"><img src="https://github.com/melisakumral/raftlab/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://github.com/melisakumral/raftlab/actions/workflows/codeql.yml"><img src="https://github.com/melisakumral/raftlab/actions/workflows/codeql.yml/badge.svg" alt="CodeQL"></a>
  <img src="https://img.shields.io/badge/go-1.25-00ADD8" alt="Go 1.25">
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue" alt="MIT license"></a>
</p>

## What it does

A bank does not keep its data on a single server. Several servers hold the
same data so that the service survives when one of them fails, and they must
all agree on what that data is. Raft is the set of rules that lets the servers
elect a leader among themselves and keep identical logs.

raftlab runs 3 to 7 virtual Raft servers inside one process, with no real
network, and lets you break them:

- leader election, log replication and commitment, following the Raft paper
  (randomized 150-300 ms election timeouts, 50 ms heartbeats, the election
  restriction, the noop entry, the figure 8 commit rule, fast log repair);
- crashes and restarts (volatile state lost, term, vote and log kept),
  network partitions, isolated servers, message loss and latency;
- eight built-in scenarios, plus custom scenarios in JSON;
- a safety monitor that checks election safety, log matching, leader
  completeness, state machine safety and commit durability after every step;
- exported traces that replay bit for bit, with step-by-step inspection
  forwards and backwards;
- a live dashboard: servers in a ring with heartbeats flowing between them, a
  crown that drops onto each new leader, and buttons to crash, restart and
  partition servers.

Everything runs on a **seeded discrete-event simulator**. Time is simulated,
every random choice comes from one seeded source, and dashboard actions are
recorded by simulation step. The same seed and actions always give the same
history, which is what makes the tests repeatable and the rewind possible.

## Architecture

```mermaid
flowchart LR
    SC[scenario] --> CL[cluster<br/>queue, network, faults]
    RNG[seeded rng] --> CL
    CL --> RN[raft.Node x n<br/>pure state machines]
    CL --> TR[(trace)]
    CL --> CK[check<br/>safety monitor]
    TR --> EX[export / replay]
    CK --> RE[report<br/>table, json, markdown]
    CL --> SV[server<br/>API, SSE, token]
    SV --> UI[embedded dashboard]
```

Standard library only; the dashboard is embedded with `go:embed`. See
[docs/architecture.md](docs/architecture.md) for the determinism rules and
the timing model.

## Screenshots

| Overview | Cluster |
|---|---|
| ![Overview](docs/screenshots/overview.png) | ![Cluster](docs/screenshots/cluster.png) |
| **Log table** | **Event history and replay** |
| ![Log table](docs/screenshots/log.png) | ![Event history](docs/screenshots/history.png) |
| **Scenarios** | **About** |
| ![Scenarios](docs/screenshots/scenarios.png) | ![About](docs/screenshots/about.png) |

The screenshots show the `partition` scenario 3.5 s in: S2 still believes it
leads term 1 with S3 on its side, while the majority has elected S4 in term 2.
The log table shows S2's writes that can never commit (dashed cells).

## Install

```sh
go install github.com/melisakumral/raftlab/cmd/raftlab@latest
```

Or download a binary for Linux, macOS or Windows (amd64 and arm64) from the
[releases page](https://github.com/melisakumral/raftlab/releases). To build
from a checkout: `make build` (output in `bin/`).

## Usage

```
raftlab run      [flags]                    simulate a cluster with a client and optional faults
raftlab scenario [flags] <name> | list      run a built-in scenario, or list them
raftlab replay   [flags] trace.json         re-run an exported trace, verify it and step through it
raftlab serve    [flags]                    open the live dashboard on 127.0.0.1
```

Output flags shared by `run` and `scenario`: `-format table|json|markdown`,
`-events` (event list instead of the summary), `-kinds leader,crash,...`,
`-heartbeats`, `-export trace.json` and `-strict` (exit status 3 when a
safety property is violated).

### scenario

```console
$ raftlab scenario partition
scenario partition: 5 servers, seed 1, 8998 ms, 2779 steps, 2030 events
leader S4, 23 committed, proposals 24 accepted 0 refused, messages 1817 sent 1394 delivered 423 dropped

TERM  STARTED  LEADER  ELECTED
1     154ms    S2      175 ms
2     2139ms   S4      2156 ms

AT      FAULT      SERVER  DETAIL
2000ms  partition  -       network split {S1 S4 S5} | {S2 S3}
6000ms  heal       -       network healed

SERVER  ROLE      TERM  LAST  COMMIT
S1      follower  2     23    23
...

PROPERTY              STATUS  CHECKS  FIRST VIOLATION
election-safety       ok      2779    -
log-matching          ok      2779    -
leader-completeness   ok      2779    -
state-machine-safety  ok      2779    -
commit-durability     ok      2779    -
```

| Scenario | What happens |
|---|---|
| `election` | Servers start leaderless; the first timeout wins term 1. |
| `replication` | A client writes every 250 ms; entries commit once a majority stores them. |
| `leader-crash` | The leader dies at 2.5 s, a follower takes over, the old leader rejoins at 5 s. |
| `partition` | Leader and one follower are cut off; the majority elects a new leader; the stale writes are replaced after the heal. |
| `isolated-follower` | A cut-off follower raises its term alone and disrupts the leader when it returns. |
| `quorum-loss` | A majority crashes; proposals are refused and nothing commits until they restart. |
| `flaky-network` | 25% message loss and up to 60 ms latency; the log still converges. |
| `rolling-restart` | Every server restarts in turn; leadership moves and nothing committed is lost. |

`-nodes 3..7` and `-seed N` change any scenario. A custom scenario is a JSON
spec (see [testdata/custom-spec.json](testdata/custom-spec.json)) run with
`raftlab run -spec file.json`; actions are `crash`, `crash-leader`,
`crash-majority`, `restart`, `partition`, `isolate`, `isolate-leader`,
`split-leader`, `heal`, `propose`, `propose-stale` and `droprate`.

### run

```console
$ raftlab run -nodes 5 -seed 7 -duration 10s -client 300ms -crash-leader-at 3s -restart-at 6s -drop 0.05
```

Fault flags: `-crash-leader-at`, `-restart-at`, `-isolate-leader-at`,
`-heal-at`. Network flags: `-drop` (loss probability), `-latency` (maximum
one-way delay).

### replay

```console
$ raftlab scenario leader-crash -export run.json
trace written to run.json (1672 events)
$ raftlab replay run.json -kinds leader,crash,restart
replay verified: 2236 steps, 1672 events, digest 8270dcbc5c2f
#     TIME    KIND     SERVER  TERM  DETAIL
12    175ms   leader   S2      1     wins term 1
542   2500ms  crash    S2      1     crashed while leading term 1
556   2682ms  leader   S5      2     wins term 2
1009  5000ms  restart  S2      1     restarts with term 1 and 9 log entries
$ raftlab replay run.json -step 760
after event #760 at 3655ms: deliver S1->S5 ok, match 14
step 989, term 2, leader S5, commit 14, network whole, 1 messages in flight

SERVER  ROLE      TERM  VOTED  LAST  COMMIT  LOG (term:cmd, | = commit point)
S1      follower  2     S5     14    14      ... 1:set c=36 2:noop 2:set c=12 2:set f=94 2:set d=26 2:set d=15
S2      down      1     S2     9     9       ... 1:set b=98 1:set e=96 1:set c=36
...
```

A trace whose events, seed or interventions were changed fails with exit
status 4 (`replay diverged`). `-summary` prints the run summary, `-node`,
`-from` and `-to` narrow the event list.

### serve

```console
$ raftlab serve -scenario partition
raftlab dashboard: http://127.0.0.1:7979/?token=4f0c...#/overview
```

Six pages: Overview (ring, KPIs with sparklines, leadership timeline, safety
checks), Cluster (large ring with messages in flight and fault controls), Log
table (every log coloured by term, commit points, the key-value state and the
leader's match index), Scenarios, Event history (filterable events, a replay
scrubber that rebuilds the cluster at any event, trace export) and About.
Updates arrive over server-sent events. `-speed` sets simulated time per real
time (0.1 by default), `-warmup 2s` starts the run ahead.

Container demo, published on the host loopback only:

```sh
RAFTLAB_TOKEN=change-me docker compose -f deploy/docker-compose.yml up --build
```

## Security note

raftlab never talks to real servers; the cluster exists only in memory. The
dashboard listens on 127.0.0.1 by default and refuses any other address
unless `-allow-remote` is passed. Every API call needs the access token
(random 128-bit by default, or `-token` / `RAFTLAB_TOKEN`), compared in
constant time. Controls that crash, restart or partition servers are
`POST` requests that take the token only from a header and require a JSON
body. See [SECURITY.md](SECURITY.md).

## Development

```sh
make fmt vet lint test
make demo   # dashboard with token "demo"
```

The safety tests run every scenario across cluster sizes 3, 5 and 7 and many
seeds with the monitor attached, and verify that the monitor catches forged
violations. See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT, Copyright (c) 2026 Melisa. See [LICENSE](LICENSE).
