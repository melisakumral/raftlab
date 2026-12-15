# Architecture

raftlab is a single Go binary built only on the standard library. It runs a
Raft cluster inside one process, on simulated time, and never opens a
network connection between its servers.

```mermaid
flowchart LR
    SC[scenario<br/>built-ins, JSON specs] --> CL
    subgraph CL[cluster]
        Q[sim.Queue<br/>events by time, seq] --> D[driver<br/>deliver, timers, faults]
        R[sim.RNG<br/>seeded] --> D
        D --> N1[raft.Node S1]
        D --> N2[raft.Node S2]
        D --> N3[raft.Node S3 ...]
        D --> T[(trace records)]
    end
    CL --> CK[check.Monitor<br/>safety after every step]
    CL --> EX[export<br/>spec, interventions, digest]
    EX --> RP[replay / Frame]
    CK --> RE[report<br/>table, json, markdown]
    CL --> SV[server<br/>session, API, SSE, token]
    SV --> UI[embedded dashboard]
```

## Packages

| Package | Role |
|---|---|
| `internal/sim` | A priority queue ordered by `(time, sequence)` and a seeded PCG random source. Nothing reads the wall clock. |
| `internal/raft` | One server's Raft rules as a pure state machine. Inputs: a message, an election timeout, a heartbeat timeout, a client proposal, a restart. Output: messages to send, timers to arm, and notes (became leader, committed, truncated). No I/O, no clock. |
| `internal/cluster` | Wires `n` nodes to the queue. Models latency (uniform, seeded), message loss, partitions (messages crossing sides are dropped at delivery), crashes (volatile state lost, term/vote/log kept) and a background client. Emits every event as a `trace.Record`, captures snapshots with messages in flight, exports and replays runs. |
| `internal/check` | A monitor attached to `Cluster.OnStep` that verifies after every step: election safety, log matching, leader completeness, state machine safety, commit durability. |
| `internal/scenario` | Eight built-in scenarios and a strict JSON loader for custom specs. |
| `internal/trace` | Record kinds, filters and the SHA-256 digest that identifies a history. |
| `internal/report` | Table, JSON and Markdown renderers for summaries, events, snapshots and the scenario list. |
| `internal/server` | The live session, JSON API, server-sent event stream, token guard and the embedded UI. |
| `cmd/raftlab` | `run`, `scenario`, `replay` and `serve`. |

## Determinism

A run is a pure function of its spec (cluster size, seed, timings, scheduled
faults) and its interventions. Three rules keep it that way:

1. **One random source.** Every latency, loss decision, election timeout and
   client command is drawn from the seeded `sim.RNG` in event order.
2. **Total event order.** Events due at the same simulated millisecond are
   processed in the order they were scheduled (the queue's sequence number).
   Maps are only used where order does not matter, and snapshots sort.
3. **Interventions by step.** A dashboard action is recorded with the number
   of steps processed when it was applied, not with a time. Replay applies it
   before the same next step, so the history is identical.

An export holds the spec, the interventions, the step count and the digest of
all records. `raftlab replay` re-runs it and rejects a trace whose digest
does not match. Stepping backwards in the dashboard works the same way:
`/api/frame?seq=N` rebuilds the cluster from scratch up to event `N`, which
takes a few milliseconds for runs of tens of thousands of events.

## Timing model

Times are simulated milliseconds. Defaults follow the Raft paper: election
timeouts drawn from 150-300 ms, heartbeats every 50 ms, one-way latency
4-18 ms. In the dashboard simulated time advances at a configurable fraction
of real time (0.1x by default), so a heartbeat round takes half a second to
watch.

## Raft details

- A new leader appends a `noop` entry of its term so that earlier entries can
  commit (section 5.4.2).
- A leader counts replicas only for entries of its own term (figure 8).
- A follower that rejects an append returns a hint: the first index of the
  conflicting term, or its log length when it is behind. The leader jumps
  `nextIndex` there instead of decrementing one by one.
- Votes require the candidate's log to be at least as up to date as the
  voter's (last term, then last index).
- A deposed leader in a minority partition keeps believing it leads until it
  hears a higher term. Writes it accepts never commit and are overwritten after
  the network heals; the `partition` scenario shows this.

## Dashboard

The server keeps one live session. A ticker advances simulated time and
streams a frame (snapshot with logs trimmed to the last 40 entries, counters,
sparkline buckets, term history, key-value state) over SSE. Controls are
`POST /api/control` with a JSON body and the token in a header.

| Endpoint | Purpose |
|---|---|
| `GET /api/state` | Full state: spec, scenarios, safety results, counts, interventions |
| `GET /api/events` | SSE stream of frames |
| `GET /api/records` | Filtered events, newest first |
| `GET /api/frame?seq=N` | State right after event `N`, rebuilt by replay |
| `GET /api/export` | Download a replayable trace |
| `POST /api/control` | kill, revive, kill-leader, isolate, isolate-leader, split, partition, heal, propose, droprate, pause, resume, speed, reset, scenario |
