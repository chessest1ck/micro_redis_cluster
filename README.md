# Micro-Redis Cluster

Micro-Redis spread across several storage nodes with consistent hashing. Clients talk to any of
several **routers** with plain `redis-cli`; a **coordinator** owns the hash ring and runs membership
changes; **storage nodes** hold the data and check, for every command, that they really own the key.
Nodes can be added and removed while traffic is flowing, without losing an acknowledged write.

Written in Rust on `tokio`, on top of the reference micro-redis (vendored in `micro-redis/`, unmodified).

- [Running it, step by step](#running-it-step-by-step)
- [Architecture](#architecture)
- [Migration protocol](#migration-protocol)
- [Ownership checks and stale routers](#ownership-checks-and-stale-routers)
- [Experiments](#experiments)
- [Tests](#tests)
- [Where AI got it wrong](#where-ai-got-it-wrong)

The full design, with every interleaving we checked and the review history, is in
[`docs/MIGRATION.md`](docs/MIGRATION.md). Full experiment results are in
[`docs/EXPERIMENTS.md`](docs/EXPERIMENTS.md).

## Running it, step by step

**Prerequisites:** Rust (stable), `redis-cli` (and `redis-benchmark` for the router-overhead
experiment), and the course tools repository for `mrc-check`. Everything below runs from the root of
this repository.

> **macOS note:** the AirPlay Receiver (Control Center) listens on port 7000, the coordinator's port.
> The cluster copes with this (routers time out and retry their ring fetch, see
> [AI section](#4-a-hang-blamed-on-a-slow-start)), but `redis-cli -p 7000` or `nc` may reach AirPlay
> instead of the coordinator before it has started. You can turn AirPlay Receiver off in System
> Settings → General → AirDrop & Handoff if it gets in the way.

### 1. Build and start a cluster

```bash
cargo build --release
```

```bash
scripts/start-cluster.sh
```

This starts three storage nodes (7001–7003), the coordinator (7000, 100 virtual nodes per storage
node) and two routers (6379 and 6380), logs to `run/*.log`, and prints `cluster-ctl status`.
Router PIDs are written to `run/router-<port>.pid`.

### 2. Talk to it with `redis-cli`

Any router works; a key written through one is visible through the other.

```bash
redis-cli -p 6379 SET greeting hello
```

```bash
redis-cli -p 6380 GET greeting
```

```bash
redis-cli -p 6379 RPUSH queue a b c
```

```bash
redis-cli -p 6380 LRANGE queue 0 -1
```

Supported: `GET`, `SET`, `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, `EXISTS` (several keys are summed across
nodes), `PING` (answered by the router), `SELECT 0` (any other database is an error).

### 3. Change membership with `cluster-ctl`

```bash
target/release/cluster-ctl status
```

Start a fresh, empty node (it prints its address, here `127.0.0.1:7101`) and add it. The command
returns once every key is where it now belongs:

```bash
MRC_NODE_SEQ=1 scripts/start-node.sh
```

```bash
target/release/cluster-ctl add-node 127.0.0.1:7101
```

Remove a node; its keys are drained to their new owners first, and once the command returns the node
can be stopped:

```bash
target/release/cluster-ctl remove-node 127.0.0.1:7001
```

```bash
MRC_NODE_ADDR=127.0.0.1:7001 scripts/stop-node.sh
```

`status` shows the epoch, every node with its key count, and the phase and copy progress of a change
that's running. `--coordinator HOST:PORT` (default `127.0.0.1:7000`) picks another coordinator.

### 4. Run `mrc-check`

Build the checker in the course tools repository (`cargo build --release` there), then, with the
cluster from step 1 running (restart it with `scripts/stop-cluster.sh && scripts/start-cluster.sh` if
you changed membership by hand):

```bash
/path/to/goms-2026-t1-tools/target/release/mrc-check run \
  --router 127.0.0.1:6379 --router 127.0.0.1:6380 \
  --node 127.0.0.1:7001 --node 127.0.0.1:7002 --node 127.0.0.1:7003 \
  --start-node './scripts/start-node.sh' \
  --stop-node './scripts/stop-node.sh' \
  --ctl './target/release/cluster-ctl --coordinator 127.0.0.1:7000' \
  --router-pid @run/router-6380.pid
```

The default schedule pauses router 6380, adds a node while it's paused, resumes it, then removes a
node (and, with `--stop-node`, shuts it down). For demo day, add `--schedule "" --duration 300s` and run
`cluster-ctl` by hand in another terminal.

### 5. Stop everything

```bash
scripts/stop-cluster.sh
```

### Scripts

| Script | What it does |
|---|---|
| `scripts/start-cluster.sh` | Build, then start 3 nodes, the coordinator and 2 routers. |
| `scripts/start-node.sh` | Start one empty node on port `7100 + $MRC_NODE_SEQ`, print `host:port` last (for `mrc-check --start-node`). |
| `scripts/stop-node.sh` | Stop the node at `$MRC_NODE_ADDR` (for `mrc-check --stop-node`). |
| `scripts/stop-cluster.sh` | Stop every process the scripts started. |
| `scripts/run-experiments.sh` | Run all experiments and regenerate `docs/experiments/` (tables and charts). |

## Architecture

| Process | Binary | Role |
|---|---|---|
| Storage node | `node` | micro-redis plus ownership checks and the internal `NODE.*` commands. |
| Router | `router` | Speaks RESP2 to clients, forwards each command to the key's owner, retries refusals. Any number can run. |
| Coordinator | `coordinator` | Holds the authoritative ring (`epoch`, `vnodes`, node list), runs one membership change at a time. |
| CLI | `cluster-ctl` | `status`, `add-node`, `remove-node`, talking to the coordinator. |

All processes are separate and talk over TCP with RESP, so it doesn't matter whether they share a
machine. Internal commands:

| Command | To | Purpose |
|---|---|---|
| `CLUSTER.RING` | coordinator | Current ring: epoch, vnodes, node addresses. Routers poll it every second and fetch it on demand after a refusal. |
| `CLUSTER.STATUS` / `ADDNODE` / `REMOVENODE` | coordinator | Used by `cluster-ctl`. |
| `NODE.SETRING` | node | Give a node its address and ring (at coordinator start-up). |
| `NODE.PREPARE` | node | Announce the next ring; freezes moving keys. |
| `NODE.DUMP` / `NODE.IMPORT` | node | Copy moving keys from old to new owners. |
| `NODE.COMMIT` | node | Switch to the next ring; old owners delete what they gave away. |
| `NODE.DBSIZE` / `NODE.STATE` | node | Key count / debugging. |

**The ring.** A key's position is the 64-bit xxh3 hash of its raw bytes with seed 0. Each storage
node gets `vnodes` points at `xxh3("{addr}#{i}")` for `i` in `0..vnodes` (`--vnodes`, default 100). A
key belongs to the first point at or after its hash, wrapping around. Every process builds the ring
from the same `(epoch, vnodes, nodes)` with the same code, so they all agree on owners for a given epoch.

## Migration protocol

**Approach: freeze the moving keys, copy them, flip ownership.** For a change from ring `R` (epoch
`E`) to `R'` (epoch `E+1`), a key is *moving* if its owner differs between `R` and `R'`. Only moving
keys are touched. We chose this over live copy with catch-up or per-key `ASK` redirection because
every moving key then has exactly one writable copy at any moment (at the old owner before the
freeze, nowhere during the copy, at the new owner after the flip), which makes the correctness
argument short. The price is a stall on moving keys for the length of the copy; we measured it at
about 135 ms for 45 000 moving keys, while keys that aren't moving only see short pauses
([experiments](#experiments)).

The coordinator runs a change in these steps, waiting for every reply before moving on:

| Step | Coordinator does | Who serves a moving key `k` (old owner A → new owner B) |
|---|---|---|
| 0 | Takes the change lock (later changes queue), validates, then runs the change in its own task so it finishes even if `cluster-ctl` is killed. | A |
| 1 | `NODE.PREPARE R'` to every node in `R ∪ R'`. A node replies only after replies to writes it already applied have been flushed. | A until its PREPARE, then nobody |
| 2 | `NODE.DUMP` every node in `R` in chunks (about 1000 elements or 1 MiB); `NODE.IMPORT` each chunk into its `R'` owners. | nobody |
| 3 | `NODE.COMMIT E+1` to the nodes that gain keys (add: the new node; remove: every remaining node). | B |
| 4 | Publishes `R'` as its ring; routers can now learn it. | B |
| 5 | `NODE.COMMIT E+1` to the nodes that lose keys; they delete what they gave away. | B |
| 6 | Releases the lock; `cluster-ctl` exits 0. After a remove, the old node refuses everything and can be stopped. | B |

Adding a node only moves keys *to* it and removing one only moves keys *from* it, so no node is both
gaining and losing in one change, and steps 3 and 5 cover disjoint sets of nodes.

**Why no acknowledged write is lost.** Every node runs "check ownership, then execute" for each
command under one lock, so a PREPARE or COMMIT happens either entirely before or entirely after any
given command.

1. Before A's PREPARE, A is the only node serving `k`, so every acknowledged write to `k` is in A's
   key space.
2. A's PREPARE is atomic: writes acknowledged before it are in A's key space; every write after it is
   refused with `TRYAGAIN` and not acknowledged. From then on A's copy of `k` can't change.
3. DUMP reads that frozen copy, so it contains every acknowledged write. IMPORT puts it on B, and B
   refuses `k` until its COMMIT, so nothing written at B can be overwritten by the import.
4. B commits only after the import (step 3 after step 2), so it starts from a complete copy. After
   that, A never serves `k` again (`TRYAGAIN`, then `MOVED`), so all later writes go to B.
5. Lists: the list is copied in order (a long one in numbered parts; a repeated part is skipped), and every push is either before the
   freeze (so it's in the copy) or after the flip (applied at B on top of it). No push is applied
   twice: refusals mean "not applied", and so does a connection failure (next section).

**Why no key is served by two nodes at once.** A serves `k` until its PREPARE (step 1); B serves it
from its COMMIT (step 3). The coordinator does these in order, so the intervals don't overlap. Reads
are refused during the freeze too.

**Why keys that aren't moving keep being served.** They have the same owner in `R` and `R'`, and that
owner serves them in every state. The cost is short pauses while DUMP and COMMIT work through a node's
keys under its lock (measured [below](#experiments)).

## Ownership checks and stale routers

**Where ownership is checked.** Each node stores its own address (as the coordinator writes it in the
ring), its committed ring, and during a change the pending ring. Before running a data command it
checks the key, under the same lock that runs the command:

| Owns `k` in committed ring | Pending ring? | Owns `k` in pending ring | Reply |
|---|---|---|---|
| no ring at all yet | – | – | `TRYAGAIN` |
| yes | no | – | run it |
| no | no | – | `MOVED <epoch>` |
| yes | yes | yes | run it (not moving) |
| yes | yes | no | `TRYAGAIN` (frozen, moving out) |
| no | yes | yes | `TRYAGAIN` (moving in, not copied yet) |
| no | yes | no | `MOVED <epoch>` |

So a router can be arbitrarily wrong about the ring and nothing bad happens: the node it reaches
either owns the key right now or refuses without doing anything.

**How stale routers catch up.** A router routes with its current ring, and on a refusal:

- `MOVED` → fetch `CLUSTER.RING` (unless another client on the same router already got a newer one),
  adopt it if its epoch is higher, retry.
- `TRYAGAIN` → wait (1 ms, doubling up to 50 ms), refresh the ring if nobody else has, retry.
- Empty ring → same as `TRYAGAIN`.
- Connection failure (connect or after sending) → drop the connection, refresh, wait, retry against
  whoever owns the key now.

A router asks the coordinator at most once per 20 ms however many clients are waiting.
Refusals never reach a client, and there's no retry limit: every change finishes, after which the
refusals stop. A router paused with `SIGSTOP` while holding `RPUSH k x` for A simply wakes up, sends
it, gets `TRYAGAIN` or `MOVED`, catches up and delivers it to B exactly once. That's the case
`mrc-check` exercises.

**Why resending after a connection failure is safe.** A node process only exits after its removal has
committed, and a committed-out node applies nothing. A write it applied before that had its reply
flushed to the kernel before PREPARE returned (nodes count writes whose reply isn't flushed yet, and
PREPARE waits for that count to reach zero). Routers don't pipeline, so the node had no unread input
and closed with FIN, which leaves the reply readable. So a connection that failed without a reply
means the command was never applied.

This relies on the assignment's failure model: no crashes, and a network that delivers messages. If a
connection were reset after a push was applied but before its reply arrived, the resend would apply it
twice (`c3_...` in `cluster/tests/edge_cases.rs` shows it).

## Experiments

All on one Apple M3 (8 cores), with every process on the same machine. Reproduce with
`scripts/run-experiments.sh`; details and raw data in [`docs/EXPERIMENTS.md`](docs/EXPERIMENTS.md).

**Balance** (5 nodes, 100 000 keys). More virtual nodes give a more even spread:

| vnodes | fullest node / average | emptiest node / average |
|---:|---:|---:|
| 1 | 1.75 | 0.20 |
| 10 | 1.22 | 0.82 |
| 100 | 1.13 | 0.82 |
| 1000 | 1.05 | 0.95 |

![Balance](docs/experiments/balance.png)

**Movement** (100 vnodes). The ring moves close to the ideal 1/N; naive `hash mod N` moves almost
everything:

| change | ring | ideal | `hash mod N` |
|---|---:|---:|---:|
| add a 6th node | 15.2% | 16.7% | 83.4% |
| remove 1 of 5 | 16.5% | 20.0% | 79.9% |

**Latency during migration** (3 nodes + 1 added, 200 000 keys of which 45 072 move, 32 clients per key
class over 2 routers, 8 000 requests/s per class).

| phase | class | ops | errors | p50 ms | p99 ms | max ms |
|-------|-------|----:|-------:|-------:|-------:|-------:|
| baseline | moving | 40012 | 0 | 0.62 | 3.85 | 10.31 |
| baseline | stable | 40012 | 0 | 0.62 | 3.81 | 10.65 |
| during (135 ms) | moving | 1082 | 0 | 74.75 | 135.55 | 137.34 |
| during (135 ms) | stable | 1082 | 0 | 0.34 | 13.55 | 16.77 |
| after | moving | 24014 | 0 | 0.62 | 4.73 | 21.89 |
| after | stable | 24014 | 0 | 0.62 | 3.78 | 10.18 |

Requests follow a fixed schedule, and a late one is timed from when it was *due*, so a stall counts
against every request that waits behind it. Moving keys stall for about the length of the change, and
no request failed. Keys that aren't moving stay fast at the median, but **they do get short pauses**,
about 5-17 ms, at the start and end of the change (DUMP and COMMIT work through a node's keys under
its lock). The pause grows with the data: with 2 million keys the stable p99 during the change was
170-196 ms over three runs. Both classes also see occasional 10-45 ms spikes outside the change,
because all processes share 8 busy cores.

![Latency](docs/experiments/latency.png)

**Router overhead** (`redis-benchmark -c 50 -n 100000 -r 100000`, median of 3 runs):

| command | direct micro-redis | router → 1 node | router → 3 nodes |
|---|---:|---:|---:|
| SET | 221 239/s | 116 686/s (53%) | 116 144/s (52%) |
| GET | 222 222/s | 121 803/s (55%) | 115 340/s (52%) |
| LPUSH | 223 214/s | 122 100/s (55%) | 120 048/s (54%) |
| RPUSH | 224 719/s | 121 507/s (54%) | 121 951/s (54%) |
| LRANGE_100 | 74 460/s | 66 138/s (89%) | 66 269/s (89%) |

The extra hop roughly halves throughput for cheap commands (p50 0.12 → ~0.32 ms) and costs little
for expensive ones. The number of clients isn't the limit: from 10 to 200 clients the router stays at
104 000-113 000 SET/s while p50 rises from 0.08 to 1.09 ms, and two routers together reach 106 000.
The machine is about 97% busy in that run, mostly in system calls, so on separate machines the result
could be better.

## Tests

```bash
cargo test
```

| File | Covers |
|---|---|
| `cluster/src/ring.rs` | Ring placement, round-trips, adding/removing a node only moves keys to/from it. |
| `cluster/src/node.rs` | The in-flight write drain that PREPARE waits on. |
| `cluster/tests/static_cluster.rs` | A static cluster: routing, every command, keys live only on their owner. |
| `cluster/tests/ownership.rs` | The ownership table, PREPARE/COMMIT, idempotent and late messages. |
| `cluster/tests/router_catchup.rs` | Stale routers catching up on `MOVED`, waiting through `TRYAGAIN`, empty rings, dead nodes. |
| `cluster/tests/edge_cases.rs` | Repeated PREPARE, out-of-date messages, status during a remove, failed changes, shared ring fetches, very large moves. |
| `cluster/tests/migration.rs` | DUMP/IMPORT, add and remove with data, **no lost or duplicated writes under concurrent load**, validation errors, queued changes, status during a change. |

`mrc-check` passes with the default schedule (two routers, one paused across an add, then a remove),
with and without `--stop-node`: about 117 000 operations, 0 errors, 0 safety violations.

## Where AI got it wrong

AI assistants wrote much of this code and the first drafts of the design, and they were wrong in ways
that mattered. Each item says what was wrong, why it mattered and how it was caught.

### 1. A retry that could duplicate list pushes

The first router retried a command once after any I/O error. If the node had applied the command and
only the reply was lost, a retried `RPUSH` would append its element twice, exactly the "list that
doesn't add up" `mrc-check` looks for. It was caught by reviewing the generated code with that failure
in mind, and fixed in `5c1bddb` (never resend after sending). Later the protocol was changed so that a
connection failure provably means "not applied" (writes' replies are flushed before PREPARE returns),
and only then was resending allowed again (`deeabe3`).

### 2. A migration design with a false invariant and client-visible errors

The first migration design claimed "the coordinator's epoch is always at least every node's", and
its router rule for a dead connection said "if the node is no longer in the ring, the command wasn't
applied; otherwise reply with an error". Both were wrong. New owners commit before the coordinator
publishes the ring, so a node can be ahead of the coordinator. And the error branch would show a
client an error (a checker failure) after a remove, a stop and a re-add on the same address. The
design was presented confidently, with a proof section. It was caught by asking a second, adversarial
reviewer to construct concrete interleavings that break it, and checking each claim against the step
order. The fixes are in [`docs/MIGRATION.md`](docs/MIGRATION.md) §12.

### 3. Two gaps that survived two reviews

Even the revised design assumed something that wasn't true of the code: a node applies a write,
releases its lock, and only later flushes the reply from a user-space buffer. A node stopped in that
gap would have applied a write whose reply never left, and the router's resend would duplicate it. The
design also never said how a node knows its own address, so "do I own this key?" was undefined
(`localhost` vs `127.0.0.1` would loop on `MOVED` forever). Both were caught by a third review with a
different model and confirmed by reading `micro-redis/src/connection.rs` and `bin/node.rs`; the fixes
are the in-flight write drain and the coordinator sending each node its address.

### 4. A hang blamed on a slow start

While implementing live migration, the assistant's first `mrc-check` run failed with "router did not
answer PING within 5s". It reran, the run passed, and it reported the failure as "the cluster had only
just started". Rerunning the exact sequence showed routers hanging on 2 of 6 fresh starts. `lsof`
showed why: macOS Control Center (AirPlay Receiver) listens on `*:7000`, and a router that started a
moment before the coordinator bound `127.0.0.1:7000` connected to AirPlay, which accepts and never
replies. The router's ring fetch had no timeout, so it waited forever. Fixed in `4cbbdab` (1 s
timeout and retry); 8 of 8 fresh starts then worked.

### 5. An experiment that measured the wrong thing

The first latency experiment had every client alternate between moving and stable keys. A client
stuck on a frozen moving key therefore also stopped sending stable requests, so only 202 stable
requests ran during the change and "stable keys are unaffected" wasn't actually shown. The same run
first reported a moving-key p99 of 0.24 ms because the histogram silently clamped large values. Both
were caught by checking the summary against the raw samples and asking why so few requests fell in the
window. Fixed in `51f5247`: one class per client, more keys, and a bounded histogram.

**What we took from it:** the assistants were good at RESP plumbing, the CLI, scripts, tests and
plotting, and confidently wrong about concurrency: what each party knows and when, and what happens
in the gap between two steps that look atomic. Every one of these was caught by asking for a concrete
interleaving or measurement rather than accepting an argument.

## Repository layout

```
micro-redis/           reference micro-redis, unmodified (RESP, Db, Client)
cluster/src/ring.rs    consistent hash ring
cluster/src/node.rs    storage node: ownership checks, NODE.* commands
cluster/src/router.rs  router: forwarding, refusal handling, ring refresh
cluster/src/coordinator.rs  ring authority, membership changes, status
cluster/src/bin/       node, router, coordinator, cluster-ctl, ring-experiment, latency-experiment
cluster/tests/         integration tests
scripts/               cluster start/stop, mrc-check hooks, experiments
docs/                  design (MIGRATION.md) and experiment results (EXPERIMENTS.md, experiments/)
```
