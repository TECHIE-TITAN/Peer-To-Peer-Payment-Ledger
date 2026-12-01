# LedgerNet: A Fault-Tolerant Peer-to-Peer Payment Ledger

Project 24, Distributed Systems, Monsoon 2026. Team 14.

Pranjal Garg (2024101108), Anushka Sinha (2024101141), Vansh Goyal (2024101044)

## Abstract

LedgerNet is a permissioned payment ledger replicated over five nodes with no central server. Users hold Ed25519 key pairs and send signed transfers to any node. The nodes agree on one total order of transfers using Raft, which we implemented from scratch, and every node then validates and applies the committed transfers with the same deterministic rules. The result is that all five nodes hold identical balances even when nodes crash, messages are lost or delayed, or the network splits.

We built the full stack: the Raft consensus engine, the ledger state machine on SQLite, a write-ahead log and snapshot files, a gRPC transport with built-in fault injection, a wallet and client library, a cluster launcher, an offline auditor, a load generator and the analysis scripts. We verify it with a simulated-time Raft test lab with continuous safety checking, a differential test of the ledger against an executable specification, and nine end-to-end scenarios on five real processes. On one laptop the cluster elects a new leader in about 240 ms after the leader is killed and loses no acknowledged transfer, and a restarted node with a 50,000-entry log recovers in 0.8 s with snapshots instead of 7.2 s without them. The measurements are in Section 8. Every connection to and between nodes uses mutual TLS, so a caller without a certificate from the cluster's own authority is refused.

## 1. Introduction

A bank keeps balances on one central computer. If it fails, everything stops, and if its records are damaged, money can be lost. We replace it with five computers that all hold the same ledger and must always agree on it.

The central difficulty is ordering conflicting payments without shared memory or a global clock. Suppose Alice has Rs 500 and, at the same moment, sends Rs 500 to Bob through node 1 and Rs 500 to Carol through node 4. If each node decided alone, both payments could succeed and Rs 500 would appear from nowhere. The system must make exactly one succeed, and every node must agree on which one.

We solve this with state machine replication over total-order broadcast. Nobody changes a balance directly. A transfer is first written into a replicated log at a fixed position, and only then does every node process the log from top to bottom with identical rules. The same log with the same rules gives the same balances everywhere. Raft gets the nodes to agree on that log.

### 1.1 Goals

LedgerNet must keep four properties under every failure we inject:

1. **No double spending.** Transfers that together overdraw an account never both succeed.
2. **Conservation of money.** The sum of all balances always equals the total created at the start.
3. **Agreement.** Every node holds the same committed log and the same ledger hash.
4. **Durability.** A transfer reported as committed survives the crash of any two nodes.

The metrics we measure are commit latency, leader-failover time and the recovery time of a returning node.

### 1.2 Scope

We chose a fixed cluster of five nodes (n1 to n5) and crash faults only. Nodes may stop and restart from disk, and the network may lose, delay, duplicate, reorder or split messages, but nodes do not lie. Money is created only in the starting (genesis) state and there are no fees. These choices remove membership changes and Byzantine behaviour, which would roughly double the work, and they match the project brief, which allows Raft for crash faults. Section 9 discusses what this scope does and does not guarantee.

## 2. System Model

- **Network.** Asynchronous: messages may be delayed, dropped, duplicated and reordered, and the network may partition into groups that cannot talk to each other.
- **Nodes.** Crash-recovery: a node may stop at any moment and later restart with its disk intact and its memory lost.
- **Fault tolerance.** With n = 5 nodes a majority is 3, so the system tolerates f = 2 crashed nodes (n = 2f + 1).
- **Safety and liveness.** The FLP result rules out guaranteed termination for consensus in a fully asynchronous system. Raft is therefore always safe, and makes progress whenever a stable leader can reach a majority.

## 3. Architecture

![Architecture of one LedgerNet node and the path of a transfer](fig_architecture.png)

Each node is one operating-system process. The three layers of the system are cleanly separated by a small set of frozen interfaces (`LogStore`, `SnapshotStore`, `StateMachine`, `Transport`, `Consensus`), each with a simple in-memory stand-in. This let the three of us build in parallel and then replace the stand-ins one at a time during integration.

| Layer | Owner | What it contains |
|---|---|---|
| Consensus | Pranjal | `RaftNode`: elections, log replication, commit, apply, recovery, snapshots, PreVote, CheckQuorum, and the simulated test lab |
| Ledger, security, storage | Anushka | Transfer format and signatures, the SQLite ledger, hash chain, write-ahead log, snapshot files, offline auditor, load generator, analysis and plots |
| Networking, runtime, tests | Vansh | Protocol Buffers and gRPC, fault injection, the client-facing service, the node process, wallet and client library, cluster launcher, end-to-end scenarios, experiments |

### 3.1 Life of one transfer

1. The wallet builds a transfer (sender key, recipient key, amount in paise, nonce), signs it with Ed25519 and encodes it as a 145-byte command.
2. The wallet sends it to any node. A follower answers `NOT_LEADER` with a hint, and the client library retries at the leader.
3. The leader quickly rejects malformed or badly signed transfers, then calls `propose`, which appends the command to its log (with `fsync`) and replicates it.
4. When 3 of 5 nodes have stored the entry it is committed. Every node applies committed entries in log order through the ledger.
5. The leader's `wait_for_apply` returns the ledger's verdict, and the service replies to the wallet.

Every entry extends a SHA-256 hash chain, whether the transfer was accepted or rejected, so comparing chain heads shows at once whether two nodes hold the same history.

## 4. Consensus: Raft

Raft [1] makes the five nodes agree on one ordered log. We implemented it from scratch in `ledgernet/raft/node.py` (about 700 lines). To Raft a command is an opaque byte string: it never looks inside a payment.

### 4.1 Leader election

Time is divided into numbered terms. Each term has at most one leader. A follower that hears nothing from a leader for a random 300 to 600 ms starts an election. A node grants a vote only if it has not voted in that term and the candidate's log is at least as up to date as its own, comparing the last entry's term and then its index. The candidate that gets 3 of 5 votes becomes leader. A node saves its term and vote to disk before replying, so a restarted node can never vote twice in one term.

A new leader first appends a NOOP entry of its own term. This lets entries from earlier terms commit safely, which avoids the subtle case shown in Figure 8 of the Raft paper.

### 4.2 Log replication and the commit rule

The leader runs one replication task per follower. It sends up to 256 entries per message, or an empty heartbeat every 75 ms, and sends immediately when a new entry arrives. Each message says which entry should precede the new ones. A follower that does not match replies with a hint of where its log first disagrees, and the leader skips back a whole term at a time. A follower replaces only entries whose term differs and never truncates entries that already match, so a delayed or duplicated message cannot delete newer data. It also refuses to overwrite any entry it knows is committed.

An entry is committed when it is stored on a majority and belongs to the leader's current term. Followers learn the commit index from the leader and never advance past what a message actually confirmed.

### 4.3 Applying entries

A single apply loop passes committed entries to the ledger one at a time in index order, 100 at a time, with no pauses inside a batch. A client waiting in `wait_for_apply(index, term)` receives the ledger's result. If a different term's entry took that slot, it receives `LeadershipLostError` so the client can resubmit safely.

### 4.4 Persistence and recovery

| Before this happens | this must already be on disk |
|---|---|
| A vote is granted | term and `voted_for` |
| A higher term is adopted | the new term |
| A follower reports success for new entries | the entries |
| The leader counts its own copy toward a commit | its own appended entry |
| The log is trimmed | the snapshot that covers the trimmed part |

On restart a node loads its term and vote, restores the newest snapshot, finishes any compaction that a crash interrupted, replays the local log up to the saved commit index, and then starts as a follower and catches up from the leader.

### 4.5 Snapshots

Every 1,000 applied entries (configurable) the node takes a snapshot of the ledger, saves it durably, and only then trims the log. A follower that has fallen so far behind that the leader already discarded what it needs receives the whole snapshot (`InstallSnapshot`) instead. After a bug found during evaluation (Section 8.4), the leader keeps the newest snapshot in memory and probes an unreachable peer with a tiny message before sending the snapshot again.

### 4.6 Behaviour during network partitions

- **CheckQuorum.** A leader that has not heard from a majority within one election timeout steps down on its own. The smaller side of a split therefore answers "not the leader" instead of accepting transfers that could never commit.
- **PreVote.** Before raising its term, a would-be candidate asks the others whether they would vote for it, without anyone changing term, vote or role. It starts a real election only if a majority says yes. A node that was cut off cannot disrupt the cluster when it reconnects.

### 4.7 Why the safety properties hold

| Property | How the code guarantees it |
|---|---|
| One leader per term | One saved vote per term, and a majority of 3 of 5; any two majorities overlap |
| Only an up-to-date log can win | The vote rule compares (last term, last index) |
| Committed entries are never lost | An entry is committed only when on a majority, so every later winner holds it; followers refuse to overwrite committed entries |
| Old-term entries are never committed by counting copies | A commit requires an entry of the leader's current term |
| All nodes apply the same thing | Strict index order and deterministic ledger rules |
| Minority side refuses writes | CheckQuorum |

### 4.8 Engineering choices

Everything runs on one asyncio event loop and never waits in the middle of a state change, so no locks are needed. Every network call has a timeout and failures are reported as `TransportError`. The node records any crash of a background task instead of losing it silently. Log lines carry the node name and term, and measurement events (`LEADER_ELECTED`, `SNAPSHOT_TAKEN` and others) use fixed names so the experiment scripts and plots can read them.

## 5. Ledger and Security

### 5.1 Transfers and signatures

A transfer states the sender's public key, the recipient's public key, an amount in paise and a nonce, and carries the sender's Ed25519 signature. The encoded command is exactly 145 bytes. The signature covers a fixed domain string and all four fields, so changing any single byte invalidates it. Money is always whole numbers of paise, with no floating point anywhere.

### 5.2 Deterministic ledger rules

For every committed entry, in order, every node runs the same checks:

1. The command must decode, otherwise `REJECTED_BAD_FORMAT`.
2. A NOOP does nothing.
3. The amount must be above zero and the recipient must differ from the sender.
4. The signature must verify.
5. The nonce must be exactly one more than the sender's stored nonce, otherwise `REJECTED_BAD_NONCE`.
6. If the balance is too low the transfer is rejected, but the nonce is still consumed so the signed transfer can never be replayed after the account is funded.
7. Otherwise the sender is debited and the recipient credited.

There is no randomness, clock, environment variable or floating-point number in this path, and anything hashed is sorted first, so the same input gives the same output byte for byte on every node. Conflicting transfers resolve identically everywhere: with the same nonce the second one in log order is rejected for a bad nonce, and with consecutive nonces it is rejected for insufficient funds.

### 5.3 Hash chain and state hash

Each log entry, accepted or rejected, is mixed into a running SHA-256 chain together with the previous value. A separate state hash covers all balances, nonces, the last applied index and the chain head. If two nodes disagreed by even one byte, these hashes would differ, so comparing them across the five nodes is a complete agreement check.

## 6. Storage and Recovery

- **Write-ahead log.** Raft's log is appended to a file as length, CRC-32 and payload records and forced to the physical disk (`fsync`, one call per batch) before Raft is allowed to report an entry as stored. On open, a short or CRC-failing record at the end is recognised as a torn write from a crash and cut off.
- **Hard state and commit index.** The term and vote are replaced atomically on every save. The commit index is a lower bound that may be written lazily.
- **Snapshots.** One file per snapshot with a header and a SHA-256 checksum of the contents. A snapshot is written to a temporary file, flushed, renamed into place and the directory flushed, so a reader sees all of it or none of it. The newest two are kept, and a corrupt newest snapshot falls back to the previous one.
- **Account state.** Balances, nonces and receipts live in a small SQLite database on each node. It is rebuilt from the latest snapshot plus the log at every start.

## 7. Networking, Tooling and Testing

### 7.1 Network and client

Nodes and clients communicate over gRPC with Protocol Buffers. One port per node serves three services: Raft (node to node), Ledger (submit transfer, get account, get receipt, get status) and Admin (fault injection). The transport has fault injection built in: on command it can drop a share of messages, delay them, duplicate them, or cut chosen nodes off completely, which is how we create partitions without root access. The client library finds the leader, follows redirect hints, backs off on elections and resubmits identical bytes after a retry, which is safe because of the nonce. When a request times out with an unknown outcome, it looks the transfer up by receipt instead of guessing.

### 7.2 Securing the network

The ports are protected with mutual TLS. A small certificate authority signs one certificate per node (named after the node id), one for the operator (`admin`) and one for wallets (`client`), and a caller that cannot present a certificate from this authority is refused during the TLS handshake. Each service then checks who is calling: the Raft service accepts a message only from the certificate of the node whose id is written in the message, so one node cannot vote or lead as another; the fault-injection service is off unless a node is started with `--enable-admin` and then answers only to the operator's certificate; and nodes bind to the address in the cluster configuration instead of every interface. Wallets need a certificate too, because gRPC's Python interface cannot make client certificates optional. TLS decides who may reach a node. What protects the money is still the signature and the nonce inside each transfer.

### 7.3 Launcher, wallet and demo

The cluster launcher starts one real process per node, kills a node with SIGKILL (the crash that matters), restarts it from its own data directory, splits and heals the network, and waits until all nodes agree. The wallet command-line tool creates keys, writes the genesis file, sends transfers, shows balances and prints a status table with every node's role, term, commit index and state hash. A scripted live demo runs four scenarios and ends with the offline audit.

### 7.4 How we tested it

| Level | What it checks |
|---|---|
| Raft test lab | Five Raft nodes in one process on a simulated clock and network, with crashes, partitions, message loss, delay and duplication. Safety is checked every 20 simulated milliseconds: one leader per term, identical committed logs, identical applied state at every index, commit index never moving backwards, and every acknowledged entry present in every later leader. Runs are reproducible from a seed |
| Direct rule tests | Each Raft rule exercised on a single node, one message at a time |
| Deliberate bug injection | We broke the Raft code in five ways (for example committing old-term entries by counting copies, skipping the vote's log check, not saving the vote) and the security checks in six ways (for example not checking that a certificate matches the id in a Raft message). Each made a test fail |
| Ledger differential test | Thousands of generated transfer streams (double spends, replays, forged signatures, garbage, overdrafts) fed to both the SQLite ledger and a simple executable specification, comparing every result and hash |
| Storage crash tests | The log file cut at every byte offset, and corrupted snapshots, to check that exactly the fully written part survives |
| End-to-end scenarios | Nine scenarios on five real processes: double spend, leader crash under load, partition, replayed and forged transfers, unreliable network, two-node crashes, full restart and a lagging node |
| Attacks on a real cluster | A forged vote with an enormous term is refused from another authority's certificate, from a wallet certificate and with no certificate, and the leader, every term and the ability to commit are unchanged. As a control, the same message does knock over a cluster started without TLS |
| Offline auditor | After every scenario, re-reads each node's files and re-checks the hash chain, nonces, conservation, and that all five histories match |

We use black and ruff for formatting and linting, pinned dependency versions, and continuous integration on Python 3.10.
## 8. Evaluation

### 8.1 Setup

All measurements were taken on one Linux machine (Intel Core i5-13420H, 12 logical CPUs, 15 GB of memory, node data on a local ext4 disk) connected to mains power. All five nodes and the load generator run on that machine as separate processes, so the numbers include real gRPC, real mutual TLS, real `fsync` and real process crashes, but **no real network latency**. Unless stated otherwise the Raft settings were: election timeout 150 to 300 ms, heartbeat every 30 ms, RPC timeout 150 ms and a snapshot every 1,000 entries. An earlier set of runs with the laptop on battery, where the CPU was held near 1 GHz, was three to four times slower in every measurement, with or without TLS, so everything was repeated on mains power. The scripts that produced the numbers are in `experiments/` and `analysis/`, and the summary tables, for both mutual TLS and plaintext, are in `experiment_tables/` next to this report.

### 8.2 The four demo scenarios

We ran the scripted demo (`python -m cluster.demo --auto`) on five real processes with mutual TLS. Every step ends with a table of each node's role, term, commit index and state hash.

| Scenario | What we did | What happened |
|---|---|---|
| S1 double spend | Alice (Rs 500) sends Rs 500 to Bob and Rs 500 to Carol at the same moment, both with nonce 1, through two different nodes | Exactly one transfer was applied (Carol, log index 2). The other was rejected as a bad nonce (Bob, log index 3). All five nodes showed the same state hash and the money total stayed Rs 17,000 |
| S3 partition | Leader and one follower cut off from the other three; a transfer is sent to the cut-off leader | The cut-off leader answered `TIMEOUT` and did not claim success. The majority elected a new leader and committed a different transfer. After healing, the old leader discarded its uncommitted entry and all five nodes agreed again |
| S2 leader killed under load | Six accounts paying continuously (205 to 215 commits per second); the leader is killed with SIGKILL after 4 s and restarted from its own disk 5 s later | Throughput dipped to 113 commits in the second of the failure and was back to about 205 the next second. All 2,816 acknowledged transfers were found on all five nodes (0 missing) and all five state hashes matched |
| S9 lagging node | One follower killed; 3,000 more transfers committed by the other four in 6.1 s with snapshots every 500 entries; the follower restarted | It received a snapshot (`SNAPSHOT_INSTALLED` at index 5500, 17 ms) instead of replaying 3,000 entries, and its state hash matched the others |

Finally the demo stops every node and runs the offline auditor on the five data directories. It re-checked each node's hash chain, nonces and conservation of money, and compared the five histories. All five nodes passed (`AUDIT n1` to `n5: PASS`, `CROSS-CHECK: PASS` over 325 compared log indexes).

### 8.3 Commit latency

Latency is measured at the client, from sending the transfer to receiving `COMMITTED`. The load generator is open-loop (Poisson arrivals) over 500 funded accounts, 30 seconds per offered load.

| Offered load (tx/s) | Committed (tx/s) | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|---|
| 50 | 51 | 10.4 | 16.0 | 18.9 |
| 100 | 102 | 11.0 | 19.4 | 23.9 |
| 200 | 202 | 10.1 | 25.6 | 34.8 |
| 400 | 402 | 18.2 | 145.9 | 253.6 |
| 800 | 479 | 991.9 | 1182.1 | 1240.4 |
| 1200 | 462 | 1023.9 | 1251.1 | 1298.1 |

![Commit latency percentiles against offered load](fig_latency_percentiles.png)

Up to 200 transfers per second every request commits, with a median of 10 to 11 ms and a 99th percentile of 35 ms or less. At 400 the tail has started to grow (99th percentile 254 ms), and from 800 on the cluster saturates at about 460 to 480 transfers per second, where requests queue up and latency is around a second. We did not profile what limits throughput. Likely causes are the `fsync` that every commit needs on the leader and on a majority of followers, and the shared CPU.

![Cumulative distribution of commit latency](fig_latency_cdf.png)

### 8.4 Leader failover

In each of five runs we started a fresh cluster under steady closed-loop load (8 clients), killed the current leader with SIGKILL 10 s into the load, and polled every node every 10 ms until one reported itself leader in a higher term. Election time is from the kill to that moment; unavailability is from the kill to the first successful commit.

| Metric | Mean | Median | Min | Max |
|---|---|---|---|---|
| Election time (ms) | 242.1 | 241.9 | 207.9 | 279.0 |
| Unavailability (ms) | 240.4 | 240.2 | 208.2 | 275.2 |

![Throughput around a leader failure](fig_failover_throughput.png)

A new leader was elected 208 to 279 ms after the kill and commits resumed after 208 to 275 ms; the two measurements agree to within the polling resolution. These times are bounded from below by the election timeout, since a follower has to notice that heartbeats have stopped. With the code's default 300 to 600 ms timeout we would expect the election time to grow roughly in proportion; we did not measure it.

![Election time and unavailability across the five runs](fig_failover_times.png)

### 8.5 Recovery time of a returning node

For each log length and each snapshot setting we built a log of that length, killed a follower, committed 1,000 more entries, and restarted the follower from its own disk (three runs each). Recovery has three parts: restoring the snapshot, replaying the local log, and catching up the missing entries from the leader.

| Log length | Snapshots | Restore (ms) | Local replay (ms) | Catch-up (ms) | Total, mean (ms) |
|---|---|---|---|---|---|
| 10,000 | off (full replay) | 0 | 1,340 | 921 | 2,261 |
| 10,000 | every 1,000 | 3.9 | 41.7 | 800 | 846 |
| 50,000 | off (full replay) | 0 | 6,296 | 930 | 7,226 |
| 50,000 | every 1,000 | 15.2 | 128 | 647 | 790 |

![Recovery time against log length](fig_recovery_total.png)

Without snapshots, recovery time grows in proportion to the log length because the whole history is replayed: about 7.2 s at 50,000 entries. With snapshots only the entries after the last snapshot are replayed, so recovery stays under a second: about 9 times faster at 50,000 entries.

![Recovery phases](fig_recovery_phases.png)

### 8.6 What mutual TLS costs

We repeated the three experiments with TLS switched off (`--no-tls`), alternating the two settings on the same machine so that any drift in the laptop's speed affects both.

| | No TLS | Mutual TLS |
|---|---|---|
| Election time after leader kill, mean of 5 (ms) | 254 | 242 |
| Latency at 50 tx/s, p50 / p99 (ms) | 10.6 / 19.7 | 10.4 / 18.9 |
| Latency at 200 tx/s, p99 (ms) | 63.4 | 34.8 |
| Latency at 400 tx/s, p99 (ms) | 113.3 | 253.6 |
| Saturation throughput (tx/s) | 479 | 479 |
| Recovery, 50,000 entries, full replay (ms) | 7,362 | 7,226 |
| Recovery, 50,000 entries, snapshots (ms) | 591 | 790 |

Failover time, latency at low load, saturation throughput and the recovery of a full replay are the same with and without TLS, within the variation between runs; the 99th percentile at 200 transfers per second is even lower with TLS, which shows how large that variation is. Two results are worse with TLS: the 99th percentile at 400 transfers per second (254 ms against 113 ms, but a single 30-second run per setting, close to the saturation point where small differences are amplified) and the catch-up part of recovery with snapshots (about 0.2 s longer, over three runs). Connections between nodes are long-lived, so the handshake is paid once, which is probably why the cost is small; we did not test that.

### 8.7 A performance bug found by measurement

A teammate's recovery experiment showed that with snapshots on, committing 1,000 entries while one follower was down took about four times longer than with snapshots off. Our simulated Raft tests did not catch this, because they use in-memory storage, where reading a snapshot costs nothing.

We reproduced it on the real write-ahead log, snapshot files and SQLite, with a follower down and 8 clients each waiting for their own commit. Once the log was compacted past the dead follower, every replication attempt called `load_latest()` on the snapshot store, which re-reads the whole snapshot file and recomputes its SHA-256 on the event loop. The snapshot is the entire database (12 MB at 50,000 entries, 25 MB at 100,000), and the profile showed that hashing alone took about half of the time.

The fix has two parts. The leader now keeps the newest snapshot in memory, set wherever a snapshot is taken or installed. And after a failed send, the leader first checks the peer with a tiny empty message before sending the whole snapshot again. A returning follower still receives its snapshot on the next attempt. We added regression tests for both behaviours.

| Log length | Snapshots off | Before the fix | After the fix |
|---|---|---|---|
| 50,000 | 0.50 s | 2.05 s (88 snapshot reloads) | 0.57 s (1 reload) |
| 100,000 | not measured | 1.99 s (38 reloads) | 0.63 s (1 reload) |

Times are for committing 1,000 entries with one follower down. These were measured in a simulated network on real storage, so the real gRPC path, which also copies the snapshot for every attempt, should gain at least as much.

## 9. Discussion and Limitations

**What the design guarantees.** With at most two crashed nodes, every acknowledged transfer survives, no two nodes disagree on the committed log, and no money is created or lost. The auditor re-checked this independently after every scenario.

**Crash faults only.** A node that lies, for example by forging a log entry, is outside our model. The hash chain lets honest nodes detect that a node's history differs by comparing with each other, but with crash-fault consensus it cannot stop a malicious majority from rewriting history. Tolerating Byzantine nodes would need a protocol such as PBFT with n of at least 3f + 1 nodes and more messages per decision.

**What TLS does not cover.** Mutual TLS keeps outsiders out, but a node that holds a valid certificate and misbehaves is still outside our model. Private keys and certificates are plain files protected only by file permissions. A signed transfer does not name the cluster it is meant for, so a transfer valid on one LedgerNet cluster could be replayed on another with the same accounts; closing that would change the frozen transfer format.

**Fixed membership.** The five nodes are fixed. Adding or removing nodes would need Raft's membership-change protocol.

**Local balance reads.** A balance query reads the answering node's local copy, which may be a moment behind the latest committed transfer. Reads that are guaranteed to be fully up to date (Raft's ReadIndex) are not implemented.

**Snapshot transport.** A snapshot is sent in one message. gRPC's default limit is 4 MB, so larger ledgers need the limit raised or the snapshot split into chunks.

**Measurement scope.** All numbers come from one machine with all five nodes on it, so they exclude real network latency. The launcher's mode that starts nodes on separate machines over SSH is not implemented. `cluster/run_rce_experiments.sh` runs the experiments with all five nodes on a single compute node of the RCE cluster. The recovery experiment used three runs per setting and log lengths up to 50,000 entries.

**Python 3.10.** The team standard is Python 3.10. Most development and these measurements ran on Python 3.12. Running on 3.10 uncovered one bug: `asyncio.wait_for` can swallow a cancellation that arrives at the same moment as its timeout, which could leave a stopped node's loops running. It was fixed by making the loops check a stopped flag and by cancelling again until each task has really ended.

## 10. Team Contributions

| Member | Work |
|---|---|
| Pranjal Garg | Raft consensus (`RaftNode`: election, replication, commit rule, apply loop, recovery, snapshots and InstallSnapshot, PreVote, CheckQuorum), the simulated clock, network and cluster test lab with its invariant checker and chaos driver, the mutual-TLS hardening and its tests, the repository bootstrap of the shared contracts, the Raft design note, and the snapshot-resend fix |
| Anushka Sinha | Transfer format and signatures, the SQLite ledger and its differential test against the reference ledger, the hash chain, the write-ahead log, snapshot files and crash tests, the offline auditor, the load generator, analysis scripts and plots |
| Vansh Goyal | Protocol Buffers and gRPC transport with fault injection, the Ledger and Admin services, the node process, the client library and wallet, the cluster launcher, the end-to-end scenarios S1 to S9, the experiment scripts and the live demo |

The three of us worked against frozen interfaces with in-memory stand-ins, so each part could be built and tested alone, and integrated the real parts one at a time: Raft over real gRPC, then the real disk storage, then the SQLite ledger.

## 11. Conclusion

LedgerNet shows that a payment ledger can be kept consistent across five ordinary processes with no central server. Raft gives every node the same order of transfers, a deterministic ledger turns that order into identical balances, and a write-ahead log with snapshots lets any node restart from its own disk. In our runs a conflicting pair of transfers resolved the same way on all five nodes, a killed leader was replaced in about 240 ms with no acknowledged transfer lost, a minority partition could not commit anything, an outsider's forged messages were refused, and snapshots cut recovery of a 50,000-entry log from 7.2 s to about 0.8 s, with a cost from mutual TLS that we could barely measure. The repository has 867 automated test cases, including 24 end-to-end tests and 200 seeded chaos runs of the Raft engine, and an independent auditor confirms agreement after every scenario.

The most useful lesson was how different the two kinds of testing were. The simulated lab gave us fast, repeatable checking of the safety rules, while only runs on real storage and real processes exposed a performance bug and a Python-version-specific shutdown bug. Future work includes distributing nodes over separate machines, ReadIndex reads, chunked snapshots, and a Byzantine-tolerant variant.

## References

1. D. Ongaro and J. Ousterhout. In Search of an Understandable Consensus Algorithm. USENIX Annual Technical Conference, 2014.
2. M. J. Fischer, N. A. Lynch and M. S. Paterson. Impossibility of Distributed Consensus with One Faulty Process. Journal of the ACM, 32(2), 1985.
3. D. J. Bernstein, N. Duif, T. Lange, P. Schwabe and B.-Y. Yang. High-Speed High-Security Signatures. Journal of Cryptographic Engineering, 2(2), 2012.
4. F. B. Schneider. Implementing Fault-Tolerant Services Using the State Machine Approach: A Tutorial. ACM Computing Surveys, 22(4), 1990.
5. M. Castro and B. Liskov. Practical Byzantine Fault Tolerance. OSDI, 1999.
