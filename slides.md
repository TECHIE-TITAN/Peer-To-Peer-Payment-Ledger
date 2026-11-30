# LedgerNet: presentation plan (8 to 10 minutes)

Team 14, Project 24, Distributed Systems, Monsoon 2026. Presenters: Pranjal Garg, Anushka Sinha, Vansh Goyal.

The deck is `presentation.pptx` (10 slides). The speaker script for each slide is also in that slide's speaker notes. The script is about 1199 words, which is 8.0 minutes at a quick 150 words per minute and 9.2 minutes at a calm 130 words per minute. Aim to finish the last slide by minute 9 and leave the rest for questions.

## Timing at a glance

| Slide | Title | Time |
|---|---|---|
| 1 | LedgerNet | 0:15 |
| 2 | The double-spend problem | 0:50 |
| 3 | Agree on order, then apply | 0:55 |
| 4 | Architecture of a node | 1:00 |
| 5 | Raft: agreeing on the order | 1:10 |
| 6 | Raft: surviving failures | 1:05 |
| 7 | Ledger rules and security | 0:45 |
| 8 | How we verified it | 0:55 |
| 9 | What we measured | 1:20 |
| 10 | Lessons, limits, next steps | 0:55 |
| | **Total** | **9:10** |

Suggested split if three of you present: Pranjal slides 1 to 3 and 5 to 6 (problem, idea, Raft), Anushka slides 7 and 8 (ledger, security, verification), Vansh slides 4 and 9 (architecture, results), and anyone for slide 10.

---

## Slide 1: LedgerNet (0:15)

**On the slide**

- LedgerNet
- A fault-tolerant peer-to-peer payment ledger on five nodes
- Pranjal Garg, Anushka Sinha, Vansh Goyal
- Project 24, Distributed Systems, Monsoon 2026 (Team 14)

**Visual:** Dark title slide. Five connected nodes (n1 to n5) on the right; n4 is highlighted as the leader.

**Say**

> Hello everyone. We are team 14, and our project is LedgerNet: a payment ledger that lives on five computers instead of one bank server, and keeps working when some of them fail.

---

## Slide 2: The double-spend problem (0:50)

**On the slide**

- Alice has Rs 500 and sends all of it to Bob (via n1) and to Carol (via n4) at the same moment
- Both succeed? Rs 500 appears from nowhere
- Four promises: No double spending | Money is conserved | All nodes agree | Confirmed payments survive any 2 crashes

**Visual:** Left: Alice with two arrows to Bob and Carol. Right: four promise cards with icons.

**Say**

> A normal bank keeps every balance on one computer. If it fails, everything stops. Our system keeps the ledger on five computers, and they must always agree. The hard case is a double spend. Alice has five hundred rupees and, at the same moment, sends all of it to Bob through one node and to Carol through another. If each node decided alone, both would succeed and money would appear from nowhere. Money is created only at the start, and there are no fees. So we promise four things: no double spending, money is conserved, all nodes agree, and a payment we confirm survives the crash of any two nodes.

**If asked (backup facts)**

- Conservation: the sum of all balances always equals the amount created at the start (no fees, no minting after the start).
- Durability: tolerating 2 crashes follows from needing 3 of 5 nodes to store an entry.

---

## Slide 3: Agree on order, then apply (0:55)

**On the slide**

- Signed transfer -> Raft log (same order on all 5 nodes) -> Ledger rules (same on all 5 nodes) -> Same balances
- 5 nodes | 3 votes = majority | 2 crashes tolerated
- Crash faults only: nodes may stop and restart, but they do not lie

**Visual:** Four-step flow with the Raft step highlighted, and three big-number callouts underneath.

**Say**

> Our idea is to agree on the order first, and then apply the same rules everywhere. Every transfer is signed. Raft puts it at a fixed position in a log that all five nodes share. Each node then processes that log top to bottom with identical, deterministic rules, so they end with identical balances. The log is the single source of truth, and balances are just what you get by replaying it. Whichever of Alice's two payments comes first wins, on every node. We assume nodes can crash and restart, and that the network can lose messages or split. With five nodes a majority is three, so two can fail. Lying nodes are out of scope.

**If asked (backup facts)**

- Technical name: state machine replication over total-order broadcast.
- FLP: consensus cannot be guaranteed to terminate in a fully asynchronous system, so Raft is always safe and makes progress when a stable leader can reach a majority.

---

## Slide 4: Architecture of a node (1:00)

**On the slide**

- Architecture figure: wallet, Ledger service, RaftNode, ledger state machine, write-ahead log, gRPC transport
- 145 bytes: size of one signed transfer
- 3 of 5: nodes that must store an entry
- fsync: before any acknowledgement

**Visual:** The architecture figure (one node, colour-coded by owner) with three fact callouts on the right.

**Say**

> Here is one node. We run five of these as separate processes. Each node keeps its own copy of the log and the balances on its own disk. A wallet signs a transfer and sends it to any node. A follower redirects it to the leader. The leader's Ledger service does a quick check of format and signature, so obvious garbage never enters the log, and hands the transfer to Raft. Raft saves it to the write-ahead log, sends it to the other nodes, and once three have saved it, the entry is committed. Then every node applies it through the ledger and the verdict goes back to the wallet. The three layers, consensus, ledger and storage, and networking, were built by the three of us against fixed interfaces, so we could work in parallel.

**If asked (backup facts)**

- Colours in the figure: teal is Pranjal (consensus), amber is Anushka (ledger, storage, security), indigo is Vansh (network, runtime, tests).
- Each interface (LogStore, SnapshotStore, StateMachine, Transport, Consensus) has an in-memory stand-in, so each of us tested alone and then swapped in the real parts one at a time.

---

## Slide 5: Raft: agreeing on the order (1:10)

**On the slide**

- 1 Elect: a follower that hears no leader for 150 to 300 ms asks for votes; 3 of 5 wins; only an up-to-date log can win
- 2 Replicate: the leader appends each transfer and sends it; followers check their log matches, then copy
- 3 Commit: stored on 3 of 5 and from the leader's own term; then applied in order
- Log diagram of the five nodes: index 3 is on three nodes, so it is committed

**Visual:** Left: three numbered steps. Right: the five nodes' logs, with the committed line after index 3.

**Say**

> Raft does three jobs. First, it elects a leader. If a follower hears nothing for a random 150 to 300 milliseconds, it asks for votes. A node votes only for a candidate whose log is at least as up to date as its own, and three of five votes wins. Because any two groups of three among five share at least one node, a committed entry can never be lost or contradicted. Second, the leader appends each transfer to its log and sends it to the followers, who check that their logs match and then copy it. Third, an entry is committed once it is on three of the five nodes and belongs to the leader's own term. On the right, index three is on three nodes, so it is committed; nodes three and five are behind and will catch up. Committed entries are then applied in order.

**If asked (backup facts)**

- The 150 to 300 ms election timeout is the experiment setting; the code default is 300 to 600 ms. Heartbeats go out every 30 ms in the experiments (75 ms by default).
- A new leader first appends a NOOP of its own term so that entries from earlier terms can commit safely (Figure 8 in the Raft paper).
- A follower replaces only entries whose term differs and never deletes entries that match, so a delayed duplicate message cannot erase newer data.

---

## Slide 6: Raft: surviving failures (1:05)

**On the slide**

- Save before replying: votes and new entries are on disk (fsync) before any reply
- Snapshot + replay: every 1,000 entries take a snapshot and trim the log; a restart loads it and replays only the tail
- Far-behind node: if the leader already trimmed what it needs, it sends the whole snapshot
- Network splits: CheckQuorum (no majority, no leader) and PreVote (a cut-off node cannot disrupt the cluster)

**Visual:** Four cards in a 2 by 2 grid, each with an icon.

**Say**

> Now the failures. Raft writes its vote and every new entry to disk before replying, so a restarted node can never forget a promise. On restart a node loads its latest snapshot and replays only the log after it. Every thousand entries we save a snapshot, to disk first, and only then trim the log. If a follower is so far behind that the leader already trimmed what it needs, the leader sends the whole snapshot. For network splits we added two protections. CheckQuorum makes a leader that cannot reach a majority step down, so the smaller side refuses new payments. PreVote lets a cut-off node ask first, so it cannot disrupt the cluster when it reconnects. The result: kill any two nodes and the other three carry on; restart them and they come back from their own disk, then catch up from the leader.

**If asked (backup facts)**

- A snapshot is saved durably (temporary file, fsync, rename) before the log is trimmed; that order is never reversed.
- Without PreVote, a node that was isolated keeps raising its term and forces a needless election when it rejoins.

---

## Slide 7: Ledger rules and security (0:45)

**On the slide**

- Same checks, same order, on every node
- 1 Decodes, amount above 0, sender differs from recipient
- 2 Ed25519 signature is valid
- 3 Nonce is exactly the last nonce + 1
- 4 Balance is enough; if not, rejected but the nonce is still used
- A transfer is 145 bytes: sender 32, recipient 32, amount 8, nonce 8, signature 64 (+1 type byte)
- Hash chain: each entry mixes in the previous hash, so equal hashes mean identical history

**Visual:** Left: the checks. Right: the 145-byte transfer as segments, and three linked hash-chain blocks.

**Say**

> On top of the order, the ledger applies the same rules on every node. A transfer is exactly 145 bytes with an Ed25519 signature, so changing one byte breaks it. Each node checks format, amount, signature, then the nonce, which must be exactly one more than the last, and finally the balance. A transfer rejected for low funds still uses its nonce, so it can never be replayed later. There is no randomness, clock or floating point in this path. Every entry also extends a SHA-256 hash chain, so comparing two short hashes shows at once whether two nodes agree.

**If asked (backup facts)**

- With the same nonce the second transfer is rejected for a bad nonce; with consecutive nonces it is rejected for insufficient funds.
- Amounts are whole paise, so there are no floating-point numbers anywhere near the ledger.

---

## Slide 8: How we verified it (0:55)

**On the slide**

- 810 test cases | 200 seeded chaos runs | 5 of 5 injected bugs caught | 19 end-to-end tests on 5 real processes
- Raft lab: crashes, partitions, loss; safety rules checked every 20 ms of simulated time
- Ledger tested against a simple reference ledger on generated transfer streams
- Log and snapshot files cut at every byte
- Auditor re-checks hash chain, nonces and total money after every scenario

**Visual:** Four big-number callouts on the left; four short bullets on the right.

**Say**

> How do we know it works? There are 810 automated test cases. The Raft engine runs in a simulated clock and network with crashes, partitions and message loss, and checks its safety rules continuously, across 200 seeded chaos runs. Because the clock is simulated, a minute of cluster life takes milliseconds, and any failing run can be replayed from its seed. We also broke the code on purpose in five ways, and every break made a test fail. The ledger is tested against a simple reference ledger on thousands of generated transfer streams. Nineteen end-to-end tests run on five real processes. And after each scenario an independent auditor re-reads every node's files and re-checks the hash chain, nonces and total money.

**If asked (backup facts)**

- The five deliberate bugs included: committing old-term entries by counting copies, skipping the log check when voting, not saving the vote before replying, truncating entries whose terms match, and removing CheckQuorum.
- The 200 chaos runs and all 507 Raft tests passed on the final code.

---

## Slide 9: What we measured (1:20)

**On the slide**

- Recovery time of a returning node: full replay 1,974 ms and 6,592 ms; with snapshots 479 ms and 767 ms (10,000 and 50,000 entries)
- 219 ms mean election time after the leader is killed (5 runs)
- 0 of 2,857 acknowledged transfers lost when the leader is killed under load
- p99 commit latency below 45 ms up to 400 transfers per second
- One laptop, five nodes and the load generator on the same machine

**Visual:** Left: native bar chart of recovery time. Right: four result callouts.

**Say**

> Now the results, measured on one laptop with all five nodes on the same machine. In the demo, the double spend gave exactly one winner, the same on all five nodes. When we killed the leader under load, a new one was elected in about 220 milliseconds on average, over five runs, and none of the 2,857 acknowledged transfers was lost. In the partition scenario, the cut-off leader answered with a timeout instead of claiming success, and after healing it discarded its uncommitted entry. A lagging node was brought up to date by one snapshot, installed in 18 milliseconds, instead of replaying three thousand entries. For latency, up to 400 transfers per second everything commits, with a 99th percentile under 45 milliseconds; the cluster saturates at roughly 560 to 590. For recovery, with a 50,000-entry log, a returning node took 6.6 seconds with full replay but under 0.8 seconds with snapshots. The final audit passed on all five nodes. These are laptop numbers without real network latency, so treat them as relative, not absolute.

**If asked (backup facts)**

- Latency by offered load (p50 / p99 in ms): 50 tx/s 10.1 / 18.9; 100 tx/s 9.9 / 23.9; 200 tx/s 8.8 / 25.3; 400 tx/s 8.5 / 43.6; 800 tx/s 840 / 1065 (saturated, 584 committed per second).
- Failover: election 189 to 235 ms and first commit 191 to 240 ms after the kill, in five runs; election timeout was configured at 150 to 300 ms.
- The numbers exclude real network latency because everything runs on one machine.

---

## Slide 10: Lessons, limits, next steps (0:55)

**On the slide**

- Learned: simulation proved the rules, but only real storage exposed a 4x slowdown with a node down (fixed: 2.05 s to 0.57 s)
- Learned: running on Python 3.10 found a shutdown bug that 3.12 hid
- Limits: crash faults only, fixed five nodes, balance reads can lag, one machine only
- Next: nodes on separate machines, always up-to-date reads, a Byzantine-tolerant version
- Questions?

**Visual:** Dark closing slide with three columns (Learned, Limits, Next) and Questions at the bottom.

**Say**

> Three lessons. First, simulation proved our safety rules, but only real storage exposed a slowdown: with a node down, commits ran four times slower because the snapshot was re-read on every attempt. Keeping it in memory fixed it, from about two seconds to 0.57. Second, running on Python 3.10 found a shutdown bug that 3.12 hid. The limits: crash faults only, a fixed five nodes, balance reads can lag, and our numbers come from one machine. Next steps are nodes on separate machines, always up-to-date reads, and a Byzantine-tolerant version. The most important point for us: the three of us could build in parallel because the interfaces were fixed first. Thank you, we are happy to take questions.

---

## Likely questions and short answers

**Why Raft and not PBFT?** We chose crash-fault scope. Raft needs 2f+1 nodes (5 for f=2) and few messages; PBFT needs 3f+1 nodes and O(n^2) messages per decision, and would need protection against lying nodes.

**How exactly is a double spend stopped?** Three things together: one agreed order of transfers, a per-account nonce that must be exactly the last one + 1, and deterministic rules. The second of two conflicting transfers is rejected identically on every node.

**What if two nodes both think they are leader?** Each term has at most one leader (one saved vote per term, majority of 3). An old leader cannot commit without a majority, steps down by CheckQuorum, and its uncommitted entries are overwritten. We saw this in the partition demo.

**What if the leader crashes right after confirming a payment?** It only confirms after the entry is stored on 3 of 5 nodes. The vote rule means any new leader holds that entry. In the leader-kill demo, 0 of 2,857 acknowledged transfers were missing.

**What happens if 3 of 5 nodes are down?** Nothing commits until a third node returns (scenario S7), because no majority exists. It stays safe, it just stops making progress.

**Are balance reads always up to date?** No. A balance query reads the answering node's local copy, which may be a moment behind. Always-fresh reads (ReadIndex) were a stretch goal we did not build.

**Is the hash chain tamper-proof?** It detects: nodes compare hashes and a rewritten history shows up. With crash-fault consensus it cannot prevent a malicious majority from rewriting history.

**Did you run it on separate machines?** Not yet. Every node is a separate process talking real gRPC, but they run on one machine. The SSH launcher mode is not implemented; a script runs the experiments with all five nodes on one RCE compute node.

**Why snapshots?** Without them a restarting node replays the whole log: 6.6 s at 50,000 entries. With snapshots every 1,000 entries it needs under 0.8 s, and a far-behind node can be caught up in one message.

**Why is a transfer exactly 145 bytes?** 1 type byte + 32 sender + 32 recipient + 8 amount + 8 nonce + 64 signature = 145.

## Live demo (optional, 2 minutes if time allows)

Run `GRPC_ENABLE_FORK_SUPPORT=0 python -m cluster.demo --only s1 s3` from `source/` after `make proto`. S1 shows exactly one of two conflicting transfers applied and identical hashes on all five nodes. S3 shows the cut-off leader answering TIMEOUT while the majority keeps committing. Record it beforehand as a backup in case the live run has problems.
