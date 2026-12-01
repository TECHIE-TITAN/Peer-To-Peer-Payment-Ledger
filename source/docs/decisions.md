# Decision log

Open decisions from the team guide, with the choice made and why. Update the status when the team changes one.

| # | Decision | Choice | Status | Why |
|---|---|---|---|---|
| 1 | Scope | Fixed 5 nodes (n1 to n5), crash faults only (no lying nodes), money created only at genesis, no fees | Decided | Removes membership changes and Byzantine handling, which would double the work. Matches the project brief ("Raft for crash faults"). |
| 2 | Insufficient-funds rule | A payment rejected for lack of money still uses up its nonce | Decided (A) | Already in implementation.md 3.6. Stops a rejected payment being replayed once the account is funded. |
| 3 | Balance reads | Read the node's local copy; may be a moment behind. Linearizable reads (ReadIndex) are a stretch goal | Decided (P) | Local reads need nothing from Raft. ReadIndex can be added later through a `CONTRACT:` PR. |
| 4 | "Tamper-proof" wording | "With crash faults only, the hash chain detects a rewritten history by comparing nodes, but it cannot stop a malicious majority from rewriting it." | Proposed (P and A) | Honest about what a crash-fault design guarantees. A to confirm for the report. |

## Security decisions

| Decision | Choice | Why |
|---|---|---|
| Who may talk to a node | Mutual TLS with a small cluster CA: one certificate per node, one for the operator (`admin`), one for wallets (`client`). A caller without a certificate is refused at the handshake | Without it anyone who could reach a port could forge Raft messages (a huge term knocks the leader over, shown in `tests/e2e/test_security.py`) or call the fault-injection service. gRPC's Python API cannot make client certificates optional, so wallets hold one too. |
| Raft authorization | A Raft message is accepted only from the certificate of the node id it names | A compromised or misused member cannot vote or lead as another node. |
| Admin service | Not served unless `--enable-admin`; then only for the `admin` certificate | It can partition the cluster; only tests, demos and the operator need it. |
| Bind address | The host in the cluster config, not every interface | The default local cluster is not reachable from the network. |
| Not done | Nodes that lie (crash faults only); a cluster id inside signed transfers (would change the frozen transfer format and needs both teammates' agreement); passphrase-protected private keys | Out of scope or a contract change. Listed as limitations in the report. |

## P-level decisions (Raft)

| Decision | Choice | Why |
|---|---|---|
| How tests handle time | A simulated-time event loop (`sim_clock.py`), not shortened timeouts | Real 300-600 ms timeouts, runs in milliseconds, and a seed replays exactly. 200 chaos seeds fit in the 5-minute budget. |
| Who starts and stops the transport | `RaftNode` | One owner, so start and stop order cannot get out of step. V must not call `transport.start` itself. |
| Leader election extras | PreVote and CheckQuorum are on by default (`RaftConfig`) | Needed for the partition demo: the minority leader steps down and a rejoining node cannot disrupt the cluster. |
| Events in the simulator | Off | `events.configure` stores one node id per process. |
| Python version | Code is written for 3.10 (no `asyncio.timeout` or `TaskGroup`); developed on 3.12 | CI runs 3.10. Only 3.12 is installed on the development laptop, so run the suite on RCE (3.10) before integration week. |
