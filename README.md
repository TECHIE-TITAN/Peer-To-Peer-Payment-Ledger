# LedgerNet: A Fault-Tolerant Peer-to-Peer Payment Ledger

Project 24, Distributed Systems, Monsoon 2026. Team 14.

Pranjal Garg (2024101108), Anushka Sinha (2024101141), Vansh Goyal (2024101044)

LedgerNet is a permissioned payment ledger replicated over five nodes with no central server. Users send
Ed25519-signed transfers; every account has a balance and a per-account nonce for replay protection. The five
nodes agree on one total order of transfers using **Raft** (implemented from scratch, crash faults only), and each
node then validates and applies the committed transfers with the same deterministic rules, so all five hold
identical balances even when nodes crash, messages are lost, or the network splits.

## What is in this repository

| Item | Where |
|---|---|
| Source code | `source/`: all the code, the tests and the design documents (the whole system lives here) |
| Project report | `report.pdf` (14 pages). Its Markdown source, figures and the summary tables of the experiment runs are in `report_source/` |
| Presentation | `presentation.pptx` (8 to 10 minutes) |
| Slide-by-slide content and speaker script | `slides.md` |
| This file | `README.md` (continuous-integration settings are in `.github/`) |

## Requirements

- Linux or macOS, Python 3.10 or newer (developed on 3.12; the continuous-integration job uses 3.10).
- No network access is needed once the packages are installed: every node runs on localhost.

## Setup

```bash
cd source
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
make proto            # generates the gRPC code (grpcio-tools is already a dependency)
```

## Run the live demo

Five node processes start on your machine and talk gRPC over localhost. The demo runs four scenarios and finishes
by stopping every node and auditing their data directories offline.

```bash
GRPC_ENABLE_FORK_SUPPORT=0 python -m cluster.demo --auto       # no pauses
GRPC_ENABLE_FORK_SUPPORT=0 python -m cluster.demo              # press Enter between steps
GRPC_ENABLE_FORK_SUPPORT=0 python -m cluster.demo --only s1 s3 # choose scenarios
```

The scenarios are S1 (double spend), S3 (network partition), S2 (leader killed under load) and S9 (a lagging node
catches up from a snapshot). Every step prints a table with each node's role, term, commit index and state hash.
All five hashes must agree, except in the middle of the partition, where they differ on purpose. A successful
run ends with `AUDIT n1: PASS` through `AUDIT n5: PASS`, `CROSS-CHECK: PASS` and `RESULT: PASS`.

## Run the tests

```bash
pytest -q --ignore=tests/e2e     # unit, contract, Raft, ledger, storage and networking tests
pytest tests/e2e                 # end-to-end scenarios on five real processes (about 1.5 minutes)
make fuzz-raft                   # 200 randomized Raft chaos runs (about 5 minutes)
make lint                        # black and ruff
```

## Use a cluster by hand

`cluster/cluster.local.yaml` describes five nodes on ports 50051 to 50055.

```bash
python -m ledgernet.net.tls generate pki n1 n2 n3 n4 n5     # once: the cluster's certificates (see Security)
python -m ledgernet.client.wallet keygen alice bob
python -m ledgernet.client.wallet genesis --out config/genesis.json alice=500 bob=500
for i in 1 2 3 4 5; do python -m ledgernet.node --config cluster/cluster.local.yaml --id n$i & done
python -m ledgernet.client.wallet send alice bob 25.50
python -m ledgernet.client.wallet balance bob
python -m ledgernet.client.wallet status        # role, term, commit index and state hash of every node
python tools/audit.py --genesis config/genesis.json data/n1 data/n2 data/n3 data/n4 data/n5   # after stopping
```

## Security

The cluster runs over **mutual TLS** whenever its YAML has a `tls: {dir: pki}` section (`cluster/cluster.local.yaml`
does, and the launcher, the demo and the tests create certificates automatically).

| Who | Certificate | May use |
|---|---|---|
| a node (`n1` to `n5`) | its own | the Raft service, and only with its own id in the message (n2 cannot vote or lead as n3) |
| the operator | `admin` | the Admin (fault-injection) service |
| a wallet or load generator | `client` | the Ledger service |

A caller without a certificate signed by the cluster CA is refused during the TLS handshake. The Admin service is not
served at all unless a node is started with `--enable-admin` (the launcher does, for the demo and the tests), and each
node binds to the host in its config (`127.0.0.1` for a local cluster), not to every interface. The wallet reads its
certificate from the config's `tls` section, or from `--tls-dir`. Delete the `tls` section to run without TLS; a node
then logs a warning, because anyone who can reach its port could forge Raft messages or inject faults.

TLS decides who may reach a node. The money is protected separately: every transfer carries its sender's Ed25519
signature and a nonce, and every node re-checks both. Still out of scope: nodes that lie (crash faults only), private
keys at rest are not passphrase-protected, and a signed transfer has no cluster id, so it is not bound to one cluster.

## Experiments

```bash
python -m experiments.failover --runs 10                       # add --no-tls to measure a plaintext cluster instead
python -m experiments.latency --rates 50 100 200 400 800 1200
python -m experiments.recovery --lengths 10000 50000 --intervals 0 1000 --runs 3
python analysis/failover.py results/failover/<timestamp> --out results/figures
```

Results are written to `results/<experiment>/<timestamp>/`.

## Run on the RCE cluster (SLURM)

Run on a compute node, not on the login (master) node. The system Python on the compute nodes is old, so use
`/usr/bin/python3.11`. Keep node data on the node's local disk (`/tmp`), not on the shared home folder, because `fsync`
on a network filesystem distorts every latency number. The script below does this for you.

```bash
# once, on the login node: get the code and make a virtual environment
git clone https://github.com/TECHIE-TITAN/Peer-To-Peer-Payment-Ledger.git LedgerNet && cd LedgerNet/source
/usr/bin/python3.11 -m venv ~/ln-venv && source ~/ln-venv/bin/activate
pip install -e ".[dev]" && make proto

# the three experiments (all 5 nodes and the load generator on one compute node), as a batch job
sbatch cluster/run_rce_experiments.sh
squeue -u $USER                      # is it running?
tail -f rce-run-<jobid>.log          # follow it; results end up in source/results/
sacct -j <jobid>                     # state when it has finished

# or work interactively on a compute node: the demo and the tests
salloc -N 1 -c 12 --time=01:00:00
srun --pty bash -l                   # a shell on the compute node
cd LedgerNet/source && source ~/ln-venv/bin/activate
GRPC_ENABLE_FORK_SUPPORT=0 python -m cluster.demo --auto
pytest -q --ignore=tests/e2e
```

To copy the results to your laptop, run this on the laptop:

```bash
scp -r <user>@rce.iiit.ac.in:~/LedgerNet/source/results ~/rce-results
```

## Running on several machines (not tested)

The nodes take their address from the cluster file, so they can run on separate machines, but we have only run them
all on one machine. The steps would be:

1. Copy `cluster/cluster.local.yaml` to `cluster.yaml` and put each machine's real address in its node's `host`.
2. Generate the certificates once (`python -m ledgernet.net.tls generate pki n1 n2 n3 n4 n5`). Give each machine
   `ca.pem` plus its own `nX.pem` and `nX.key`. Keep the `client` and `admin` certificates on the machine that runs
   wallets and tools.
3. Put the same `cluster.yaml` and `config/genesis.json` on every machine, open the ports between them, and start
   one node per machine: `python -m ledgernet.node --config cluster.yaml --id n1` (then `n2` to `n5`).
4. Run wallets with `--tls-dir` pointing at the folder with the `client` certificate. On a slower network, raise the
   election timeout in the file.

## Layout of `source/`

```
ledgernet/
  common/      shared contracts: types, messages, transfer format, hashing, interfaces
  testing/     shared stand-ins: in-memory stores, ReferenceLedger, SingleNodeConsensus
  raft/        Raft consensus and its simulated test lab                       (Pranjal)
  ledger/      SQLite ledger                                                   (Anushka)
  storage/     write-ahead log and snapshot files                              (Anushka)
  net/         gRPC transport, fault injector, Ledger and Admin services       (Vansh)
  client/      client library and wallet CLI                                   (Vansh)
  node.py      node process wiring                                             (Vansh)
proto/         ledgernet.proto
tests/         contract/ raft/ ledger/ storage/ net/ bench/ analysis/ e2e/
tools/         offline auditor                                                 (Anushka)
bench/         load generator and benchmark accounts                           (Anushka)
analysis/      plots and tables from experiment results                        (Anushka)
cluster/       cluster launcher and the live demo                              (Vansh)
experiments/   failover, latency and recovery experiments                     (Vansh)
docs/          implementation plan, team guide, decision log
```

Documentation inside the source: `source/docs/implementation.md` (the design and interfaces),
`source/ledgernet/raft/README.md` (the Raft design note) and `source/docs/decisions.md`.

## Scope and limitations

- Crash faults only: nodes may stop and restart, but they do not lie. The hash chain lets nodes detect a rewritten
  history by comparing with each other; it cannot stop a malicious majority.
- The cluster is a fixed five nodes; there is no adding or removing nodes.
- Balance reads come from the node's local copy and may be a moment behind.
- The cluster launcher runs all five nodes on one machine. Spreading them over separate machines (SSH mode) is not
  implemented (see above for the untested steps). `cluster/run_rce_experiments.sh` runs the experiments with all five nodes on a single RCE compute node.
- The measurements in the report come from one laptop, so they do not include real network latency.
