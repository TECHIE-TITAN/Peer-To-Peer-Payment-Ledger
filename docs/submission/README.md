# Submission materials

Everything handed in for Project 24 (Distributed Systems, Monsoon 2026, Team 14) is in this repository.

| Item | Where |
|---|---|
| Source code | This repository: [ledgernet/](../../ledgernet), [tests/](../../tests), [cluster/](../../cluster), [experiments/](../../experiments), [tools/](../../tools), [bench/](../../bench), [analysis/](../../analysis), [proto/](../../proto) |
| README | [README.md](../../README.md) at the repository root (setup, demo, tests, experiments, layout) |
| Report | [report/report.pdf](report/report.pdf), 14 pages. Markdown source: [report/report.md](report/report.md) |
| Presentation | [presentation/presentation.pptx](presentation/presentation.pptx), 10 slides with speaker notes (about 9 minutes) |
| Slide-by-slide script | [presentation/slides.md](presentation/slides.md): slide content, script, timing, backup facts and likely questions |
| Experiment tables behind the report | [report/experiment_tables/](report/experiment_tables) |
| Design documents | [docs/implementation.md](../implementation.md), the team roles guide, [docs/decisions.md](../decisions.md), [ledgernet/raft/README.md](../../ledgernet/raft/README.md) |

## Run it

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
make proto
GRPC_ENABLE_FORK_SUPPORT=0 python -m cluster.demo --auto    # live demo: S1, S3, S2, S9, then the offline audit
pytest -q --ignore=tests/e2e                                # unit, contract, Raft, ledger, storage, network tests
pytest tests/e2e                                            # end-to-end scenarios on five real processes
```

A successful demo ends with `AUDIT n1: PASS` through `AUDIT n5: PASS`, `CROSS-CHECK: PASS` and `RESULT: PASS`.

## Scope and limitations

- Crash faults only: nodes may stop and restart, but they do not lie.
- The cluster is a fixed five nodes, all started as separate processes on one machine. Spreading them over separate machines (SSH mode) is not implemented; `cluster/run_rce_experiments.sh` runs the experiments with all five nodes on a single RCE compute node.
- Balance reads come from the answering node's local copy and may be a moment behind.
- The report's measurements come from one laptop, so they exclude real network latency.
