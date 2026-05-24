# Assignment 3 — Distributed Leader Election

Implements and compares **Bully** and **Ring** leader election with 10 isolated processes,
message-passing only, simulated 50 ms WAN latency, and metrics for best/worst initiators.

## Files

| File | Description |
|------|-------------|
| `network.py` | Message broker, latency injection, hop/message metrics |
| `bully_node.py` | Bully algorithm node process |
| `ring_node.py` | Ring algorithm node process |
| `simulator.py` | Runs all four scenarios and writes report/logs |
| `logs/` | Step-by-step execution traces |
| `ANALYSIS_REPORT.md` | 1–2 page comparison table and analysis |

## Run

```bash
python simulator.py
```

Options:

- `--quiet` — hide per-message console output (logs still written)

## Scenarios

1. Leader Node 10 fails.
2. **Best case:** Node 9 detects failure and starts election.
3. **Worst case:** Node 1 detects failure and starts election.

Metrics: total messages, network hops, wall-clock time (with 50 ms per send).

## Requirements

- Python 3.9+ (stdlib only — no pip packages required)

## Push to GitHub

```bash
# From this folder (after creating an empty repo on GitHub)
git init
git add .
git commit -m "Add Bully and Ring leader election simulation"
git branch -M main
git remote add origin https://github.com/YOUR_USERNAME/distributed-leader-election.git
git push -u origin main
```

Or with GitHub CLI:

```bash
gh repo create distributed-leader-election --public --source=. --remote=origin --push
```
