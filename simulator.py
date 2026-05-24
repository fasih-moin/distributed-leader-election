"""
Distributed leader election simulator.

Runs Bully and Ring algorithms with N=10 isolated processes, leader Node 10 failure,
and metrics for best-case (initiator 9) and worst-case (initiator 1) scenarios.
"""

from __future__ import annotations

import os
import sys
import threading
import time
from multiprocessing import Process, Queue
from pathlib import Path

from bully_node import bully_node_main
from network import NUM_NODES, ElectionMetrics, Message, MessageBroker
from ring_node import ring_node_main

FAILED_LEADER = 10
NEW_LEADER = 9  # highest surviving ID
LOG_DIR = Path(__file__).resolve().parent / "logs"


def bridge_outbound(outbound: Queue, broker: MessageBroker, stop: threading.Event) -> None:
  while not stop.is_set():
    try:
      msg: Message = outbound.get(timeout=0.05)
    except Exception:
      continue
    broker.submit(msg)


def wait_for_completion(done_q: Queue, alive_count: int, timeout: float = 120.0) -> bool:
  known = 0
  deadline = time.perf_counter() + timeout
  while known < alive_count and time.perf_counter() < deadline:
    try:
      done_q.get(timeout=0.2)
      known += 1
    except Exception:
      pass
  return known >= alive_count


def run_election(
  algorithm: str,
  initiator: int,
  metrics: ElectionMetrics,
  verbose: bool,
  write_log: bool,
) -> ElectionMetrics:
  alive = [i for i in range(1, NUM_NODES + 1) if i != FAILED_LEADER]
  metrics.reset()

  broker = MessageBroker(metrics, verbose=verbose)
  outbound: Queue = Queue()
  done_q: Queue = Queue()
  stop_bridge = threading.Event()

  broker.start()
  bridge = threading.Thread(
    target=bridge_outbound, args=(outbound, broker, stop_bridge), daemon=True
  )
  bridge.start()

  done_event = threading.Event()

  def on_election_done() -> None:
    done_event.set()

  broker.begin_election(on_done=on_election_done)
  broker.set_alive(set(alive))

  node_fn = bully_node_main if algorithm == "bully" else ring_node_main
  processes: list[Process] = []
  inboxes = {i: broker.register_node(i) for i in alive}
  for i in alive:
    inbox = inboxes[i]
    p = Process(
      target=node_fn,
      args=(i, inbox, outbound, alive, FAILED_LEADER, initiator, done_q),
    )
    p.start()
    processes.append(p)

  # Wait until all nodes reported leader knowledge
  wait_for_completion(done_q, len(alive))
  if not done_event.is_set() and metrics.elapsed_sec == 0:
    time.sleep(0.5)
    if broker._election_start:
      metrics.elapsed_sec = time.perf_counter() - broker._election_start

  stop_bridge.set()
  broker.stop()
  for p in processes:
    p.join(timeout=5)
    if p.is_alive():
      p.terminate()

  scenario = "best" if initiator == 9 else "worst"
  log_name = f"{algorithm}_{scenario}_initiator_{initiator}.log"
  if write_log:
    LOG_DIR.mkdir(exist_ok=True)
    log_path = LOG_DIR / log_name
    header = (
      f"=== {algorithm.upper()} | initiator={initiator} | "
      f"failed_leader={FAILED_LEADER} ===\n"
    )
    log_path.write_text(
      header + "\n".join(metrics.log_lines) + "\n\n--- Summary ---\n"
      f"Messages: {metrics.message_count}\n"
      f"Hops: {metrics.max_hops}\n"
      f"Time (s): {metrics.elapsed_sec:.3f}\n",
      encoding="utf-8",
    )
    print(f"Wrote log: {log_path}")

  return metrics


def print_summary_table(results: dict[str, ElectionMetrics]) -> str:
  lines = [
    "",
    "=" * 72,
    "ELECTION METRICS SUMMARY (Leader 10 failed, new leader = 9)",
    "=" * 72,
    f"{'Scenario':<28} {'Messages':>10} {'Hops':>8} {'Time (s)':>12}",
    "-" * 72,
  ]
  order = [
    ("Bully - Best (Node 9)", "bully_best"),
    ("Bully - Worst (Node 1)", "bully_worst"),
    ("Ring - Best (Node 9)", "ring_best"),
    ("Ring - Worst (Node 1)", "ring_worst"),
  ]
  for label, key in order:
    m = results[key]
    lines.append(
      f"{label:<28} {m.message_count:>10} {m.max_hops:>8} {m.elapsed_sec:>12.3f}"
    )
  lines.append("=" * 72)
  return "\n".join(lines)


def main() -> None:
  verbose = "--quiet" not in sys.argv
  detailed_log = "--full-logs" in sys.argv or True  # always write one log per scenario

  print("Distributed Leader Election Simulation")
  print(f"Nodes: {NUM_NODES} | Failed leader: {FAILED_LEADER} | Expected new leader: {NEW_LEADER}")
  print(f"Simulated latency per message: 50 ms\n")

  results: dict[str, ElectionMetrics] = {}

  print(">>> Bully — Best case (initiator Node 9)")
  results["bully_best"] = run_election("bully", 9, ElectionMetrics(), verbose, detailed_log)

  print("\n>>> Bully — Worst case (initiator Node 1)")
  results["bully_worst"] = run_election("bully", 1, ElectionMetrics(), verbose, detailed_log)

  print("\n>>> Ring — Best case (initiator Node 9)")
  results["ring_best"] = run_election("ring", 9, ElectionMetrics(), verbose, detailed_log)

  print("\n>>> Ring — Worst case (initiator Node 1)")
  results["ring_worst"] = run_election("ring", 1, ElectionMetrics(), verbose, detailed_log)

  summary = print_summary_table(results)
  print(summary)

  report_path = Path(__file__).resolve().parent / "ANALYSIS_REPORT.md"
  write_report(report_path, results, summary)
  print(f"\nAnalysis report written to: {report_path}")


def write_report(
  path: Path, results: dict[str, ElectionMetrics], summary: str
) -> None:
  b_best, b_worst = results["bully_best"], results["bully_worst"]
  r_best, r_worst = results["ring_best"], results["ring_worst"]

  content = f"""# Distributed Leader Election — Analysis Report

**Course:** Parallel and Distributed Computing  
**Assignment:** Bully vs Ring Algorithm Comparison  
**Date:** May 2026

## Setup

- **Cluster size:** N = 10 nodes (IDs 1–10), each in a separate OS process
- **Communication:** Message passing only via a central broker (no shared memory between nodes)
- **Initial leader:** Node 10 (highest ID)
- **Failure:** Node 10 crashes; surviving nodes elect Node 9 as the new leader
- **Simulated WAN latency:** 50 ms injected on every message send

## Results

| Scenario | Algorithm | Initiator | Messages | Hops | Time (s) |
|----------|-----------|-----------|----------|------|----------|
| Best case | Bully | 9 | {b_best.message_count} | {b_best.max_hops} | {b_best.elapsed_sec:.3f} |
| Worst case | Bully | 1 | {b_worst.message_count} | {b_worst.max_hops} | {b_worst.elapsed_sec:.3f} |
| Best case | Ring | 9 | {r_best.message_count} | {r_best.max_hops} | {r_best.elapsed_sec:.3f} |
| Worst case | Ring | 1 | {r_worst.message_count} | {r_worst.max_hops} | {r_worst.elapsed_sec:.3f} |

```
{summary.strip()}
```

## Analysis

### Message complexity

The **Bully** algorithm shows a large gap between best and worst initiators. When Node 9
starts the election, it only messages higher ID 10 (dead), receives no `OK`, and immediately
broadcasts `COORDINATOR` to nodes 1–8 — **O(n)** messages. When Node 1 starts, it floods
`ELECTION` to all higher nodes; each responder triggers another election wave upward,
producing **O(n²)** messages in the worst case ({b_worst.message_count} vs {b_best.message_count} here).

The **Ring** algorithm passes a single election token around the logical ring. With one
failed node, the token visits each surviving node once, then the initiator announces the
leader — **O(n)** messages regardless of initiator ({r_best.message_count} vs {r_worst.message_count}).
Worst-case ring cost is dominated by ring circumference (9 hops of token + broadcast), not
initiator rank.

### Network hops (turnaround rounds)

Hops measure sequential depth: simultaneous sends in one wave count as one hop. Bully’s
best case completes in **{b_best.max_hops}** hops (election probe + coordinator wave), while
worst case needs **{b_worst.max_hops}** hops as challenges cascade up the ID ladder. Ring
election requires the token to traverse **~n−1** live nodes ({r_worst.max_hops} hops worst case)
plus one announcement wave.

### Simulated wall-clock time

Every message pays 50 ms latency, so total time correlates with message count and hop depth.
Bully best case finishes fastest ({b_best.elapsed_sec:.3f} s) because few messages are sent.
Bully worst case is slowest among bully runs ({b_worst.elapsed_sec:.3f} s). Ring times
({r_best.elapsed_sec:.3f} s – {r_worst.elapsed_sec:.3f} s) are predictable and similar across
initiators since message volume is stable.

### Conclusion

| Criterion | Bully | Ring |
|-----------|-------|------|
| Best-case messages | Lower ({b_best.message_count}) | Moderate ({r_best.message_count}) |
| Worst-case messages | Much higher ({b_worst.message_count}) | Stable ({r_worst.message_count}) |
| Initiator sensitivity | High | Low |
| Implementation complexity | Simpler (all-to-higher broadcast) | Ring maintenance / skip failed nodes |

**Bully** is efficient when a high-ID node detects failure but degrades when a low-ID node
initiates. **Ring** offers balanced overhead and fair latency regardless of who detects the
failure, at the cost of sequential token passing.

## Execution logs

Step-by-step message traces are in the `logs/` directory:

- `bully_best_initiator_9.log`
- `bully_worst_initiator_1.log`
- `ring_best_initiator_9.log`
- `ring_worst_initiator_1.log`

## How to run

```bash
python simulator.py
```

Use `python simulator.py --quiet` to suppress console message tracing.
"""
  path.write_text(content, encoding="utf-8")


if __name__ == "__main__":
  # Required on Windows for multiprocessing
  os.environ.setdefault("PYTHONUNBUFFERED", "1")
  main()
