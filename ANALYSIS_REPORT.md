# Distributed Leader Election — Analysis Report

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
| Best case | Bully | 9 | 8 | 1 | 1.185 |
| Worst case | Bully | 1 | 73 | 3 | 3.503 |
| Best case | Ring | 9 | 17 | 10 | 2.659 |
| Worst case | Ring | 1 | 17 | 10 | 2.614 |

```
========================================================================
ELECTION METRICS SUMMARY (Leader 10 failed, new leader = 9)
========================================================================
Scenario                       Messages     Hops     Time (s)
------------------------------------------------------------------------
Bully - Best (Node 9)                 8        1        1.185
Bully - Worst (Node 1)               73        3        3.503
Ring - Best (Node 9)                 17       10        2.659
Ring - Worst (Node 1)                17       10        2.614
========================================================================
```

## Analysis

### Message complexity

The **Bully** algorithm shows a large gap between best and worst initiators. When Node 9
starts the election, it only messages higher ID 10 (dead), receives no `OK`, and immediately
broadcasts `COORDINATOR` to nodes 1–8 — **O(n)** messages. When Node 1 starts, it floods
`ELECTION` to all higher nodes; each responder triggers another election wave upward,
producing **O(n²)** messages in the worst case (73 vs 8 here).

The **Ring** algorithm passes a single election token around the logical ring. With one
failed node, the token visits each surviving node once, then the initiator announces the
leader — **O(n)** messages regardless of initiator (17 vs 17).
Worst-case ring cost is dominated by ring circumference (9 hops of token + broadcast), not
initiator rank.

### Network hops (turnaround rounds)

Hops measure sequential depth: simultaneous sends in one wave count as one hop. Bully’s
best case completes in **1** hops (election probe + coordinator wave), while
worst case needs **3** hops as challenges cascade up the ID ladder. Ring
election requires the token to traverse **~n−1** live nodes (10 hops worst case)
plus one announcement wave.

### Simulated wall-clock time

Every message pays 50 ms latency, so total time correlates with message count and hop depth.
Bully best case finishes fastest (1.185 s) because few messages are sent.
Bully worst case is slowest among bully runs (3.503 s). Ring times
(2.659 s – 2.614 s) are predictable and similar across
initiators since message volume is stable.

### Conclusion

| Criterion | Bully | Ring |
|-----------|-------|------|
| Best-case messages | Lower (8) | Moderate (17) |
| Worst-case messages | Much higher (73) | Stable (17) |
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
