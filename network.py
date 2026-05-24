"""
Central message router for the distributed election simulation.

Nodes communicate only through this broker (no shared state between node processes).
Each send incurs a simulated 50 ms WAN latency. Metrics: message count, hop depth, elapsed time.
"""

from __future__ import annotations

import queue
import threading
import time
from collections import defaultdict
from dataclasses import dataclass, field
from enum import Enum
from multiprocessing import Queue as MPQueue
from typing import Any, Callable


LATENCY_SEC = 0.05  # 50 ms per message
NUM_NODES = 10


class MsgType(str, Enum):
  ELECTION = "ELECTION"
  OK = "OK"
  COORDINATOR = "COORDINATOR"
  RING_ELECTION = "RING_ELECTION"
  LEADER_ANNOUNCE = "LEADER_ANNOUNCE"


@dataclass
class Message:
  src: int
  dst: int
  msg_type: MsgType
  payload: Any = None
  hop: int = 1


@dataclass
class ElectionMetrics:
  message_count: int = 0
  max_hops: int = 0
  elapsed_sec: float = 0.0
  log_lines: list[str] = field(default_factory=list)

  def reset(self) -> None:
    self.message_count = 0
    self.max_hops = 0
    self.elapsed_sec = 0.0
    self.log_lines.clear()


class MessageBroker:
  """
  Routes messages between node mailboxes with per-message latency.

  Nodes tag each outbound message with hop depth (initiator = 1, reply to hop-h = h+1).
  The broker delivers messages hop-by-hop so concurrent sends in one wave share a hop.
  """

  def __init__(self, metrics: ElectionMetrics, verbose: bool = True) -> None:
    self.metrics = metrics
    self.verbose = verbose
    self._inboxes: dict[int, MPQueue] = {}
    self._pending: dict[int, list[Message]] = defaultdict(list)
    self._pending_lock = threading.Lock()
    self._wake = threading.Event()
    self._alive: set[int] = set(range(1, NUM_NODES + 1))
    self._stop = threading.Event()
    self._thread: threading.Thread | None = None
    self._election_start: float | None = None
    self._know_leader: set[int] = set()
    self._on_done: Callable[[], None] | None = None
    self._next_hop_to_deliver = 1

  def register_node(self, node_id: int) -> MPQueue:
    inbox: MPQueue = MPQueue()
    self._inboxes[node_id] = inbox
    return inbox

  def set_alive(self, alive: set[int]) -> None:
    self._alive = set(alive)

  def is_alive(self, node_id: int) -> bool:
    return node_id in self._alive

  def start(self) -> None:
    self._stop.clear()
    self._thread = threading.Thread(target=self._run, daemon=True)
    self._thread.start()

  def stop(self) -> None:
    self._stop.set()
    self._wake.set()
    if self._thread:
      self._thread.join(timeout=10.0)

  def begin_election(self, on_done: Callable[[], None] | None = None) -> None:
    self._election_start = time.perf_counter()
    self._know_leader.clear()
    self._on_done = on_done
    self._next_hop_to_deliver = 1
    with self._pending_lock:
      self._pending.clear()

  def submit(self, msg: Message) -> None:
    with self._pending_lock:
      self._pending[msg.hop].append(msg)
    self._wake.set()

  def leader_known(self, node_id: int) -> None:
    self._know_leader.add(node_id)
    if self._know_leader >= self._alive and self._election_start is not None:
      self.metrics.elapsed_sec = time.perf_counter() - self._election_start
      if self._on_done:
        self._on_done()

  def _log(self, line: str) -> None:
    self.metrics.log_lines.append(line)
    if self.verbose:
      print(line)

  def _run(self) -> None:
    while not self._stop.is_set():
      self._wake.wait(timeout=0.05)
      self._wake.clear()
      if self._stop.is_set():
        break
      self._flush_ready_hops()

  def _deliver_hop(self, hop: int) -> None:
    """Deliver every message tagged with this hop before advancing."""
    while True:
      time.sleep(0.03)
      with self._pending_lock:
        wave = self._pending.pop(hop, [])
      if not wave:
        break
      for msg in wave:
        self.metrics.message_count += 1
        if msg.hop > self.metrics.max_hops:
          self.metrics.max_hops = msg.hop
        self._log(
          f"[Hop {msg.hop}] Node {msg.src} -> Node {msg.dst}: {msg.msg_type.value}"
          + (f" payload={msg.payload}" if msg.payload is not None else "")
        )
        time.sleep(LATENCY_SEC)
        if not self.is_alive(msg.dst):
          continue
        self._inboxes[msg.dst].put(msg)
        if msg.msg_type in (MsgType.COORDINATOR, MsgType.LEADER_ANNOUNCE):
          self.leader_known(msg.dst)
      time.sleep(0.05)

  def _flush_ready_hops(self) -> None:
    while True:
      with self._pending_lock:
        hop = self._next_hop_to_deliver
        if hop not in self._pending:
          break
      self._deliver_hop(hop)
      with self._pending_lock:
        self._next_hop_to_deliver = hop + 1
