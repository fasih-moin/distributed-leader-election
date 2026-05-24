"""
Bully leader election algorithm — one process per node.

On leader failure, a node sends ELECTION to all higher IDs. Any higher node replies OK
and runs its own election. The highest surviving ID broadcasts COORDINATOR.
"""

from __future__ import annotations

import queue
import time
from multiprocessing import Queue

from network import LATENCY_SEC, NUM_NODES, Message, MsgType

ELECTION_TIMEOUT = LATENCY_SEC * NUM_NODES * 6


def bully_node_main(
  node_id: int,
  inbox: Queue,
  outbound: Queue,
  alive_ids: list[int],
  failed_leader: int,
  initiator: int,
  done_event: Queue,
) -> None:
  alive = set(alive_ids)
  if node_id not in alive or node_id == failed_leader:
    return

  leader: int | None = None
  state = "idle"
  ok_received = False
  election_started_at = 0.0
  send_hop = 1
  higher = [j for j in range(node_id + 1, NUM_NODES + 1) if j in alive]

  def send(dst: int, msg_type: MsgType, payload=None) -> None:
    outbound.put(
      Message(src=node_id, dst=dst, msg_type=msg_type, payload=payload, hop=send_hop)
    )

  def announce_leader(leader_id: int) -> None:
    for j in range(1, node_id):
      if j in alive:
        send(j, MsgType.COORDINATOR, leader_id)

  def become_leader() -> None:
    nonlocal leader, state
    leader = node_id
    state = "idle"
    announce_leader(node_id)
    done_event.put(node_id)

  def start_election(trigger_hop: int | None = None) -> None:
    nonlocal state, ok_received, election_started_at, send_hop
    state = "waiting"
    ok_received = False
    election_started_at = time.perf_counter()
    send_hop = 1 if trigger_hop is None else trigger_hop + 1
    if not higher:
      become_leader()
      return
    for j in higher:
      send(j, MsgType.ELECTION, None)

  def handle_coordinator(new_leader: int) -> None:
    nonlocal leader, state
    leader = new_leader
    state = "idle"
    done_event.put(node_id)

  if node_id == initiator:
    start_election()

  deadline = time.perf_counter() + 90.0
  while time.perf_counter() < deadline:
    try:
      msg: Message = inbox.get(timeout=0.02)
    except queue.Empty:
      if (
        state == "waiting"
        and not ok_received
        and higher
        and time.perf_counter() - election_started_at >= ELECTION_TIMEOUT
      ):
        become_leader()
        break
      if leader is not None:
        break
      continue

    send_hop = msg.hop + 1

    if msg.msg_type == MsgType.ELECTION:
      send(msg.src, MsgType.OK, None)
      if state == "idle":
        start_election(msg.hop)
    elif msg.msg_type == MsgType.OK:
      ok_received = True
    elif msg.msg_type == MsgType.COORDINATOR:
      handle_coordinator(msg.payload)
      break
