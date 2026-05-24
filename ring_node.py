"""
Ring leader election algorithm — one process per node.

Logical ring: i -> (i mod 10) + 1. Election token accumulates active IDs; initiator
elects max(participants) and announces to all live nodes.
"""

from __future__ import annotations

import queue
import time
from multiprocessing import Queue

from network import NUM_NODES, Message, MsgType


def next_alive(current: int, alive: set[int]) -> int:
  n = current
  for _ in range(NUM_NODES):
    n = n + 1 if n < NUM_NODES else 1
    if n in alive:
      return n
  return current


def ring_node_main(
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
  send_hop = 1

  def send(dst: int, msg_type: MsgType, payload=None) -> None:
    outbound.put(
      Message(src=node_id, dst=dst, msg_type=msg_type, payload=payload, hop=send_hop)
    )

  def forward_ring(participants: list[int]) -> None:
    send(next_alive(node_id, alive), MsgType.RING_ELECTION, participants)

  def announce(leader_id: int) -> None:
    for j in alive:
      if j != node_id:
        send(j, MsgType.LEADER_ANNOUNCE, leader_id)

  if node_id == initiator:
    forward_ring([node_id])

  deadline = time.perf_counter() + 90.0
  while time.perf_counter() < deadline:
    try:
      msg: Message = inbox.get(timeout=0.1)
    except queue.Empty:
      if leader is not None:
        break
      continue

    send_hop = msg.hop + 1

    if msg.msg_type == MsgType.RING_ELECTION:
      participants: list[int] = list(msg.payload)
      if node_id not in participants:
        participants.append(node_id)
      if node_id == initiator:
        leader = max(participants)
        announce(leader)
        done_event.put(node_id)
        break
      forward_ring(participants)
    elif msg.msg_type == MsgType.LEADER_ANNOUNCE:
      leader = msg.payload
      done_event.put(node_id)
      break
