"""
heartbeat.py — Heartbeat-based fault detection with progressive warning logging.

Protocol:
  - Every 2s: broadcast HEARTBEAT via UDP multicast
  - Every 1s: scan for peers silent > 6s → declare DEAD → trigger election
"""

import asyncio
import time
from protocol import MessageType, make_message
from config import HEARTBEAT_INTERVAL, HEARTBEAT_TIMEOUT, HEARTBEAT_CHECK_INTERVAL


class Heartbeat:
    """
    Sends periodic UDP multicast heartbeats and detects peer failures.
    Progressive warnings: missed 1 beat → 2 beats → declared DEAD.
    """

    def __init__(self, node_id, node_name, multicast, discovery, logger):
        self.node_id = node_id
        self.node_name = node_name
        self.multicast = multicast
        self.discovery = discovery
        self.logger = logger

        self.last_seen = {}   # peer_id -> float (timestamp)
        self.miss_count = {}  # peer_id -> int (consecutive misses)
        self.declared_dead = set()  # peer_ids we've already declared dead
        self.on_peer_failed = None  # async callback(peer_id, peer_name)

        # Register multicast handler
        self.multicast.register_handler(MessageType.HEARTBEAT.value, self._handle_heartbeat)

    async def send_loop(self):
        """Send heartbeats at regular intervals via multicast."""
        while True:
            msg = make_message(
                MessageType.HEARTBEAT, self.node_id, self.node_name,
            )
            self.multicast.send(msg)
            await asyncio.sleep(HEARTBEAT_INTERVAL)

    async def check_loop(self):
        """Periodically check for peers that have gone silent."""
        while True:
            await asyncio.sleep(HEARTBEAT_CHECK_INTERVAL)
            now = time.time()
            failed_peers = []

            for peer_id, info in list(self.discovery.peers.items()):
                # Skip if already declared dead
                if peer_id in self.declared_dead:
                    continue

                last = self.last_seen.get(peer_id)
                if last is None:
                    # First time we see this peer in our registry — start tracking
                    self.last_seen[peer_id] = now
                    continue

                silence = now - last
                missed = int(silence / HEARTBEAT_INTERVAL)

                prev_miss = self.miss_count.get(peer_id, 0)
                self.miss_count[peer_id] = missed

                peer_name = info.get("name", "Unknown")

                # Progressive warnings (log only when miss count increases)
                if missed >= 1 and missed != prev_miss:
                    if silence >= HEARTBEAT_TIMEOUT:
                        self.logger.log("FAULT",
                            f"[DEAD] Node Warehouse-{peer_name} (id=0x{peer_id:08X}) "
                            f"declared DEAD — {silence:.1f}s silence "
                            f"({missed} missed beats) -> triggering re-election",
                            {"peer_id": hex(peer_id), "peer_name": peer_name,
                             "silence_s": round(silence, 1), "missed_beats": missed})
                        self.declared_dead.add(peer_id)
                        failed_peers.append((peer_id, peer_name))
                    else:
                        self.logger.log("HEARTBEAT",
                            f"[WARNING] Missed {missed} beat(s) from "
                            f"Warehouse-{peer_name} (id=0x{peer_id:08X}) "
                            f"— {silence:.1f}s silence "
                            f"(timeout in {HEARTBEAT_TIMEOUT - silence:.1f}s)",
                            {"peer_id": hex(peer_id), "peer_name": peer_name,
                             "silence_s": round(silence, 1), "missed_beats": missed})

            # Handle failures after the scan
            for peer_id, peer_name in failed_peers:
                self.last_seen.pop(peer_id, None)
                self.miss_count.pop(peer_id, None)
                if self.on_peer_failed:
                    await self.on_peer_failed(peer_id, peer_name)

    async def _handle_heartbeat(self, msg, addr):
        """Update last_seen timestamp on receiving a heartbeat."""
        sender_id = msg.get("sender_id")
        sender_name = msg.get("sender_name", "?")
        if sender_id and sender_id != self.node_id:
            now = time.time()
            prev = self.last_seen.get(sender_id)
            self.last_seen[sender_id] = now
            self.miss_count[sender_id] = 0
            # Remove from dead set if it rejoined
            self.declared_dead.discard(sender_id)

    def reset_peer(self, peer_id):
        """Reset tracking for a peer (e.g., on re-discovery)."""
        self.last_seen[peer_id] = time.time()
        self.miss_count[peer_id] = 0
        self.declared_dead.discard(peer_id)
