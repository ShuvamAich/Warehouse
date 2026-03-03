"""
discovery.py — Dynamic node discovery via UDP multicast (DISCOVER / ANNOUNCE protocol).
"""

import asyncio
import time
from protocol import MessageType, make_message
from config import REANNOUNCE_INTERVAL, DISCOVERY_STARTUP_DELAY


class Discovery:
    """Handles dynamic discovery of warehouse nodes via UDP multicast."""

    def __init__(self, node_id, node_name, tcp_port, http_port, multicast, logger):
        self.node_id = node_id
        self.node_name = node_name
        self.tcp_port = tcp_port
        self.http_port = http_port
        self.multicast = multicast
        self.logger = logger

        self.peers = {}  # node_id -> {name, host, tcp_port, http_port, node_id, discovered_at}
        self.on_peer_joined = None   # async callback(peer_info)
        self.on_peer_left = None     # async callback(peer_id)

    def _self_info(self):
        """Return this node's info for announcements."""
        return {
            "node_id": self.node_id,
            "name": self.node_name,
            "tcp_port": self.tcp_port,
            "http_port": self.http_port,
            "host": "127.0.0.1",
        }

    async def start(self):
        """Begin discovery: register handlers, send initial DISCOVER broadcast."""
        self.multicast.register_handler(MessageType.DISCOVER.value, self._handle_discover)
        self.multicast.register_handler(MessageType.ANNOUNCE.value, self._handle_announce)

        await asyncio.sleep(DISCOVERY_STARTUP_DELAY)

        self.logger.log("DISCOVERY",
            f"Broadcasting DISCOVER for Warehouse-{self.node_name} "
            f"(id=0x{self.node_id:08X}) — looking for peers...")

        msg = make_message(
            MessageType.DISCOVER, self.node_id, self.node_name,
            tcp_port=self.tcp_port,
            http_port=self.http_port,
            host="127.0.0.1",
        )
        self.multicast.send(msg)

    async def reannounce_loop(self):
        """Periodically re-announce self so late-joining nodes can find us."""
        while True:
            await asyncio.sleep(REANNOUNCE_INTERVAL)
            msg = make_message(
                MessageType.DISCOVER, self.node_id, self.node_name,
                tcp_port=self.tcp_port,
                http_port=self.http_port,
                host="127.0.0.1",
            )
            self.multicast.send(msg)
            self.logger.log("DISCOVERY",
                f"Re-announcing Warehouse-{self.node_name} to cluster "
                f"(known peers: {len(self.peers)})")

    async def _handle_discover(self, msg, addr):
        """Handle incoming DISCOVER — register the peer and reply with ANNOUNCE."""
        peer_id = msg["sender_id"]
        peer_name = msg["sender_name"]

        if peer_id == self.node_id:
            return

        is_new = peer_id not in self.peers

        self.peers[peer_id] = {
            "node_id": peer_id,
            "name": peer_name,
            "host": msg.get("host", "127.0.0.1"),
            "tcp_port": msg.get("tcp_port"),
            "http_port": msg.get("http_port"),
            "discovered_at": time.time(),
        }

        if is_new:
            self.logger.log("DISCOVERY",
                f"[DISCOVER received] Warehouse-{peer_name} (id=0x{peer_id:08X}) "
                f"at 127.0.0.1 tcp={msg.get('tcp_port')} http={msg.get('http_port')}",
                {"peer_id": hex(peer_id), "peer_name": peer_name,
                 "tcp_port": msg.get("tcp_port"), "http_port": msg.get("http_port")})

            if self.on_peer_joined:
                await self.on_peer_joined(self.peers[peer_id])

        # Reply with our own ANNOUNCE so the discoverer knows about us
        reply = make_message(
            MessageType.ANNOUNCE, self.node_id, self.node_name,
            tcp_port=self.tcp_port,
            http_port=self.http_port,
            host="127.0.0.1",
            known_peers=list(self.peers.keys()),
        )
        self.multicast.send(reply)
        self.logger.log("DISCOVERY",
            f"[ANNOUNCE sent] Replying to Warehouse-{peer_name} with our info "
            f"+ {len(self.peers)} known peer(s)")

    async def _handle_announce(self, msg, addr):
        """Handle incoming ANNOUNCE — add peer if new."""
        peer_id = msg["sender_id"]
        peer_name = msg["sender_name"]

        if peer_id == self.node_id:
            return

        is_new = peer_id not in self.peers

        self.peers[peer_id] = {
            "node_id": peer_id,
            "name": peer_name,
            "host": msg.get("host", "127.0.0.1"),
            "tcp_port": msg.get("tcp_port"),
            "http_port": msg.get("http_port"),
            "discovered_at": time.time(),
        }

        if is_new:
            self.logger.log("DISCOVERY",
                f"[ANNOUNCE received] Warehouse-{peer_name} (id=0x{peer_id:08X}) "
                f"is online tcp={msg.get('tcp_port')} http={msg.get('http_port')}",
                {"peer_id": hex(peer_id), "peer_name": peer_name,
                 "tcp_port": msg.get("tcp_port"), "http_port": msg.get("http_port")})

            if self.on_peer_joined:
                await self.on_peer_joined(self.peers[peer_id])

    def remove_peer(self, peer_id):
        """Remove a peer from the registry (called on failure detection)."""
        peer = self.peers.pop(peer_id, None)
        if peer:
            self.logger.log("DISCOVERY",
                f"Warehouse-{peer['name']} (id=0x{peer_id:08X}) removed from peer registry",
                {"peer_id": hex(peer_id), "peer_name": peer["name"]})
            if self.on_peer_left:
                asyncio.ensure_future(self.on_peer_left(peer_id))
        return peer

    def get_peer(self, peer_id):
        """Get info for a specific peer."""
        return self.peers.get(peer_id)

    def get_all_peers(self):
        """Return a copy of the peers dict."""
        return dict(self.peers)
