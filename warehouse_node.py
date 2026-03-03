"""
warehouse_node.py — Main entry point. Orchestrates all distributed systems modules.
"""

import asyncio
import sys
from config import parse_args, generate_node_id
from logger import Logger, LogCategory
from transport import MulticastTransport, TCPServer
from discovery import Discovery
from election import Election
from heartbeat import Heartbeat
from group_view import GroupView
from warehouse import Warehouse
from vector_clock import VectorClock
from http_server import HTTPServer


class WarehouseNode:
    """Main orchestrator for a distributed warehouse node."""

    def __init__(self, name: str, http_port: int, tcp_port: int):
        self.node_id = generate_node_id()
        self.node_name = name
        self.http_port = http_port
        self.tcp_port = tcp_port
        self.ws_port = http_port + 100

        # ─── Initialize all modules ───────────────────────────────────────────
        self.logger      = Logger(name)
        self.multicast   = MulticastTransport(self.node_id, name, self.logger)
        self.tcp_server  = TCPServer(self.node_id, name, tcp_port, self.logger)
        self.discovery   = Discovery(self.node_id, name, tcp_port, http_port,
                                     self.multicast, self.logger)
        self.election    = Election(self.node_id, name, self.tcp_server,
                                   self.discovery, self.logger)
        self.heartbeat   = Heartbeat(self.node_id, name, self.multicast,
                                     self.discovery, self.logger)
        self.group_view  = GroupView(self.node_id, name, self.tcp_server,
                                     self.discovery, self.logger)
        self.warehouse   = Warehouse(self.node_id, name, self.tcp_server,
                                     self.discovery, self.election,
                                     self.group_view, self.logger)
        self.http_server = HTTPServer(
            self.node_id, name, http_port, self.logger,
            self.warehouse, self.election, self.group_view,
            self.warehouse.vector_clock,
        )

        # ─── Wire callbacks ──────────────────────────────────────────────────
        self.discovery.on_peer_joined   = self._on_peer_joined
        self.discovery.on_peer_left     = self._on_peer_left
        self.election.on_leader_elected = self._on_leader_elected
        self.heartbeat.on_peer_failed   = self._on_peer_failed
        self.warehouse.on_inventory_changed = self._on_inventory_changed
        self.group_view.on_view_changed = self._on_view_changed

    # ─── Startup ─────────────────────────────────────────────────────────────

    async def start(self):
        """Start all subsystems in order."""
        self.logger.log(LogCategory.SYSTEM,
            "=" * 60)
        self.logger.log(LogCategory.SYSTEM,
            f"  Warehouse-{self.node_name} starting up")
        self.logger.log(LogCategory.SYSTEM,
            f"  Node ID  : 0x{self.node_id:08X}")
        self.logger.log(LogCategory.SYSTEM,
            f"  HTTP     : http://localhost:{self.http_port}")
        self.logger.log(LogCategory.SYSTEM,
            f"  WebSocket: ws://localhost:{self.ws_port}")
        self.logger.log(LogCategory.SYSTEM,
            f"  TCP      : port {self.tcp_port}")
        self.logger.log(LogCategory.SYSTEM,
            f"  Multicast: 239.0.0.1:5555 (IGMP group)")
        self.logger.log(LogCategory.SYSTEM,
            "=" * 60)

        # Transport layers first
        await self.multicast.start()
        await self.tcp_server.start()

        # HTTP + WebSocket
        http_srv = await self.http_server.start()

        # Discovery
        await self.discovery.start()

        # Background tasks
        tasks = [
            asyncio.ensure_future(self.multicast.receive_loop()),
            asyncio.ensure_future(self.heartbeat.send_loop()),
            asyncio.ensure_future(self.heartbeat.check_loop()),
            asyncio.ensure_future(self.discovery.reannounce_loop()),
            asyncio.ensure_future(self._initial_election()),
        ]

        self.logger.log(LogCategory.SYSTEM,
            f"All subsystems online — open http://localhost:{self.http_port}")

        try:
            await asyncio.gather(*tasks)
        except asyncio.CancelledError:
            pass

    async def _initial_election(self):
        """Wait for peers to discover each other, then start the first election."""
        await asyncio.sleep(3.0)
        if self.election.current_leader is None:
            self.logger.log(LogCategory.ELECTION,
                "No leader detected after startup delay — starting initial election")
            await self.election.start_election()

    # ─── Callbacks ──────────────────────────────────────────────────────────

    async def _on_peer_joined(self, peer_info: dict):
        """Called when a new peer is discovered via multicast."""
        self.logger.log(LogCategory.DISCOVERY,
            f"Peer joined cluster: Warehouse-{peer_info['name']} "
            f"(id=0x{peer_info['node_id']:08X}) "
            f"http={peer_info.get('http_port')} tcp={peer_info.get('tcp_port')}",
            {"peer_id": hex(peer_info["node_id"]), "peer_name": peer_info["name"]})

        # Reset heartbeat tracking
        self.heartbeat.reset_peer(peer_info["node_id"])

        # If we're the leader: update group view, sync inventory
        if self.election.is_leader():
            await self.group_view.propose_join(peer_info, is_leader=True)
            await asyncio.sleep(0.5)
            await self.warehouse.send_sync_to_peer(peer_info["node_id"])

        # If no leader exists yet, trigger election
        if self.election.current_leader is None:
            await asyncio.sleep(1.0)
            if self.election.current_leader is None:
                await self.election.start_election()

        await self._broadcast_status_update()

    async def _on_peer_left(self, peer_id: int):
        """Called when a peer is removed from the registry."""
        pass  # Handled by _on_peer_failed

    async def _on_peer_failed(self, peer_id: int, peer_name: str):
        """Called by Heartbeat when a peer is declared dead."""
        self.logger.log(LogCategory.FAULT,
            f"Handling failure: removing Warehouse-{peer_name} from cluster",
            {"peer_id": hex(peer_id), "peer_name": peer_name})

        # Remove from peer registry
        self.discovery.remove_peer(peer_id)

        # If we're the leader: update group view
        if self.election.is_leader():
            await self.group_view.propose_leave(peer_id, is_leader=True)

        # If the dead node was the leader: start a new election
        if peer_id == self.election.current_leader:
            self.logger.log(LogCategory.FAULT,
                f"The LEADER (Warehouse-{peer_name}) has FAILED — "
                f"triggering new election in 0.5s",
                {"dead_leader": hex(peer_id)})
            self.election.current_leader = None
            self.election.current_leader_name = None
            await asyncio.sleep(0.5)
            await self.election.start_election()

        await self._broadcast_status_update()

    async def _on_leader_elected(self, leader_id: int, leader_name: str):
        """Called when a leader election completes."""
        self.group_view.set_leader(leader_id, leader_name)
        self.logger.log(LogCategory.SYSTEM,
            f"Leader election complete: Warehouse-{leader_name} "
            f"(id=0x{leader_id:08X}) is the new coordinator",
            {"leader_id": hex(leader_id), "leader_name": leader_name})

        # If we're the new leader: ensure all known peers are in the group view
        if leader_id == self.node_id:
            for pid, info in self.discovery.get_all_peers().items():
                if pid not in self.group_view.members:
                    await self.group_view.propose_join(info, is_leader=True)

        await self._broadcast_status_update()

    async def _on_inventory_changed(self, inventory: dict):
        """Push inventory updates to all WebSocket clients."""
        await self.http_server.broadcast_inventory_update(inventory)

    async def _on_view_changed(self, view: dict):
        """Push view/status updates to all WebSocket clients."""
        await self._broadcast_status_update()

    async def _broadcast_status_update(self):
        """Push a status_update message to all WebSocket clients."""
        import json
        payload = json.dumps({
            "type": "status_update",
            "node_id": hex(self.node_id),
            "node_name": self.node_name,
            "is_leader": self.election.is_leader(),
            "leader_id": hex(self.election.get_leader_id()) if self.election.get_leader_id() else None,
            "leader_name": self.election.get_leader_name(),
            "view": self.group_view.get_view(),
            "vc": self.warehouse.vector_clock.snapshot(),
        }, default=str)

        disconnected = set()
        for ws in self.logger.ws_clients:
            try:
                await ws.send(payload)
            except Exception:
                disconnected.add(ws)
        self.logger.ws_clients -= disconnected


# ─── Entry Point ─────────────────────────────────────────────────────────────

async def main():
    args = parse_args()
    node = WarehouseNode(
        name=args.name,
        http_port=args.http_port,
        tcp_port=args.tcp_port,
    )
    await node.start()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nShutting down warehouse node...")
        sys.exit(0)
