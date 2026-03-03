"""
transport.py — UDP multicast and TCP socket management for inter-node communication.
"""

import asyncio
import struct
import socket
import json
from protocol import encode, decode, tcp_encode, tcp_read_message
from config import MULTICAST_GROUP, MULTICAST_PORT, MAX_UDP_PACKET


class MulticastTransport:
    """UDP Multicast transport for discovery and heartbeat messages."""

    def __init__(self, node_id: int, node_name: str, logger):
        self.node_id = node_id
        self.node_name = node_name
        self.logger = logger
        self.sock = None
        self.handlers = {}  # msg_type -> callback
        self._running = False

    async def start(self):
        """Join multicast group and prepare for sending/receiving."""
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        # Bind to the multicast port on all interfaces
        self.sock.bind(("", MULTICAST_PORT))

        # Join the multicast group
        mreq = struct.pack("4s4s", socket.inet_aton(MULTICAST_GROUP), socket.inet_aton("0.0.0.0"))
        self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_ADD_MEMBERSHIP, mreq)

        # Enable loopback so we can test on a single machine
        self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_LOOP, 1)

        # Set TTL for multicast packets (2 = local subnet only)
        self.sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 2)

        self.sock.setblocking(False)
        self._running = True

        self.logger.log("SYSTEM", f"Multicast transport joined group {MULTICAST_GROUP}:{MULTICAST_PORT}")

    async def receive_loop(self):
        """Continuously receive and dispatch multicast messages."""
        loop = asyncio.get_event_loop()
        while self._running:
            try:
                data, addr = await loop.run_in_executor(None, self._recv)
                if data:
                    try:
                        msg = decode(data)
                        # Ignore our own messages
                        if msg.get("sender_id") == self.node_id:
                            continue
                        msg_type = msg.get("type")
                        handler = self.handlers.get(msg_type)
                        if handler:
                            if asyncio.iscoroutinefunction(handler):
                                await handler(msg, addr)
                            else:
                                handler(msg, addr)
                    except (json.JSONDecodeError, Exception):
                        pass
            except Exception:
                if self._running:
                    await asyncio.sleep(0.1)

    def _recv(self):
        """Blocking receive (run in executor to avoid blocking event loop)."""
        try:
            self.sock.settimeout(1.0)
            return self.sock.recvfrom(MAX_UDP_PACKET)
        except socket.timeout:
            return None, None
        except OSError:
            return None, None

    def send(self, msg: dict):
        """Send a message to the multicast group."""
        try:
            data = encode(msg)
            self.sock.sendto(data, (MULTICAST_GROUP, MULTICAST_PORT))
        except Exception as e:
            self.logger.log("SYSTEM", f"Multicast send error: {e}")

    def register_handler(self, msg_type: str, handler):
        """Register a handler for a specific multicast message type."""
        self.handlers[msg_type] = handler

    def stop(self):
        """Leave multicast group and close socket."""
        self._running = False
        if self.sock:
            try:
                self.sock.close()
            except Exception:
                pass


class TCPServer:
    """Async TCP server for reliable inter-node communication."""

    def __init__(self, node_id: int, node_name: str, tcp_port: int, logger):
        self.node_id = node_id
        self.node_name = node_name
        self.tcp_port = tcp_port
        self.logger = logger
        self.handlers = {}  # msg_type -> callback
        self.server = None

    async def start(self):
        """Start the TCP server."""
        self.server = await asyncio.start_server(
            self._handle_connection, "0.0.0.0", self.tcp_port
        )
        self.logger.log("SYSTEM", f"TCP server listening on port {self.tcp_port}")

    async def _handle_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        """Handle an incoming TCP connection."""
        peer_addr = writer.get_extra_info("peername")
        try:
            while True:
                try:
                    msg = await tcp_read_message(reader)
                    msg_type = msg.get("type")
                    handler = self.handlers.get(msg_type)
                    if handler:
                        if asyncio.iscoroutinefunction(handler):
                            await handler(msg, writer)
                        else:
                            handler(msg, writer)
                except asyncio.IncompleteReadError:
                    break
                except Exception as e:
                    self.logger.log("SYSTEM", f"TCP read error from {peer_addr}: {e}")
                    break
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def send_to_peer(self, host: str, port: int, msg: dict) -> bool:
        """Open a short-lived TCP connection and send one message."""
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port), timeout=5.0
            )
            data = tcp_encode(msg)
            writer.write(data)
            await writer.drain()
            writer.close()
            await writer.wait_closed()
            return True
        except Exception:
            return False

    async def broadcast_to_peers(self, peers: dict, msg: dict, exclude_id: int = None):
        """Send a message to all known peers via TCP."""
        tasks = []
        for peer_id, peer_info in peers.items():
            if peer_id == exclude_id or peer_id == self.node_id:
                continue
            host = peer_info.get("host", "127.0.0.1")
            port = peer_info.get("tcp_port")
            if port:
                tasks.append(self.send_to_peer(host, port, msg))
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    def register_handler(self, msg_type: str, handler):
        """Register a handler for a specific TCP message type."""
        self.handlers[msg_type] = handler

    async def stop(self):
        """Shut down the TCP server."""
        if self.server:
            self.server.close()
            await self.server.wait_closed()
