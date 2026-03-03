"""
election.py — Bully Algorithm leader election with verbose, step-by-step logging.

Algorithm:
  1. On trigger: send ELECTION to all peers with higher node_id
  2. If no higher peers → declare self COORDINATOR
  3. If ANSWER received → wait for COORDINATOR from winner
  4. If timeout (no ANSWER) → declare self COORDINATOR
  5. On receiving ELECTION from lower peer → send ANSWER + start own election
  6. On receiving COORDINATOR → accept new leader
"""

import asyncio
from protocol import MessageType, make_message
from config import ELECTION_TIMEOUT


class Election:
    """Bully Algorithm implementation for leader election among warehouse nodes."""

    def __init__(self, node_id, node_name, tcp_server, discovery, logger):
        self.node_id = node_id
        self.node_name = node_name
        self.tcp_server = tcp_server
        self.discovery = discovery
        self.logger = logger

        self.current_leader = None
        self.current_leader_name = None
        self.election_in_progress = False
        self._answer_received = False
        self._election_task = None
        self.on_leader_elected = None  # async callback(leader_id, leader_name)

        # Register TCP message handlers
        self.tcp_server.register_handler(MessageType.ELECTION.value, self._handle_election)
        self.tcp_server.register_handler(MessageType.ANSWER.value, self._handle_answer)
        self.tcp_server.register_handler(MessageType.COORDINATOR.value, self._handle_coordinator)

    async def start_election(self):
        """Trigger a new Bully election."""
        if self.election_in_progress:
            self.logger.log("ELECTION",
                f"Election already in progress — ignoring duplicate trigger",
                {"node_id": hex(self.node_id)})
            return

        self.election_in_progress = True
        self._answer_received = False

        self.logger.log("ELECTION",
            f"[STEP 1] Starting ELECTION — my_id=0x{self.node_id:08X} "
            f"(Warehouse-{self.node_name})",
            {"node_id": hex(self.node_id), "node_name": self.node_name})

        # Find peers with a higher node_id
        higher_peers = {
            pid: info for pid, info in self.discovery.peers.items()
            if pid > self.node_id
        }

        if not higher_peers:
            self.logger.log("ELECTION",
                f"[STEP 2] No higher-ID nodes found — I am the highest! "
                f"Declaring self COORDINATOR",
                {"node_id": hex(self.node_id)})
            await self._declare_coordinator()
            return

        # Send ELECTION message to every peer with a higher ID
        for pid, info in higher_peers.items():
            msg = make_message(
                MessageType.ELECTION, self.node_id, self.node_name,
                election_from=self.node_id,
                election_from_name=self.node_name,
            )
            self.logger.log("ELECTION",
                f"[STEP 2] Sending ELECTION to Warehouse-{info['name']} "
                f"(id=0x{pid:08X}) — their id > mine",
                {"to": hex(pid), "to_name": info["name"], "my_id": hex(self.node_id)})

            host = info.get("host", "127.0.0.1")
            port = info.get("tcp_port")
            if port:
                await self.tcp_server.send_to_peer(host, port, msg)

        # Wait for ANSWER
        self.logger.log("ELECTION",
            f"[STEP 3] Waiting {ELECTION_TIMEOUT}s for ANSWER from higher nodes...",
            {"timeout": ELECTION_TIMEOUT})

        self._election_task = asyncio.ensure_future(self._wait_for_answer())

    async def _wait_for_answer(self):
        """Wait for ANSWER; if timeout, become coordinator."""
        await asyncio.sleep(ELECTION_TIMEOUT)

        if not self._answer_received:
            self.logger.log("ELECTION",
                f"[STEP 3] TIMEOUT — no ANSWER received in {ELECTION_TIMEOUT}s "
                f"→ declaring self COORDINATOR",
                {"node_id": hex(self.node_id)})
            await self._declare_coordinator()
        else:
            self.logger.log("ELECTION",
                f"[STEP 3] Got ANSWER from higher node — "
                f"standing down, waiting for COORDINATOR...",
                {"node_id": hex(self.node_id)})
            # Give the winner time to finish their election
            await asyncio.sleep(ELECTION_TIMEOUT * 2)
            if self.election_in_progress:
                self.logger.log("ELECTION",
                    f"COORDINATOR not received after waiting — restarting election",
                    {"node_id": hex(self.node_id)})
                self.election_in_progress = False
                await self.start_election()

    async def _declare_coordinator(self):
        """Declare self as coordinator and broadcast COORDINATOR to all peers."""
        self.current_leader = self.node_id
        self.current_leader_name = self.node_name
        self.election_in_progress = False

        self.logger.log("ELECTION",
            f"[STEP 4] I am the new LEADER: Warehouse-{self.node_name} "
            f"(id=0x{self.node_id:08X}) — broadcasting COORDINATOR",
            {"leader_id": hex(self.node_id), "leader_name": self.node_name})

        # Broadcast COORDINATOR to all known peers
        msg = make_message(
            MessageType.COORDINATOR, self.node_id, self.node_name,
            leader_id=self.node_id,
            leader_name=self.node_name,
        )

        for pid, info in self.discovery.peers.items():
            self.logger.log("ELECTION",
                f"[STEP 4] Sending COORDINATOR to Warehouse-{info['name']} "
                f"(id=0x{pid:08X})",
                {"to": hex(pid), "to_name": info["name"]})
            host = info.get("host", "127.0.0.1")
            port = info.get("tcp_port")
            if port:
                await self.tcp_server.send_to_peer(host, port, msg)

        if self.on_leader_elected:
            await self.on_leader_elected(self.node_id, self.node_name)

    async def _handle_election(self, msg, writer):
        """Handle ELECTION message from a lower-ID node."""
        from_id = msg.get("election_from", msg.get("sender_id"))
        from_name = msg.get("election_from_name", msg.get("sender_name"))

        self.logger.log("ELECTION",
            f"[RECEIVED] ELECTION from Warehouse-{from_name} "
            f"(id=0x{from_id:08X} < my 0x{self.node_id:08X}) — sending ANSWER",
            {"from_id": hex(from_id), "from_name": from_name, "my_id": hex(self.node_id)})

        # Reply with ANSWER (I'm alive and have a higher ID)
        peer = self.discovery.get_peer(from_id)
        if peer:
            answer = make_message(
                MessageType.ANSWER, self.node_id, self.node_name,
                answer_to=from_id,
            )
            host = peer.get("host", "127.0.0.1")
            port = peer.get("tcp_port")
            if port:
                await self.tcp_server.send_to_peer(host, port, answer)
                self.logger.log("ELECTION",
                    f"[SENT] ANSWER to Warehouse-{from_name} — I outrank them",
                    {"to": hex(from_id), "to_name": from_name})

        # Now start my own election since I have a higher ID
        if not self.election_in_progress:
            await self.start_election()

    async def _handle_answer(self, msg, writer):
        """Handle ANSWER — a higher node acknowledged us."""
        self._answer_received = True
        sender_name = msg.get("sender_name")
        sender_id = msg.get("sender_id")

        self.logger.log("ELECTION",
            f"[RECEIVED] ANSWER from Warehouse-{sender_name} "
            f"(id=0x{sender_id:08X}) — they outrank me, standing down",
            {"from_id": hex(sender_id), "from_name": sender_name})

    async def _handle_coordinator(self, msg, writer):
        """Handle COORDINATOR announcement — new leader elected."""
        leader_id = msg.get("leader_id")
        leader_name = msg.get("leader_name")

        self.current_leader = leader_id
        self.current_leader_name = leader_name
        self.election_in_progress = False

        self.logger.log("ELECTION",
            f"[RECEIVED] COORDINATOR — New leader: Warehouse-{leader_name} "
            f"(id=0x{leader_id:08X})",
            {"leader_id": hex(leader_id), "leader_name": leader_name})

        if self.on_leader_elected:
            await self.on_leader_elected(leader_id, leader_name)

    def is_leader(self) -> bool:
        """Check if this node is the current leader."""
        return self.current_leader == self.node_id

    def get_leader_id(self):
        """Get the current leader's node_id."""
        return self.current_leader

    def get_leader_name(self):
        """Get the current leader's name."""
        return self.current_leader_name
