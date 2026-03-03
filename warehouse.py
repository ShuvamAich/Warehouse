"""
warehouse.py — Warehouse inventory management with leader-relayed replication.

Ordering guarantees:
  - Total order: leader assigns monotonic seq_no to all operations
  - Causal order: vector clocks + delivery buffer on non-leader nodes

Operation flow:
  Non-leader -> INVENTORY_OP -> Leader -> assigns seq#, updates VC
             -> INVENTORY_RELAY -> all peers (including non-leader submitter)
             -> DeliveryBuffer checks causal deps -> apply to local state
"""

import asyncio
import time
import uuid
from protocol import MessageType, make_message
from vector_clock import VectorClock, DeliveryBuffer


class OperationType:
    ADD_ITEM    = "ADD_ITEM"
    REMOVE_ITEM = "REMOVE_ITEM"
    UPDATE_STOCK = "UPDATE_STOCK"
    TRANSFER    = "TRANSFER"


class Warehouse:
    """
    Manages warehouse inventory with distributed replication.
    Leader assigns sequence numbers for total ordering.
    Vector clocks ensure causal ordering via delivery buffer.
    """

    def __init__(self, node_id, node_name, tcp_server, discovery, election, group_view, logger):
        self.node_id = node_id
        self.node_name = node_name
        self.tcp_server = tcp_server
        self.discovery = discovery
        self.election = election
        self.group_view = group_view
        self.logger = logger

        # Inventory state: item_id -> {name, quantity, location, last_updated, updated_by}
        self.inventory = {}

        # Ordering
        self.vector_clock = VectorClock(node_id)
        self.delivery_buffer = DeliveryBuffer(self.vector_clock, logger)
        self.seq_counter = 0  # Leader's global monotonic counter (Total Order)

        # Operation log for inspection
        self.op_log = []

        # Callback
        self.on_inventory_changed = None  # async callback(inventory)

        # Register TCP handlers
        self.tcp_server.register_handler(MessageType.INVENTORY_OP.value, self._handle_inventory_op)
        self.tcp_server.register_handler(MessageType.INVENTORY_RELAY.value, self._handle_inventory_relay)
        self.tcp_server.register_handler(MessageType.INVENTORY_SYNC.value, self._handle_inventory_sync)

    async def submit_operation(self, op_type: str, data: dict) -> bool:
        """
        Submit an inventory operation.
        - If leader: process and relay directly.
        - If follower: forward to leader via TCP.
        """
        op_id = str(uuid.uuid4())[:8]
        data["op_id"] = op_id
        data["origin_name"] = self.node_name
        data["origin_id"] = self.node_id

        if self.election.is_leader():
            await self._process_as_leader(op_type, data)
            return True

        # Forward to leader
        leader_id = self.election.get_leader_id()
        if not leader_id:
            self.logger.log("WAREHOUSE",
                f"Cannot forward {op_type} — no leader known yet",
                {"op_type": op_type})
            return False

        leader_peer = self.discovery.get_peer(leader_id)
        if not leader_peer:
            self.logger.log("WAREHOUSE",
                f"Cannot forward {op_type} — leader not in peer registry",
                {"op_type": op_type, "leader_id": hex(leader_id)})
            return False

        vc_snapshot = self.vector_clock.increment()
        msg = make_message(
            MessageType.INVENTORY_OP, self.node_id, self.node_name,
            op_type=op_type,
            op_data=data,
            vc=vc_snapshot,
        )

        self.logger.log("WAREHOUSE",
            f"[FORWARD] {op_type} forwarded to leader Warehouse-{leader_peer['name']} "
            f"item=\"{data.get('name', data.get('item_id', '?'))}\" vc={self.vector_clock.format_short()}",
            {"op_type": op_type, "item": data.get("name", data.get("item_id", "?")),
             "vc": vc_snapshot, "leader": leader_peer["name"]})

        host = leader_peer.get("host", "127.0.0.1")
        port = leader_peer.get("tcp_port")
        await self.tcp_server.send_to_peer(host, port, msg)
        return True

    async def _process_as_leader(self, op_type: str, data: dict):
        """
        Leader assigns a global sequence number (Total Order), increments VC,
        applies locally, and relays to all peers.
        """
        self.seq_counter += 1
        vc_snapshot = self.vector_clock.increment()

        # Apply locally first
        self._apply_operation(op_type, data, self.seq_counter)

        item_desc = data.get("name", data.get("item_id", "?"))
        qty = data.get("quantity", "")
        qty_str = f" qty={qty}" if qty != "" else ""
        origin = data.get("origin_name", self.node_name)

        self.logger.log("WAREHOUSE",
            f"[LEADER] {op_type}: \"{item_desc}\"{qty_str} "
            f"from Warehouse-{origin} "
            f"(seq={self.seq_counter}, vc={self.vector_clock.format_short()})",
            {"op_type": op_type, "item": item_desc, "seq": self.seq_counter,
             "vc": vc_snapshot, "origin": origin})

        self.logger.log("ORDER",
            f"[TOTAL ORDER] seq={self.seq_counter} assigned by leader "
            f"vc={self.vector_clock.format_short()}",
            {"seq": self.seq_counter, "vc": vc_snapshot})

        # Relay to all peers
        peer_count = len(self.discovery.peers)
        self.logger.log("REPLICATION",
            f"[RELAY] {op_type} seq={self.seq_counter} -> "
            f"{peer_count} peer(s): "
            + ", ".join(f"Warehouse-{p['name']}" for p in self.discovery.peers.values()),
            {"seq": self.seq_counter, "peer_count": peer_count})

        relay_msg = make_message(
            MessageType.INVENTORY_RELAY, self.node_id, self.node_name,
            op_type=op_type,
            op_data=data,
            seq_no=self.seq_counter,
            vc=vc_snapshot,
        )
        peers = self.discovery.get_all_peers()
        await self.tcp_server.broadcast_to_peers(peers, relay_msg)

        if self.on_inventory_changed:
            await self.on_inventory_changed(self.get_inventory())

    async def _handle_inventory_op(self, msg, writer):
        """Leader receives an INVENTORY_OP from a follower node."""
        if not self.election.is_leader():
            return

        op_type = msg.get("op_type")
        data = msg.get("op_data", {})
        sender_vc = msg.get("vc", {})

        # Merge the sender's vector clock
        normalized_vc = {}
        for k, v in sender_vc.items():
            try:
                normalized_vc[int(k)] = v
            except (ValueError, TypeError):
                normalized_vc[k] = v
        self.vector_clock.merge(normalized_vc)

        self.logger.log("REPLICATION",
            f"[RECEIVED] INVENTORY_OP {op_type} from Warehouse-{msg.get('sender_name')} "
            f"— assigning seq#, vc merged",
            {"op_type": op_type, "from": msg.get("sender_name")})

        await self._process_as_leader(op_type, data)

    async def _handle_inventory_relay(self, msg, writer):
        """Follower receives a relayed (sequenced) op from the leader."""
        op_type = msg.get("op_type")
        data = msg.get("op_data", {})
        seq_no = msg.get("seq_no")
        sender_id = msg.get("sender_id")

        self.logger.log("REPLICATION",
            f"[RECEIVED] INVENTORY_RELAY {op_type} seq={seq_no} from leader "
            f"— checking causal delivery",
            {"op_type": op_type, "seq": seq_no})

        # DeliveryBuffer handles causal ordering
        deliverable = self.delivery_buffer.try_deliver(msg, sender_id)

        for delivered_msg in deliverable:
            d_op_type = delivered_msg.get("op_type")
            d_data = delivered_msg.get("op_data", {})
            d_seq = delivered_msg.get("seq_no")
            self._apply_operation(d_op_type, d_data, d_seq)

            item_desc = d_data.get("name", d_data.get("item_id", "?"))
            origin = d_data.get("origin_name", "?")
            self.logger.log("WAREHOUSE",
                f"[APPLIED] {d_op_type}: \"{item_desc}\" "
                f"from Warehouse-{origin} (seq={d_seq})",
                {"op_type": d_op_type, "item": item_desc, "seq": d_seq, "origin": origin})

        if deliverable and self.on_inventory_changed:
            await self.on_inventory_changed(self.get_inventory())

    async def _handle_inventory_sync(self, msg, writer):
        """Handle full inventory sync from leader on node join."""
        synced_inventory = msg.get("inventory", {})
        synced_seq = msg.get("seq_counter", 0)
        synced_vc = msg.get("vc", {})

        self.inventory = synced_inventory
        self.seq_counter = synced_seq

        normalized_vc = {}
        for k, v in synced_vc.items():
            try:
                normalized_vc[int(k)] = v
            except (ValueError, TypeError):
                normalized_vc[k] = v
        self.vector_clock.merge(normalized_vc)

        self.logger.log("REPLICATION",
            f"[SYNC RECEIVED] Full inventory sync from leader — "
            f"{len(self.inventory)} item(s), seq={synced_seq}, "
            f"vc={self.vector_clock.format_short()}",
            {"item_count": len(self.inventory), "seq": synced_seq})

        if self.on_inventory_changed:
            await self.on_inventory_changed(self.get_inventory())

    async def send_sync_to_peer(self, peer_id: int):
        """Send full inventory snapshot to a newly-joined peer."""
        peer = self.discovery.get_peer(peer_id)
        if not peer:
            return

        msg = make_message(
            MessageType.INVENTORY_SYNC, self.node_id, self.node_name,
            inventory=self.inventory,
            seq_counter=self.seq_counter,
            vc=self.vector_clock.snapshot(),
        )

        self.logger.log("REPLICATION",
            f"[SYNC SENT] Sending full inventory snapshot to "
            f"Warehouse-{peer['name']} "
            f"({len(self.inventory)} items, seq={self.seq_counter})",
            {"peer_name": peer["name"], "item_count": len(self.inventory),
             "seq": self.seq_counter})

        host = peer.get("host", "127.0.0.1")
        port = peer.get("tcp_port")
        await self.tcp_server.send_to_peer(host, port, msg)

    def _apply_operation(self, op_type: str, data: dict, seq_no: int):
        """Apply an inventory operation to local state."""
        now = time.strftime("%H:%M:%S", time.localtime())
        origin = data.get("origin_name", self.node_name)

        if op_type == OperationType.ADD_ITEM:
            item_id = data.get("item_id", data.get("op_id", str(uuid.uuid4())[:8]))
            self.inventory[item_id] = {
                "name": data.get("name", "Unknown"),
                "quantity": data.get("quantity", 0),
                "location": data.get("location") or f"Warehouse-{origin}",
                "last_updated": now,
                "updated_by": origin,
                "item_id": item_id,
            }

        elif op_type == OperationType.REMOVE_ITEM:
            item_id = data.get("item_id")
            if item_id and item_id in self.inventory:
                del self.inventory[item_id]

        elif op_type == OperationType.UPDATE_STOCK:
            item_id = data.get("item_id")
            if item_id and item_id in self.inventory:
                if data.get("quantity") is not None:
                    self.inventory[item_id]["quantity"] = data["quantity"]
                if data.get("name"):
                    self.inventory[item_id]["name"] = data["name"]
                if data.get("location"):
                    self.inventory[item_id]["location"] = data["location"]
                self.inventory[item_id]["last_updated"] = now
                self.inventory[item_id]["updated_by"] = origin

        elif op_type == OperationType.TRANSFER:
            item_id = data.get("item_id")
            new_location = data.get("new_location")
            if item_id and item_id in self.inventory and new_location:
                self.inventory[item_id]["location"] = new_location
                self.inventory[item_id]["last_updated"] = now
                self.inventory[item_id]["updated_by"] = origin

        self.op_log.append({
            "seq": seq_no,
            "op_type": op_type,
            "data": data,
            "applied_at": now,
        })

    def get_inventory(self) -> dict:
        return dict(self.inventory)

    def get_op_log(self) -> list:
        return list(self.op_log[-100:])
