"""
group_view.py — Group view management with virtual synchrony.

The leader maintains a monotonically increasing view_id and broadcasts
VIEW_CHANGE whenever the cluster membership changes. All nodes pause
inventory operations during the view change (virtual synchrony).
"""

import asyncio
import time
from protocol import MessageType, make_message


def _fmt_members(members):
    """Format member names for log display."""
    return ", ".join(f"Warehouse-{m['name']}" for m in members.values())


class GroupView:
    """
    Cluster membership view with virtual synchrony.
    Leader assigns monotonically increasing view_ids.
    Ops are paused during view transitions.
    """

    def __init__(self, node_id, node_name, tcp_server, discovery, logger):
        self.node_id = node_id
        self.node_name = node_name
        self.tcp_server = tcp_server
        self.discovery = discovery
        self.logger = logger

        self.view_id = 0
        self.members = {node_id: {"name": node_name, "node_id": node_id}}
        self.leader_id = None
        self.leader_name = None
        self.is_paused = False   # True during view-change (virtual synchrony)
        self.on_view_changed = None  # async callback(view)

        # Register TCP handler for VIEW_CHANGE
        self.tcp_server.register_handler(MessageType.VIEW_CHANGE.value, self._handle_view_change)

    async def propose_join(self, peer_info: dict, is_leader: bool):
        """Leader adds a new member to the view and broadcasts VIEW_CHANGE."""
        if not is_leader:
            return

        peer_id = peer_info["node_id"]
        if peer_id in self.members:
            return

        old_names = {m["name"] for m in self.members.values()}

        self.members[peer_id] = {
            "name": peer_info["name"],
            "node_id": peer_id,
        }
        self.view_id += 1

        new_names = {m["name"] for m in self.members.values()}
        joined = new_names - old_names

        joined_str = ", ".join(f"Warehouse-{n}" for n in joined)
        members_str = _fmt_members(self.members)

        self.logger.log("VIEW",
            f"[VIEW_CHANGE v={self.view_id}] "
            f"+joined:[{joined_str}] "
            f"-left:[] "
            f"leader=Warehouse-{self.node_name} "
            f"members=[{members_str}]",
            {"view_id": self.view_id,
             "joined": list(joined), "left": [],
             "members": {str(k): v["name"] for k, v in self.members.items()},
             "leader": self.node_name})

        await self._broadcast_view()

    async def propose_leave(self, peer_id: int, is_leader: bool):
        """Leader removes a member from the view and broadcasts VIEW_CHANGE."""
        if not is_leader or peer_id not in self.members:
            return

        old_names = {m["name"] for m in self.members.values()}
        leaving_name = self.members[peer_id]["name"]

        del self.members[peer_id]
        self.view_id += 1

        new_names = {m["name"] for m in self.members.values()}
        left = old_names - new_names

        left_str = ", ".join(f"Warehouse-{n}" for n in left)
        members_str = _fmt_members(self.members)

        self.logger.log("VIEW",
            f"[VIEW_CHANGE v={self.view_id}] "
            f"+joined:[] "
            f"-left:[{left_str}] "
            f"leader=Warehouse-{self.node_name} "
            f"members=[{members_str}]",
            {"view_id": self.view_id,
             "joined": [], "left": list(left),
             "members": {str(k): v["name"] for k, v in self.members.items()},
             "leader": self.node_name})

        await self._broadcast_view()

    async def _broadcast_view(self):
        """Broadcast current view to all members, pausing ops (virtual synchrony)."""
        self.is_paused = True
        self.logger.log("VIEW",
            f"[VIRTUAL SYNC] Ops PAUSED during view_id={self.view_id} transition")

        serializable_members = {str(k): v for k, v in self.members.items()}

        msg = make_message(
            MessageType.VIEW_CHANGE, self.node_id, self.node_name,
            view_id=self.view_id,
            members=serializable_members,
            leader_id=self.leader_id or self.node_id,
            leader_name=self.leader_name or self.node_name,
        )

        peers = self.discovery.get_all_peers()
        await self.tcp_server.broadcast_to_peers(peers, msg)

        # Virtual synchrony pause
        await asyncio.sleep(0.3)
        self.is_paused = False
        self.logger.log("VIEW",
            f"[VIRTUAL SYNC] Ops RESUMED after view_id={self.view_id} install")

        if self.on_view_changed:
            await self.on_view_changed(self.get_view())

    async def _handle_view_change(self, msg, writer):
        """Handle incoming VIEW_CHANGE from the leader."""
        new_view_id = msg.get("view_id", 0)
        new_members_raw = msg.get("members", {})
        leader_id = msg.get("leader_id")
        leader_name = msg.get("leader_name")

        if new_view_id <= self.view_id:
            return  # Stale

        self.is_paused = True
        self.logger.log("VIEW",
            f"[VIRTUAL SYNC] VIEW_CHANGE received — pausing ops for sync "
            f"(old v={self.view_id} -> new v={new_view_id})")

        old_names = {m["name"] for m in self.members.values()}

        # Rebuild members with int keys
        self.members = {}
        for k, v in new_members_raw.items():
            try:
                int_key = int(k)
            except (ValueError, TypeError):
                int_key = k
            self.members[int_key] = v

        new_names = {m["name"] for m in self.members.values()}
        self.view_id = new_view_id
        self.leader_id = leader_id
        self.leader_name = leader_name

        joined = new_names - old_names
        left = old_names - new_names

        joined_str = ", ".join(f"Warehouse-{n}" for n in joined)
        left_str = ", ".join(f"Warehouse-{n}" for n in left)
        members_str = _fmt_members(self.members)

        self.logger.log("VIEW",
            f"[VIEW INSTALLED v={self.view_id}] "
            f"+joined:[{joined_str}] "
            f"-left:[{left_str}] "
            f"leader=Warehouse-{leader_name} "
            f"members=[{members_str}]",
            {"view_id": self.view_id,
             "joined": list(joined), "left": list(left),
             "members": {str(k): v["name"] for k, v in self.members.items()},
             "leader": leader_name})

        await asyncio.sleep(0.3)
        self.is_paused = False
        self.logger.log("VIEW",
            f"[VIRTUAL SYNC] Ops RESUMED after view_id={self.view_id} commit")

        if self.on_view_changed:
            await self.on_view_changed(self.get_view())

    def set_leader(self, leader_id, leader_name=None):
        """Update the known cluster leader."""
        self.leader_id = leader_id
        self.leader_name = leader_name
        if leader_id and leader_id not in self.members:
            self.members[leader_id] = {"name": leader_name or "?", "node_id": leader_id}

    def get_view(self) -> dict:
        """Return the current view as a JSON-serializable dict."""
        return {
            "view_id": self.view_id,
            "members": {str(k): v for k, v in self.members.items()},
            "leader_id": self.leader_id,
            "leader_name": self.leader_name,
            "member_count": len(self.members),
        }

    def is_member(self, node_id) -> bool:
        return node_id in self.members
