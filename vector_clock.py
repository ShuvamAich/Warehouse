"""
vector_clock.py — Vector clocks for causal ordering and a delivery buffer
                  for out-of-order messages.

Causal ordering guarantees: if event A happened-before event B on any node,
then every node processes A before B, regardless of network delays.
"""

import copy
import time


class VectorClock:
    """
    Vector clock tracking per-node logical timestamps.

    On local event:        increment own counter
    On send:               piggyback current snapshot
    On receive:            merge (element-wise max) and check causal delivery
    """

    def __init__(self, node_id):
        self.node_id = node_id
        self.clock = {}  # node_id -> int

    def increment(self):
        """Increment this node's own clock entry (call before sending/processing)."""
        self.clock[self.node_id] = self.clock.get(self.node_id, 0) + 1
        return self.snapshot()

    def merge(self, other_clock: dict):
        """Merge another vector clock into ours (element-wise max)."""
        all_keys = set(self.clock.keys()) | set(other_clock.keys())
        for k in all_keys:
            self.clock[k] = max(self.clock.get(k, 0), other_clock.get(k, 0))

    def snapshot(self) -> dict:
        """Return an immutable copy of the current clock state."""
        return dict(self.clock)

    def can_deliver(self, msg_vc: dict, sender_id) -> bool:
        """
        Check causal delivery conditions:
          1. msg_vc[sender] == local_vc[sender] + 1  (next expected from sender)
          2. For all k != sender: msg_vc[k] <= local_vc[k]  (sender has seen what we've seen)
        """
        # Condition 1
        msg_sender_val = msg_vc.get(sender_id, 0)
        local_sender_val = self.clock.get(sender_id, 0)

        if msg_sender_val != local_sender_val + 1:
            return False

        # Condition 2
        for k, v in msg_vc.items():
            if k != sender_id:
                if v > self.clock.get(k, 0):
                    return False

        return True

    def format_short(self) -> str:
        """Short human-readable representation: {0x1A2B:3, 0x3C4D:1}"""
        if not self.clock:
            return "{}"
        parts = []
        for k, v in sorted(self.clock.items(), key=lambda x: str(x[0])):
            short_id = f"0x{k:04X}" if isinstance(k, int) else str(k)[-4:]
            parts.append(f"{short_id}:{v}")
        return "{" + ", ".join(parts) + "}"

    def __repr__(self):
        return f"VectorClock({self.format_short()})"


class DeliveryBuffer:
    """
    Buffer for messages that cannot yet be causally delivered.
    Holds them until their causal dependencies are satisfied.
    """

    def __init__(self, vector_clock: VectorClock, logger):
        self.vc = vector_clock
        self.logger = logger
        self.buffer = []  # list of (msg, sender_id, received_at)

    def _normalize_vc(self, msg_vc: dict) -> dict:
        """Convert string keys back to int (from JSON serialization)."""
        result = {}
        for k, v in msg_vc.items():
            try:
                result[int(k)] = v
            except (ValueError, TypeError):
                result[k] = v
        return result

    def try_deliver(self, msg: dict, sender_id) -> list:
        """
        Try to deliver msg. If causal deps are met, deliver it and check
        the buffer for previously buffered messages now ready to deliver.
        Returns list of messages ready for processing, in causal order.
        """
        msg_vc = self._normalize_vc(msg.get("vc", {}))
        deliverable = []

        if self.vc.can_deliver(msg_vc, sender_id):
            self.vc.merge(msg_vc)
            deliverable.append(msg)

            seq = msg.get("seq_no", "?")
            self.logger.log("ORDER",
                f"[CAUSAL] DELIVER op seq={seq} vc={self.vc.format_short()} "
                f"— causal deps satisfied",
                {"seq": seq, "vc": self.vc.snapshot()})

            # Check buffer for newly deliverable messages
            deliverable.extend(self._flush_buffer())
        else:
            # Buffer for later
            self.buffer.append((msg, sender_id, time.time()))
            seq = msg.get("seq_no", "?")
            waiting_for = self._get_waiting_reason(msg_vc, sender_id)
            self.logger.log("ORDER",
                f"[CAUSAL] BUFFER op seq={seq} — waiting for {waiting_for} "
                f"(buffer size={len(self.buffer)})",
                {"seq": seq, "msg_vc": msg_vc, "local_vc": self.vc.snapshot(),
                 "buffer_size": len(self.buffer)})

        return deliverable

    def _flush_buffer(self) -> list:
        """Try to deliver buffered messages. Returns newly delivered messages."""
        delivered = []
        changed = True
        while changed:
            changed = False
            remaining = []
            for msg, sender_id, received_at in self.buffer:
                msg_vc = self._normalize_vc(msg.get("vc", {}))
                if self.vc.can_deliver(msg_vc, sender_id):
                    self.vc.merge(msg_vc)
                    delivered.append(msg)
                    changed = True

                    seq = msg.get("seq_no", "?")
                    wait_time = time.time() - received_at
                    self.logger.log("ORDER",
                        f"[CAUSAL] DELIVER (from buffer, waited {wait_time:.1f}s) "
                        f"op seq={seq} vc={self.vc.format_short()}",
                        {"seq": seq, "vc": self.vc.snapshot(), "waited_s": round(wait_time, 1)})
                else:
                    remaining.append((msg, sender_id, received_at))
            self.buffer = remaining
        return delivered

    def _get_waiting_reason(self, msg_vc: dict, sender_id) -> str:
        """Explain why a message cannot be delivered yet."""
        reasons = []
        sender_val = msg_vc.get(sender_id, 0)
        local_val = self.vc.clock.get(sender_id, 0)
        if sender_val != local_val + 1:
            short = f"0x{sender_id & 0xFFFF:04X}" if isinstance(sender_id, int) else str(sender_id)
            reasons.append(f"need {short}:{local_val + 1}, got {sender_val}")

        for k, v in msg_vc.items():
            if k != sender_id and v > self.vc.clock.get(k, 0):
                short = f"0x{k & 0xFFFF:04X}" if isinstance(k, int) else str(k)
                reasons.append(f"{short}:{v}")

        return "; ".join(reasons) if reasons else "causal deps not met"

    def get_buffer_size(self):
        return len(self.buffer)
