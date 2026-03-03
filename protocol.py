"""
protocol.py — Message types, serialization, and deserialization for the distributed warehouse system.
"""

import json
import time
from enum import Enum


class MessageType(str, Enum):
    # Discovery
    DISCOVER = "DISCOVER"
    ANNOUNCE = "ANNOUNCE"

    # Heartbeat
    HEARTBEAT = "HEARTBEAT"

    # Election (Bully)
    ELECTION = "ELECTION"
    ANSWER = "ANSWER"
    COORDINATOR = "COORDINATOR"

    # Group view
    VIEW_CHANGE = "VIEW_CHANGE"

    # Warehouse operations
    INVENTORY_OP = "INVENTORY_OP"
    INVENTORY_RELAY = "INVENTORY_RELAY"
    INVENTORY_SYNC = "INVENTORY_SYNC"
    OP_ACK = "OP_ACK"


def make_message(msg_type: MessageType, sender_id: int, sender_name: str, **kwargs) -> dict:
    """Create a message dictionary with standard fields."""
    now = time.time()
    msg = {
        "type": msg_type.value if isinstance(msg_type, MessageType) else msg_type,
        "sender_id": sender_id,
        "sender_name": sender_name,
        "ts": now,
        "ts_human": time.strftime("%H:%M:%S", time.localtime(now)) + f".{int(now * 1000) % 1000:03d}",
    }
    msg.update(kwargs)
    return msg


def encode(msg: dict) -> bytes:
    """Encode a message dict to bytes for network transmission."""
    return json.dumps(msg, default=str).encode("utf-8")


def decode(data: bytes) -> dict:
    """Decode bytes back to a message dict."""
    return json.loads(data.decode("utf-8"))


# ─── TCP Framing ─────────────────────────────────────────────────────────────
# TCP is stream-based, so we need length-prefix framing.

def tcp_encode(msg: dict) -> bytes:
    """Encode a message with a 4-byte length prefix for TCP framing."""
    payload = encode(msg)
    length = len(payload)
    return length.to_bytes(4, "big") + payload


async def tcp_read_message(reader) -> dict:
    """Read a single length-prefixed message from an asyncio StreamReader."""
    length_bytes = await reader.readexactly(4)
    length = int.from_bytes(length_bytes, "big")
    payload = await reader.readexactly(length)
    return decode(payload)
