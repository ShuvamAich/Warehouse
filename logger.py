"""
logger.py — Structured, categorized logging with console output (ANSI colors) and WebSocket push.
"""

import time
import json
import sys
import os
import asyncio
from collections import deque
from config import MAX_LOG_ENTRIES

# ─── Windows Console Unicode Fix ─────────────────────────────────────────────
if sys.platform == "win32":
    try:
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    except Exception:
        os.environ.setdefault("PYTHONIOENCODING", "utf-8")


class LogCategory:
    DISCOVERY   = "DISCOVERY"
    ELECTION    = "ELECTION"
    HEARTBEAT   = "HEARTBEAT"
    WAREHOUSE   = "WAREHOUSE"
    VIEW        = "VIEW"
    ORDER       = "ORDER"
    FAULT       = "FAULT"
    SYSTEM      = "SYSTEM"
    REPLICATION = "REPLICATION"


# ANSI color codes
CATEGORY_COLORS = {
    LogCategory.DISCOVERY:   "\033[96m",   # Cyan
    LogCategory.ELECTION:    "\033[91m",   # Red
    LogCategory.HEARTBEAT:   "\033[92m",   # Green
    LogCategory.WAREHOUSE:   "\033[94m",   # Blue
    LogCategory.VIEW:        "\033[36m",   # Dark cyan
    LogCategory.ORDER:       "\033[95m",   # Purple
    LogCategory.FAULT:       "\033[93m",   # Yellow/Orange
    LogCategory.SYSTEM:      "\033[97m",   # White
    LogCategory.REPLICATION: "\033[35m",   # Magenta
}
RESET = "\033[0m"


class Logger:
    """Structured logger with ring buffer, ANSI console output, and WebSocket push."""

    def __init__(self, node_name: str):
        self.node_name = node_name
        self.buffer = deque(maxlen=MAX_LOG_ENTRIES)
        self.ws_clients: set = set()

    def log(self, category: str, message: str, data: dict = None):
        """Log a structured entry. Prints to console and pushes to WebSocket clients."""
        now = time.time()
        ts_human = time.strftime("%H:%M:%S", time.localtime(now)) + f".{int(now * 1000) % 1000:03d}"

        entry = {
            "ts": now,
            "ts_human": ts_human,
            "category": category,
            "node_name": self.node_name,
            "message": message,
            "data": data or {},
        }

        self.buffer.append(entry)

        # Console output with colors
        color = CATEGORY_COLORS.get(category, "")
        tag = f"[{category:>12}]"
        try:
            print(f"{color}{ts_human} {tag}{RESET} {message}", flush=True)
        except UnicodeEncodeError:
            safe_msg = message.encode("ascii", "replace").decode("ascii")
            print(f"{color}{ts_human} {tag}{RESET} {safe_msg}", flush=True)

        # Push to WebSocket clients
        self._push_ws(entry)

    def _push_ws(self, entry: dict):
        """Push log entry to all connected WebSocket clients."""
        if not self.ws_clients:
            return
        payload = json.dumps({"type": "log", "entry": entry})
        disconnected = set()
        for ws in self.ws_clients:
            try:
                asyncio.ensure_future(ws.send(payload))
            except Exception:
                disconnected.add(ws)
        self.ws_clients -= disconnected

    def get_history(self) -> list:
        """Return all buffered log entries."""
        return list(self.buffer)

    def register_ws(self, ws):
        """Register a WebSocket client for real-time log push."""
        self.ws_clients.add(ws)

    def unregister_ws(self, ws):
        """Unregister a WebSocket client."""
        self.ws_clients.discard(ws)
