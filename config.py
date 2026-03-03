"""
config.py — Constants, defaults, and CLI argument parsing for the distributed warehouse system.
"""

import argparse
import uuid
import socket

# ─── Multicast ───────────────────────────────────────────────────────────────
MULTICAST_GROUP = "239.0.0.1"
MULTICAST_PORT = 5555

# ─── Timing ──────────────────────────────────────────────────────────────────
HEARTBEAT_INTERVAL = 2.0        # seconds between heartbeats
HEARTBEAT_TIMEOUT = 6.0         # seconds before declaring a node dead
HEARTBEAT_CHECK_INTERVAL = 1.0  # how often we scan for dead peers
ELECTION_TIMEOUT = 3.0          # seconds to wait for ANSWER in Bully
REANNOUNCE_INTERVAL = 10.0      # re-announce self for late joiners
DISCOVERY_STARTUP_DELAY = 0.5   # delay before first DISCOVER
VIEW_CHANGE_PAUSE = 0.5         # pause ops during view change

# ─── Limits ──────────────────────────────────────────────────────────────────
MAX_LOG_ENTRIES = 2000
MAX_UDP_PACKET = 65535

# ─── Defaults ────────────────────────────────────────────────────────────────
DEFAULT_HTTP_PORT = 8001
DEFAULT_TCP_PORT = 9001

# WS port = http_port + 100  (avoids collision with TCP ports 9001-9003)
WS_PORT_OFFSET = 100


def get_local_ip():
    """Get the local IP address of this machine."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def generate_node_id():
    """Generate a unique integer node ID from UUID for Bully algorithm comparisons."""
    return uuid.uuid4().int >> 96  # Use top 32 bits → fits in a readable hex


def parse_args():
    """Parse command-line arguments."""
    parser = argparse.ArgumentParser(description="Distributed Warehouse Node")
    parser.add_argument("--name", type=str, default="Warehouse",
                        help="Human-readable warehouse name (e.g., Alpha, Beta)")
    parser.add_argument("--http-port", type=int, default=DEFAULT_HTTP_PORT,
                        help=f"HTTP port (default: {DEFAULT_HTTP_PORT})")
    parser.add_argument("--tcp-port", type=int, default=DEFAULT_TCP_PORT,
                        help=f"TCP port for inter-node communication (default: {DEFAULT_TCP_PORT})")
    return parser.parse_args()
