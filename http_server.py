"""
http_server.py — Async HTTP server for UI static files + WebSocket real-time push + REST API.

Port layout (avoids collision with TCP ports 9001-9003):
  HTTP  : http_port          (e.g. 8001)
  WS    : http_port + 100    (e.g. 8101)
  TCP   : tcp_port           (e.g. 9001)
"""

import asyncio
import json
import os
import mimetypes
import websockets


class HTTPServer:
    """
    Serves the web frontend, WebSocket real-time log/inventory streaming,
    and a simple REST API for inventory operations.
    """

    def __init__(self, node_id, node_name, http_port, logger,
                 warehouse, election, group_view, vector_clock_obj):
        self.node_id = node_id
        self.node_name = node_name
        self.http_port = http_port
        self.ws_port = http_port + 100       # e.g. 8001 -> 8101 (avoids TCP range)
        self.logger = logger
        self.warehouse = warehouse
        self.election = election
        self.group_view = group_view
        self.vector_clock = vector_clock_obj
        self.public_dir = os.path.join(os.path.dirname(os.path.abspath(__file__)), "public")
        self.ws_server = None

    async def start(self):
        """Start both HTTP and WebSocket servers."""
        # WebSocket server on http_port + 100
        self.ws_server = await websockets.serve(
            self._ws_handler, "0.0.0.0", self.ws_port,
            ping_interval=20, ping_timeout=60,
        )

        # HTTP server on http_port
        server = await asyncio.start_server(
            self._handle_http, "0.0.0.0", self.http_port
        )

        self.logger.log("SYSTEM",
            f"HTTP  server  -> http://localhost:{self.http_port}")
        self.logger.log("SYSTEM",
            f"WebSocket     -> ws://localhost:{self.ws_port}")

        return server

    # ─── HTTP ────────────────────────────────────────────────────────────────

    async def _handle_http(self, reader, writer):
        """Minimal HTTP/1.1 request handler."""
        try:
            request_line = await asyncio.wait_for(reader.readline(), timeout=10)
            request_text = request_line.decode("utf-8", errors="replace").strip()

            # Read headers
            headers = {}
            while True:
                line = await asyncio.wait_for(reader.readline(), timeout=5)
                line_str = line.decode("utf-8", errors="replace").strip()
                if not line_str:
                    break
                if ":" in line_str:
                    key, val = line_str.split(":", 1)
                    headers[key.strip().lower()] = val.strip()

            parts = request_text.split(" ")
            if len(parts) < 2:
                writer.close()
                return

            method, path = parts[0], parts[1]

            # Read body
            body = b""
            content_length = int(headers.get("content-length", 0))
            if content_length > 0:
                body = await asyncio.wait_for(reader.read(content_length), timeout=10)

            # Handle CORS preflight
            if method == "OPTIONS":
                self._send_response(writer, 200, "text/plain", "")
                return

            if path.startswith("/api/"):
                await self._handle_api(method, path, body, writer)
            else:
                await self._serve_static(path, writer)

        except Exception as e:
            try:
                self._send_response(writer, 500, "text/plain", f"Error: {e}")
            except Exception:
                pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    async def _handle_api(self, method, path, body, writer):
        """REST API endpoints."""

        if path == "/api/status" and method == "GET":
            status = {
                "node_id": hex(self.node_id),
                "node_name": self.node_name,
                "is_leader": self.election.is_leader(),
                "leader_id": hex(self.election.get_leader_id()) if self.election.get_leader_id() else None,
                "leader_name": self.election.get_leader_name(),
                "view": self.group_view.get_view(),
                "vc": self.vector_clock.snapshot(),
                "ws_port": self.ws_port,
            }
            self._send_json(writer, 200, status)

        elif path == "/api/inventory" and method == "GET":
            self._send_json(writer, 200, {"inventory": self.warehouse.get_inventory()})

        elif path == "/api/inventory" and method == "POST":
            try:
                data = json.loads(body.decode("utf-8"))
                op_type = data.get("op_type", "ADD_ITEM")
                op_data = data.get("data", {})
                ok = await self.warehouse.submit_operation(op_type, op_data)
                self._send_json(writer, 200, {"success": ok})
            except Exception as e:
                self._send_json(writer, 400, {"error": str(e)})

        elif path == "/api/logs" and method == "GET":
            self._send_json(writer, 200, {"logs": self.logger.get_history()})

        elif path == "/api/oplog" and method == "GET":
            self._send_json(writer, 200, {"op_log": self.warehouse.get_op_log()})

        else:
            self._send_json(writer, 404, {"error": "Not found"})

    async def _serve_static(self, path, writer):
        """Serve files from the public/ directory."""
        if path in ("/", ""):
            path = "/index.html"

        safe_path = path.lstrip("/").replace("..", "")
        file_path = os.path.join(self.public_dir, safe_path)

        if os.path.isfile(file_path):
            content_type, _ = mimetypes.guess_type(file_path)
            content_type = content_type or "application/octet-stream"
            with open(file_path, "rb") as f:
                content = f.read()
            self._send_response(writer, 200, content_type, content)
        else:
            self._send_response(writer, 404, "text/plain", "Not Found")

    def _send_response(self, writer, status_code, content_type, body):
        status_text = {200: "OK", 400: "Bad Request", 404: "Not Found",
                       500: "Internal Server Error"}.get(status_code, "Unknown")
        if isinstance(body, str):
            body = body.encode("utf-8")
        response = (
            f"HTTP/1.1 {status_code} {status_text}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(body)}\r\n"
            f"Access-Control-Allow-Origin: *\r\n"
            f"Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n"
            f"Access-Control-Allow-Headers: Content-Type\r\n"
            f"Connection: close\r\n"
            f"\r\n"
        )
        writer.write(response.encode("utf-8") + body)

    def _send_json(self, writer, status_code, data):
        body = json.dumps(data, default=str)
        self._send_response(writer, status_code, "application/json", body)

    # ─── WebSocket ───────────────────────────────────────────────────────────

    async def _ws_handler(self, websocket, path=None):
        """Handle WebSocket connections for real-time log + inventory push."""
        self.logger.register_ws(websocket)
        self.logger.log("SYSTEM", f"WebSocket client connected (ws_port={self.ws_port})")

        try:
            # Send full initial state snapshot
            await websocket.send(json.dumps({
                "type": "init",
                "node_id": hex(self.node_id),
                "node_name": self.node_name,
                "ws_port": self.ws_port,
                "is_leader": self.election.is_leader(),
                "leader_id": hex(self.election.get_leader_id()) if self.election.get_leader_id() else None,
                "leader_name": self.election.get_leader_name(),
                "inventory": self.warehouse.get_inventory(),
                "view": self.group_view.get_view(),
                "vc": self.vector_clock.snapshot(),
                "logs": self.logger.get_history()[-100:],
            }, default=str))

            async for message in websocket:
                try:
                    data = json.loads(message)
                    msg_type = data.get("type")

                    if msg_type == "inventory_op":
                        op_type = data.get("op_type")
                        op_data = data.get("data", {})
                        await self.warehouse.submit_operation(op_type, op_data)

                    elif msg_type == "get_status":
                        await websocket.send(json.dumps({
                            "type": "status",
                            "node_id": hex(self.node_id),
                            "node_name": self.node_name,
                            "is_leader": self.election.is_leader(),
                            "leader_id": hex(self.election.get_leader_id()) if self.election.get_leader_id() else None,
                            "leader_name": self.election.get_leader_name(),
                            "inventory": self.warehouse.get_inventory(),
                            "view": self.group_view.get_view(),
                            "vc": self.vector_clock.snapshot(),
                        }, default=str))

                except json.JSONDecodeError:
                    pass
                except Exception as e:
                    self.logger.log("SYSTEM", f"WS message error: {e}")

        except websockets.exceptions.ConnectionClosed:
            pass
        except Exception as e:
            self.logger.log("SYSTEM", f"WS error: {e}")
        finally:
            self.logger.unregister_ws(websocket)
            self.logger.log("SYSTEM", "WebSocket client disconnected")

    async def broadcast_inventory_update(self, inventory):
        """Push inventory update to all connected WebSocket clients."""
        payload = json.dumps({
            "type": "inventory_update",
            "inventory": inventory,
            "view": self.group_view.get_view(),
            "is_leader": self.election.is_leader(),
            "leader_id": hex(self.election.get_leader_id()) if self.election.get_leader_id() else None,
            "leader_name": self.election.get_leader_name(),
        }, default=str)

        disconnected = set()
        for ws in self.logger.ws_clients:
            try:
                await ws.send(payload)
            except Exception:
                disconnected.add(ws)
        self.logger.ws_clients -= disconnected
