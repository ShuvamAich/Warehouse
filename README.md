# Distributed Warehouse Management System

A **production-grade** distributed warehouse inventory system in Python demonstrating core distributed systems concepts through a real-world domain.

---

## Architecture Overview

| Concern | Design | Rationale |
|---|---|---|
| **Discovery** | UDP Multicast `239.0.0.1:5555` — `DISCOVER` / `ANNOUNCE` | LAN-wide; no hardcoded addresses needed |
| **Architecture** | Hybrid — P2P multicast discovery + leader-coordinated inventory | Combines decentralized discovery with consistent write coordination |
| **Communication** | UDP for discovery/heartbeat · TCP for inventory ops | Fire-and-forget discovery; reliable delivery for mutations |
| **Ordering** | **Causal** via Vector Clocks + **Total** via leader sequence numbers | Causal = happens-before; Total = single global sequence for all ops |
| **Leader Election** | **Bully Algorithm** — highest `node_id` wins | Deterministic, visible step-by-step in demo logs |
| **Fault Tolerance** | Heartbeat every 2s · declare dead after 6s silence → re-election | Quick detection with false-positive margin |
| **Group View** | Leader broadcasts `VIEW_CHANGE` + **Virtual Synchrony** | All nodes agree on membership before processing new ops |

---

## Port Layout

```
Node           HTTP    WebSocket   TCP
──────────────────────────────────────
Warehouse-Alpha  8001    8101       9001
Warehouse-Beta   8002    8102       9002
Warehouse-Gamma  8003    8103       9003
```

---

## Quick Start

### 1. Install dependencies

```powershell
cd d:\Warehouse
pip install -r requirements.txt
```

### 2. Run the demo (recommended)

```batch
demo.bat
```

This opens 3 CMD windows, one per warehouse node. After ~5s the nodes discover each other, elect a leader, and are ready.

### 3. Manual startup (alternative)

Open 3 separate terminals in `d:\Warehouse`:

```powershell
# Terminal 1
set PYTHONIOENCODING=utf-8 && python warehouse_node.py --name Alpha --http-port 8001 --tcp-port 9001

# Terminal 2
set PYTHONIOENCODING=utf-8 && python warehouse_node.py --name Beta  --http-port 8002 --tcp-port 9002

# Terminal 3
set PYTHONIOENCODING=utf-8 && python warehouse_node.py --name Gamma --http-port 8003 --tcp-port 9003
```

---

## Demo Walkthrough (Live Demo Script)

Open the dashboards:
- **Alpha**: http://localhost:8001
- **Beta**: http://localhost:8002
- **Gamma**: http://localhost:8003

### Demo 1 — Dynamic Discovery (Multicast UDP)
1. Start Alpha alone → see `[DISCOVERY] Broadcasting DISCOVER...`
2. Start Beta → both consoles show mutual discovery with timestamps
3. Start Gamma → all three show full peer discovery logs
4. **Dashboard**: Cluster bar shows all 3 nodes with green dots

### Demo 2 — Bully Algorithm Election
- Observe console log steps: `[STEP 1]` → `[STEP 2]` → `[STEP 4]`
- Highest node_id wins and broadcasts `COORDINATOR`
- **Dashboard**: Leader node gets 👑 LEADER badge

### Demo 3 — Inventory Ops + Causal & Total Ordering
1. In Alpha's dashboard, Add Item "Widget-X" qty=100
2. Watch in ALL dashboards: `[ORDER] [TOTAL ORDER] seq=1`
3. Update from Beta → watch `[REPLICATION] [RELAY]` log
4. **Filter** logs by ORDER to see vector clock progression

### Demo 4 — Fault Tolerance (Kill Leader)
1. Close the leader node's CMD window (Ctrl+C)
2. Remaining nodes log: `[HEARTBEAT] Missed 1/2/3 beats`
3. After 6s: `[FAULT] [DEAD] declared DEAD → triggering re-election`
4. New election runs: full Bully steps visible, new leader elected
5. Inventory operations continue uninterrupted through new leader

### Demo 5 — Group View Changes (Virtual Synchrony)
- Every join/leave: `[VIEW] [VIEW_CHANGE v=N]` logged with member diff
- During change: `[VIRTUAL SYNC] Ops PAUSED` then `RESUMED`
- **Dashboard**: View badge updates with new view_id

### Demo 6 — Node Rejoin
1. Restart the killed node → re-discovery happens automatically
2. Leader sends `INVENTORY_SYNC` (full state snapshot)
3. Rejoined node logs: `[SYNC RECEIVED] X items, seq=N`
4. Group view updates again with new view_id

---

## Log Categories

| Category | Color | What you see |
|---|---|---|
| `DISCOVERY` | Cyan | DISCOVER/ANNOUNCE messages, peer added/removed |
| `ELECTION` | Red | Full Bully steps, ELECTION/ANSWER/COORDINATOR msgs |
| `HEARTBEAT` | Green | Missed beat warnings |
| `FAULT` | Orange | Dead node declarations |
| `VIEW` | Teal | VIEW_CHANGE installs, virtual synchrony pause/resume |
| `ORDER` | Purple | TOTAL ORDER seq#, CAUSAL DELIVERY/BUFFER decisions |
| `WAREHOUSE` | Blue | Inventory ops — ADD/REMOVE/UPDATE/TRANSFER |
| `REPLICATION` | Pink | FORWARD to leader, RELAY to peers, SYNC snapshots |
| `SYSTEM` | White | Startup, WebSocket connections |

---

## File Structure

```
d:\Warehouse\
├── warehouse_node.py    ← Entry point, orchestrates all modules
├── config.py            ← Constants, port layout, CLI args
├── protocol.py          ← Message types, TCP framing
├── transport.py         ← UDP multicast + TCP server
├── discovery.py         ← DISCOVER/ANNOUNCE handler
├── election.py          ← Bully Algorithm
├── vector_clock.py      ← Vector clocks + causal delivery buffer
├── group_view.py        ← Group view + virtual synchrony
├── heartbeat.py         ← Heartbeat send/detect/fail
├── warehouse.py         ← Inventory CRUD + replication
├── http_server.py       ← HTTP static + REST + WebSocket
├── public/
│   ├── index.html       ← Dashboard UI
│   ├── style.css        ← Dark theme, glassmorphism
│   └── app.js           ← WS client, log viewer, inventory
├── demo.bat             ← Launch 3 nodes
└── requirements.txt     ← websockets==14.1
```
