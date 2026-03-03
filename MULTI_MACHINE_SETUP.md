# Running Two Warehouse Nodes on Separate Machines

## Prerequisites
- Python 3.10+ installed on **both** computers.
- Network connectivity (same LAN/subnet).
- Ports open in Windows Firewall (see table below).

## Port Overview
| Role | Alpha (Machine A) | Beta (Machine B) |
|------|-------------------|-----------------|
| HTTP (dashboard) | 8001 | 8002 |
| WebSocket | 8101 | 8102 |
| TCP (inter‑node) | 9001 | 9002 |
| UDP multicast (discovery/heartbeat) | 239.0.0.1:5555 | 239.0.0.1:5555 |

## 1. Copy the Project
1. Zip the `d:\Warehouse` folder or clone the repository on **both** machines.
2. Extract to `d:\Warehouse` on each host.

## 2. Install Dependencies (once per machine)
```batch
cd d:\Warehouse
pip install -r requirements.txt
```

## 3. Open Required Firewall Ports (run as Administrator)
```powershell
# UDP multicast
New-NetFirewallRule -DisplayName "Warehouse UDP Discovery" -Direction Inbound -Protocol UDP -LocalPort 5555 -Action Allow
# TCP ports for inter‑node communication
New-NetFirewallRule -DisplayName "Warehouse TCP" -Direction Inbound -Protocol TCP -LocalPort 9001,9002 -Action Allow
# HTTP dashboards
New-NetFirewallRule -DisplayName "Warehouse HTTP" -Direction Inbound -Protocol TCP -LocalPort 8001,8002 -Action Allow
# WebSocket ports (same TCP range)
New-NetFirewallRule -DisplayName "Warehouse WS" -Direction Inbound -Protocol TCP -LocalPort 8101,8102 -Action Allow
```

## 4. Start the Nodes
### Machine A (Alpha)
```batch
cd d:\Warehouse
python warehouse_node.py --name Alpha --http-port 8001 --tcp-port 9001
```
### Machine B (Beta)
```batch
cd d:\Warehouse
python warehouse_node.py --name Beta --http-port 8002 --tcp-port 9002
```
Both processes will automatically join the multicast group, discover each other, and run the Bully election.

## 5. Verify the Setup
- Open a browser on **any** device in the LAN and navigate to:
  - `http://<IP_A>:8001` (Alpha dashboard)
  - `http://<IP_B>:8002` (Beta dashboard)
- The **Cluster** bar should list both nodes.
- The leader badge (👑) will appear on the node with the higher `node_id`.
- Perform an inventory operation on one dashboard; the change should appear on the other, confirming replication.

## 6. Common Issues
- **No peers shown** – check that UDP 5555 is not blocked and both machines are on the same subnet.
- **Port already in use** – ensure you are not running another instance on the same machine.
- **WebSocket connection fails** – verify the `WS_PORT_OFFSET` (default 100) in `config.py` matches the ports you opened.

## 7. Optional: Hard‑code Peer Addresses
If multicast is unavailable, edit `config.py` and add a `STATIC_PEERS` dictionary with the IP, ports, and names of each node, then the discovery module will seed the peer list.

---
You can now run the two‑node cluster across separate computers for a realistic distributed demo.
