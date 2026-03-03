/**
 * app.js — WebSocket client, real-time log viewer, and inventory manager
 * for the Distributed Warehouse System dashboard.
 *
 * WS connects to ws://localhost:(HTTP_PORT + 100)
 * The server sends this in the 'init' message as ws_port.
 */

// ─── State ───────────────────────────────────────────────────────────────────
let ws           = null;
let nodeName     = '';
let nodeId       = '';
let isLeader     = false;
let leaderId     = null;
let leaderName   = null;
let inventory    = {};
let viewData     = {};
let vcData       = {};
let activeFilter = 'all';
let autoScroll   = true;
let reconnectDelay = 1000;
let totalOps     = 0;
const MAX_RECONNECT = 30000;
const MAX_LOG_DOM   = 600;

// ─── WebSocket Connection ─────────────────────────────────────────────────────
function connect() {
    // WS port = HTTP port + 100  (must match server: http_port + 100)
    const wsPort = parseInt(window.location.port) + 100;
    const wsUrl  = `ws://${window.location.hostname}:${wsPort}`;

    updateConnectionStatus(false, 'Connecting...');

    try {
        ws = new WebSocket(wsUrl);
    } catch (e) {
        scheduleReconnect();
        return;
    }

    ws.onopen = () => {
        reconnectDelay = 1000;
        updateConnectionStatus(true, 'Connected');
        addLocalLog('SYSTEM', `WebSocket connected to ${wsUrl}`);
    };

    ws.onclose = () => {
        updateConnectionStatus(false, `Disconnected — reconnecting in ${(reconnectDelay/1000).toFixed(1)}s`);
        scheduleReconnect();
    };

    ws.onerror = () => { ws.close(); };

    ws.onmessage = (event) => {
        try {
            handleMessage(JSON.parse(event.data));
        } catch (e) {
            console.error('Parse error:', e);
        }
    };
}

function scheduleReconnect() {
    setTimeout(() => {
        reconnectDelay = Math.min(reconnectDelay * 1.5, MAX_RECONNECT);
        connect();
    }, reconnectDelay);
}

// ─── Message Handling ─────────────────────────────────────────────────────────
function handleMessage(data) {
    switch (data.type) {
        case 'init':
            nodeName  = data.node_name  || nodeName;
            nodeId    = data.node_id    || nodeId;
            isLeader  = data.is_leader  || false;
            leaderId  = data.leader_id  || null;
            leaderName = data.leader_name || null;
            inventory = data.inventory  || {};
            viewData  = data.view       || {};
            vcData    = data.vc         || {};

            document.getElementById('node-name').textContent = nodeName;
            document.getElementById('node-id-badge').textContent = `ID: ${nodeId}`;
            document.title = `Warehouse-${nodeName} | Distributed Warehouse`;

            updateLeaderBadge();
            updateViewBadge();
            updateVCBadge();
            updatePeersBar();
            renderInventory();
            updateStats();

            if (data.logs) {
                // Render last 100 historical log entries
                data.logs.slice(-100).forEach(entry => addLogEntry(entry, false));
                scrollLogsToBottom();
            }
            break;

        case 'log':
            addLogEntry(data.entry, true);
            break;

        case 'inventory_update':
            inventory  = data.inventory  || inventory;
            isLeader   = data.is_leader  !== undefined ? data.is_leader : isLeader;
            leaderId   = data.leader_id  || leaderId;
            leaderName = data.leader_name || leaderName;
            if (data.view) viewData = data.view;
            totalOps++;
            renderInventory();
            updateStats();
            updateLeaderBadge();
            updatePeersBar();
            break;

        case 'status_update':
            nodeName   = data.node_name   || nodeName;
            nodeId     = data.node_id     || nodeId;
            isLeader   = data.is_leader   !== undefined ? data.is_leader : isLeader;
            leaderId   = data.leader_id   || leaderId;
            leaderName = data.leader_name || leaderName;
            if (data.view) viewData = data.view;
            if (data.vc)   vcData  = data.vc;
            updateLeaderBadge();
            updateViewBadge();
            updateVCBadge();
            updatePeersBar();
            updateStats();
            break;
    }
}

// ─── UI Updates ───────────────────────────────────────────────────────────────
function updateConnectionStatus(connected, text) {
    const dot   = document.querySelector('#connection-status .status-dot');
    const label = document.querySelector('#connection-status .status-text');
    dot.className   = `status-dot ${connected ? 'connected' : 'disconnected'}`;
    label.textContent = text;
}

function updateLeaderBadge() {
    const badge = document.getElementById('leader-badge');
    badge.style.display = isLeader ? 'inline-flex' : 'none';
}

function updateViewBadge() {
    document.getElementById('view-badge').textContent =
        `View: ${viewData.view_id ?? 0}  ·  ${viewData.member_count ?? 1} node(s)`;
}

function updateVCBadge() {
    const entries = Object.entries(vcData);
    if (entries.length === 0) {
        document.getElementById('vc-badge').textContent = 'VC: {}';
        return;
    }
    const short = entries.map(([k,v]) => `${k.slice(-4)}:${v}`).join(', ');
    document.getElementById('vc-badge').textContent = `VC: {${short}}`;
}

function updateStats() {
    const items    = Object.keys(inventory).length;
    const totalQty = Object.values(inventory).reduce((s, i) => s + (parseInt(i.quantity) || 0), 0);
    const nodes    = viewData.member_count || 1;

    document.getElementById('stat-items').textContent    = items;
    document.getElementById('stat-total-qty').textContent = totalQty.toLocaleString();
    document.getElementById('stat-nodes').textContent    = nodes;
    document.getElementById('stat-ops').textContent      = totalOps;
}

function updatePeersBar() {
    const container = document.getElementById('peers-list');
    const members   = viewData.members || {};

    if (Object.keys(members).length === 0) {
        container.innerHTML = '<span class="no-peers">Discovering peers...</span>';
        return;
    }

    container.innerHTML = '';
    for (const [id, info] of Object.entries(members)) {
        const name = typeof info === 'string' ? info : (info.name || info);
        const chip = document.createElement('div');
        chip.className = 'peer-chip';

        const isSelf       = (name === nodeName);
        const isThisLeader = (name === leaderName) ||
            (leaderId && (id === leaderId || `0x${parseInt(id).toString(16)}` === leaderId));

        if (isSelf)       chip.classList.add('is-self');
        if (isThisLeader) chip.classList.add('is-leader');

        chip.innerHTML = `
            <span class="peer-dot"></span>
            <span class="peer-crown">👑</span>
            <span>${name.startsWith('Warehouse-') ? name : 'Warehouse-' + name}</span>
        `;
        container.appendChild(chip);
    }
}

// ─── Inventory Rendering ──────────────────────────────────────────────────────
function renderInventory() {
    const tbody = document.getElementById('inventory-body');
    const items = Object.entries(inventory);

    if (items.length === 0) {
        tbody.innerHTML = `
            <tr class="empty-row">
                <td colspan="6">
                    <div class="empty-state">
                        <span class="empty-icon">📭</span>
                        <p>No items in inventory</p>
                        <p class="empty-hint">Click "Add Item" to get started</p>
                    </div>
                </td>
            </tr>`;
        return;
    }

    // Track existing rows for flash animation
    const existingIds = new Set(
        [...tbody.querySelectorAll('tr[data-id]')].map(r => r.dataset.id)
    );

    tbody.innerHTML = '';
    for (const [itemId, item] of items) {
        const isNew = !existingIds.has(itemId);
        const tr = document.createElement('tr');
        tr.dataset.id = itemId;
        if (isNew) tr.classList.add('row-flash');

        tr.innerHTML = `
            <td><span class="item-name">${escapeHtml(item.name || 'Unknown')}</span></td>
            <td><span class="item-qty">${(item.quantity || 0).toLocaleString()}</span></td>
            <td><span class="item-location">${escapeHtml(item.location || '—')}</span></td>
            <td><span class="item-by">${escapeHtml(item.updated_by || '—')}</span></td>
            <td><span class="item-updated">${escapeHtml(item.last_updated || '—')}</span></td>
            <td>
                <div class="item-actions">
                    <button class="btn btn-sm btn-edit" onclick="openEditModal('${escapeHtml(itemId)}')">Edit</button>
                    <button class="btn btn-sm btn-transfer" onclick="openTransferModal('${escapeHtml(itemId)}')">Transfer</button>
                    <button class="btn btn-sm btn-danger" onclick="removeItem('${escapeHtml(itemId)}')">Remove</button>
                </div>
            </td>`;
        tbody.appendChild(tr);
    }
}

// ─── Log Panel ────────────────────────────────────────────────────────────────
function addLogEntry(entry, isNew = false) {
    const container = document.getElementById('log-container');
    const div = document.createElement('div');
    const category = (entry.category || 'SYSTEM').toUpperCase();
    div.className = `log-entry ${category}`;
    if (isNew) div.classList.add('log-new');

    if (activeFilter !== 'all' && category !== activeFilter) {
        div.classList.add('hidden');
    }

    div.innerHTML = `
        <span class="log-time">${entry.ts_human || '--:--:--.---'}</span>
        <span class="log-category">${category}</span>
        <span class="log-message">${escapeHtml(entry.message || '')}</span>
    `;

    container.appendChild(div);

    if (autoScroll) scrollLogsToBottom();

    // Trim DOM size
    while (container.children.length > MAX_LOG_DOM) {
        container.removeChild(container.firstChild);
    }
}

function addLocalLog(category, message) {
    const now = new Date();
    const pad = n => String(n).padStart(2, '0');
    const ms  = String(now.getMilliseconds()).padStart(3, '0');
    const ts  = `${pad(now.getHours())}:${pad(now.getMinutes())}:${pad(now.getSeconds())}.${ms}`;
    addLogEntry({ ts_human: ts, category, message }, true);
}

function scrollLogsToBottom() {
    const c = document.getElementById('log-container');
    c.scrollTop = c.scrollHeight;
}

function clearLogs() {
    document.getElementById('log-container').innerHTML = '';
    addLocalLog('SYSTEM', 'Log display cleared');
}

function toggleAutoScroll() {
    autoScroll = !autoScroll;
    const btn = document.getElementById('btn-autoscroll');
    if (autoScroll) {
        btn.classList.add('btn-autoscroll-active');
        btn.textContent = '↓ Auto';
        scrollLogsToBottom();
    } else {
        btn.classList.remove('btn-autoscroll-active');
        btn.textContent = '⏸ Paused';
    }
}

function toggleFilter(category) {
    activeFilter = category;

    document.querySelectorAll('.filter-btn').forEach(btn => {
        btn.classList.toggle('active', btn.dataset.category === category);
    });

    document.querySelectorAll('.log-entry').forEach(entry => {
        if (category === 'all') {
            entry.classList.remove('hidden');
        } else {
            const entryCategory = [...entry.classList].find(c => c !== 'log-entry' && c !== 'hidden' && c !== 'log-new');
            entry.classList.toggle('hidden', entryCategory !== category);
        }
    });

    if (autoScroll) scrollLogsToBottom();
}

// Track scroll for auto-scroll toggle
document.addEventListener('DOMContentLoaded', () => {
    document.getElementById('log-container').addEventListener('scroll', function() {
        const { scrollTop, scrollHeight, clientHeight } = this;
        const atBottom = (scrollHeight - scrollTop - clientHeight) < 60;
        if (atBottom !== autoScroll) {
            autoScroll = atBottom;
            const btn = document.getElementById('btn-autoscroll');
            if (autoScroll) {
                btn.classList.add('btn-autoscroll-active');
                btn.textContent = '↓ Auto';
            } else {
                btn.classList.remove('btn-autoscroll-active');
                btn.textContent = '⏸ Paused';
            }
        }
    });
});

// ─── Modal Operations ─────────────────────────────────────────────────────────
function openAddModal() {
    setModal('Add New Item', 'ADD_ITEM', '', '', 1, '');
    setModalInfo(isLeader
        ? 'This node is the LEADER — op will be processed immediately.'
        : `Op will be forwarded to leader: Warehouse-${leaderName || '?'}`);
    showModal();
    document.getElementById('item-name').focus();
}

function openEditModal(itemId) {
    const item = inventory[itemId];
    if (!item) return;
    setModal('Update Stock', 'UPDATE_STOCK', itemId, item.name || '', item.quantity || 0, item.location || '');
    document.getElementById('item-name').disabled = false;
    setModalInfo(`Editing item — seq# will be assigned by leader (Warehouse-${leaderName || '?'})`);
    showModal();
    document.getElementById('item-quantity').focus();
}

function openTransferModal(itemId) {
    const item = inventory[itemId];
    if (!item) return;
    setModal(`Transfer: ${item.name}`, 'TRANSFER', itemId, item.name || '', item.quantity || 0, item.location || '');
    document.getElementById('item-name').disabled = true;
    document.getElementById('transfer-group').style.display = 'block';
    document.getElementById('modal-submit').textContent = 'Transfer';

    const select = document.getElementById('transfer-dest');
    select.innerHTML = '<option value="">Select destination...</option>';
    const members = viewData.members || {};
    for (const [, info] of Object.entries(members)) {
        const name = typeof info === 'string' ? info : (info.name || info);
        const opt  = document.createElement('option');
        opt.value  = `Warehouse-${name}`;
        opt.textContent = `Warehouse-${name}`;
        select.appendChild(opt);
    }

    setModalInfo('Transfer will relocate the item to the selected node.');
    showModal();
}

function setModal(title, opType, itemId, name, quantity, location) {
    document.getElementById('modal-title').textContent     = title;
    document.getElementById('modal-op-type').value        = opType;
    document.getElementById('modal-item-id').value        = itemId;
    document.getElementById('item-name').value            = name;
    document.getElementById('item-name').disabled         = false;
    document.getElementById('item-name').style.borderColor = '';
    document.getElementById('item-quantity').value        = quantity;
    document.getElementById('item-location').value        = location;
    document.getElementById('transfer-group').style.display = 'none';
    document.getElementById('modal-submit').textContent   = opType === 'ADD_ITEM' ? 'Add Item' : 'Update';
}

function setModalInfo(text) {
    const info = document.getElementById('modal-info');
    document.getElementById('modal-info-text').textContent = text;
    info.style.display = 'block';
}

function showModal() { document.getElementById('modal-overlay').style.display = 'flex'; }
function closeModal() { document.getElementById('modal-overlay').style.display = 'none'; }

function handleOverlayClick(e) {
    if (e.target === document.getElementById('modal-overlay')) closeModal();
}

function submitModal() {
    const opType   = document.getElementById('modal-op-type').value;
    const itemId   = document.getElementById('modal-item-id').value;
    const name     = document.getElementById('item-name').value.trim();
    const quantity = parseInt(document.getElementById('item-quantity').value) || 0;
    const location = document.getElementById('item-location').value.trim();

    if (!name && opType === 'ADD_ITEM') {
        document.getElementById('item-name').style.borderColor = '#ef4444';
        document.getElementById('item-name').focus();
        return;
    }

    const data = { name, quantity, location };
    if (itemId) data.item_id = itemId;

    if (opType === 'TRANSFER') {
        const dest = document.getElementById('transfer-dest').value;
        if (!dest) { alert('Please select a destination warehouse.'); return; }
        data.new_location = dest;
    }

    sendOp(opType, data);
    closeModal();
}

function removeItem(itemId) {
    if (!confirm('Remove this item from all warehouse nodes?')) return;
    sendOp('REMOVE_ITEM', { item_id: itemId });
}

function sendOp(opType, data) {
    if (!ws || ws.readyState !== WebSocket.OPEN) {
        alert('WebSocket not connected. Please wait for reconnection.');
        return;
    }
    ws.send(JSON.stringify({ type: 'inventory_op', op_type: opType, data }));
    totalOps++;
}

// ─── Keyboard Shortcuts ───────────────────────────────────────────────────────
document.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') closeModal();
    if (e.key === 'Enter' && document.getElementById('modal-overlay').style.display === 'flex') {
        submitModal();
    }
});

// ─── Utilities ────────────────────────────────────────────────────────────────
function escapeHtml(str) {
    if (str === null || str === undefined) return '';
    const d = document.createElement('div');
    d.textContent = String(str);
    return d.innerHTML;
}

// ─── Init ─────────────────────────────────────────────────────────────────────
document.getElementById('btn-autoscroll').classList.add('btn-autoscroll-active');
connect();
