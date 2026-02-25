//=============================================================================
//  VXU Smart Server v3.1 — Game Relay + Web Dashboard + Battle Sync
//=============================================================================
//  Supports TWO game connection modes simultaneously:
//    * TCP (port 7771)  — Low latency, for LAN play
//    * HTTP API (same port as dashboard) — Works through any firewall,
//      deployable to Render.com / Railway / any cloud host
//
//  Both modes share the same game state. A TCP player and an HTTP player
//  can see each other on the same server.
//
//  v3.1 ADDITIONS:
//    - BATTLESTART / BATTLEEND packets for multiplayer battle sync
//    - New players receive battle state of existing players on join
//    - Disconnecting players auto-broadcast BATTLEEND
//    - HTTP API endpoints: /api/battlestart, /api/battleend
//
//  SETUP:
//    npm install
//    node server.js
//    Open http://localhost:3000 for the admin dashboard
//
//  DEPLOYMENT (Render.com):
//    1. Push to GitHub
//    2. Create a new Web Service on Render
//    3. Set Build Command: npm install
//    4. Set Start Command: node server.js
//    5. Set Environment Variable: PUBLIC_URL = https://your-app.onrender.com
//    6. Done! Players select "Public Servers" in-game to connect.
//=============================================================================

const net = require('net');
const http = require('http');
const crypto = require('crypto');
const os = require('os');

// ─── CONFIGURATION ──────────────────────────────────────────────────────
const GAME_PORT = parseInt(process.env.GAME_PORT) || 7771;
const WEB_PORT = parseInt(process.env.PORT) || 3000;
const PUBLIC_URL = process.env.PUBLIC_URL || null;  // e.g. "https://my-server.onrender.com"
const ADMIN_PASS = process.env.ADMIN_PASS || "admin";
const DELIM = '|';
const HTTP_TIMEOUT = 30000; // 30 seconds — drop HTTP clients that stop polling

// ─── STATE ──────────────────────────────────────────────────────────────
let nextId = 1;  // 0 = server/admin
const tcpClients = new Map();  // socket → { id, name, ip, char_name, char_idx, buffer, battle_enemies }
const httpClients = new Map();  // token  → { id, name, ip, char_name, char_idx, lastPoll, queue[], battle_enemies }

let serverConfig = {
    name: "VXU Server",
    motd: "Welcome to VX Unchained Multiplayer!",
    maxPlayers: 20
};

// Simple logging
function log(msg) {
    const ts = new Date().toISOString().substr(11, 8);
    console.log(`[${ts}] ${msg}`);
}

// ─── PROTOCOL HELPERS ───────────────────────────────────────────────────
function encode(...parts) { return parts.join(DELIM) + '\n'; }
function decode(line) { return line.replace(/\r?\n$/, '').split(DELIM); }

function getPlayerCount() {
    let count = 0;
    for (const c of tcpClients.values()) if (c.id !== null) count++;
    for (const c of httpClients.values()) count++;
    return count;
}

function getAllPlayers() {
    const list = [];
    for (const c of tcpClients.values()) {
        if (c.id !== null) list.push(c);
    }
    for (const c of httpClients.values()) {
        list.push(c);
    }
    return list;
}

// Broadcast to all TCP clients + queue for all HTTP clients
function broadcast(data, excludeId) {
    for (const [sock, info] of tcpClients) {
        if (info.id === excludeId) continue;
        if (info.id === null) continue;
        try { sock.write(data); } catch (e) { }
    }
    for (const [token, info] of httpClients) {
        if (info.id === excludeId) continue;
        info.queue.push(data);
    }
}

// Broadcast to dashboard
let ioInstance = null;
function dashLog(msg) { if (ioInstance) ioInstance.emit('log', msg); }
function dashEvent(event, data) { if (ioInstance) ioInstance.emit(event, data); }

// Generate secure token for HTTP clients
function generateToken() {
    return crypto.randomBytes(16).toString('hex');
}

// ─── GET LOCAL IP ───────────────────────────────────────────────────────
function getLocalIP() {
    const interfaces = os.networkInterfaces();
    for (const name in interfaces) {
        for (const iface of interfaces[name]) {
            if (iface.family === 'IPv4' && !iface.internal) {
                return iface.address;
            }
        }
    }
    return '127.0.0.1';
}

// =========================================================================
//  TCP GAME SERVER (for LAN play)
// =========================================================================
const gameServer = net.createServer((socket) => {
    const clientIP = (socket.remoteAddress || '').replace('::ffff:', '');
    log(`TCP Connect: ${clientIP}`);

    tcpClients.set(socket, {
        id: null, name: "Connecting...", ip: clientIP,
        char_name: "", char_idx: 0, buffer: "",
        battle_enemies: null
    });

    socket.setNoDelay(true);

    socket.on('data', (data) => {
        const info = tcpClients.get(socket);
        if (!info) return;
        info.buffer += data.toString('ascii');
        let idx;
        while ((idx = info.buffer.indexOf('\n')) !== -1) {
            const line = info.buffer.substring(0, idx + 1);
            info.buffer = info.buffer.substring(idx + 1);
            handleTcpMessage(socket, info, line);
        }
        if (info.buffer.length > 4096) socket.destroy();
    });

    socket.on('close', () => {
        const info = tcpClients.get(socket);
        if (info && info.id !== null) {
            // If player was in battle, notify partner and broadcast BATTLEEND
            if (info.battle_enemies) {
                // Notify battle partner that this player disconnected
                if (info.battle_partner) {
                    const partner = httpClients.get(info.battle_partner) || null;
                    // Also check TCP clients for the partner
                    if (partner) {
                        partner.queue.push(encode('BATTLEDC', info.id, info.name));
                        partner.battle_partner = null;
                    }
                    info.battle_partner = null;
                }
                broadcast(encode('BATTLEEND', info.id), info.id);
                log(`TCP BattleEnd (disconnect): ${info.name} (ID ${info.id})`);
            }
            broadcast(encode('DELPLAYER', info.id), info.id);
            log(`TCP Left: ${info.name} (ID ${info.id})`);
            dashLog(`Player Left: ${info.name}`);
            dashEvent('player_left', info.id);
        }
        tcpClients.delete(socket);
        dashEvent('update_counts', { current: getPlayerCount(), max: serverConfig.maxPlayers });
    });

    socket.on('error', () => { });
});

function handleTcpMessage(socket, info, line) {
    const parts = decode(line);
    if (parts.length === 0) return;

    switch (parts[0]) {
        case 'JOIN': {
            if (getPlayerCount() >= serverConfig.maxPlayers) { socket.end(); return; }
            const id = nextId++;
            info.id = id;
            info.name = parts[1] || 'Player';
            info.char_name = parts[2] || '';
            info.char_idx = parseInt(parts[3]) || 0;

            socket.write(encode('WELCOME', id, serverConfig.name));
            socket.write(encode('CHAT', 0, 'Server', serverConfig.motd));

            // Send all existing players (TCP + HTTP) to new client
            for (const p of getAllPlayers()) {
                if (p.id === id) continue;
                socket.write(encode('ADDPLAYER', p.id, p.name, p.char_name, p.char_idx));
                // Also send battle state of existing players who are in battle
                if (p.battle_enemies) {
                    socket.write(encode('BATTLESTART', p.id, p.battle_enemies));
                }
            }

            // Announce new player to everyone else
            broadcast(encode('ADDPLAYER', id, info.name, info.char_name, info.char_idx), id);

            log(`TCP Join: ${info.name} (ID ${id})`);
            dashLog(`Player Joined: ${info.name} (TCP, ID: ${id})`);
            dashEvent('player_join', { id, name: info.name, ip: info.ip, mode: 'TCP' });
            dashEvent('update_counts', { current: getPlayerCount(), max: serverConfig.maxPlayers });
            break;
        }
        case 'POS': {
            if (info.id === null || parts.length < 8) return;
            info.char_name = parts[6];
            info.char_idx = parseInt(parts[7]) || 0;
            broadcast(encode('POS', info.id, parts[1], parts[2], parts[3], parts[4], parts[5], parts[6], parts[7]), info.id);
            break;
        }
        case 'CHAT': {
            if (info.id === null || parts.length < 2) return;
            const chatPkt = encode('CHAT', info.id, info.name, parts[1]);
            broadcast(chatPkt);
            dashEvent('chat', { name: info.name, msg: parts[1] });
            break;
        }
        case 'BATTLESTART': {
            // Format: BATTLESTART|comma_separated_enemy_names
            if (info.id === null || parts.length < 2) return;
            info.battle_enemies = parts[1];
            broadcast(encode('BATTLESTART', info.id, parts[1]), info.id);
            log(`TCP BattleStart: ${info.name} (ID ${info.id}) enemies: ${parts[1]}`);
            dashLog(`Battle Started: ${info.name} vs ${parts[1]}`);
            break;
        }
        case 'BATTLEEND': {
            // Format: BATTLEEND
            if (info.id === null) return;
            info.battle_enemies = null;
            broadcast(encode('BATTLEEND', info.id), info.id);
            log(`TCP BattleEnd: ${info.name} (ID ${info.id})`);
            dashLog(`Battle Ended: ${info.name}`);
            break;
        }
    }
}

// =========================================================================
//  HTTP GAME API (for internet play — works on Render.com etc.)
// =========================================================================
//  POST /api/join         body: NAME|CHAR_NAME|CHAR_IDX      → WELCOME|id|name|token
//  POST /api/sync         body: TOKEN|MAP|X|Y|DIR|SPD|CN|CI  → queued messages
//  POST /api/leave        body: TOKEN                         → OK
//  POST /api/chat         body: TOKEN|MESSAGE                 → OK
//  POST /api/battlestart  body: TOKEN|ENEMY1,ENEMY2,...       → OK
//  POST /api/battleend    body: TOKEN                         → OK
//  GET  /api/list         → server info (pipe delimited)
// =========================================================================

function parseBody(req) {
    return new Promise((resolve) => {
        let body = '';
        req.on('data', chunk => {
            body += chunk.toString();
            if (body.length > 4096) { resolve(null); req.destroy(); }
        });
        req.on('end', () => resolve(body));
    });
}

// Get body from either POST body or GET ?d= query parameter
function getBody(req) {
    const urlObj = require('url').parse(req.url, true);
    if (req.method === 'GET' && urlObj.query.d) {
        return Promise.resolve(decodeURIComponent(urlObj.query.d));
    }
    return parseBody(req);
}

// Extract the path without query string
function getPath(url) {
    const idx = url.indexOf('?');
    return idx >= 0 ? url.substring(0, idx) : url;
}

function handleApiJoin(req, res) {
    getBody(req).then(body => {
        if (!body) { res.writeHead(400); res.end('Bad request'); return; }

        if (getPlayerCount() >= serverConfig.maxPlayers) {
            res.writeHead(503); res.end('Server full'); return;
        }

        const parts = body.split(DELIM);
        const id = nextId++;
        const token = generateToken();
        const clientIP = (req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').replace('::ffff:', '');

        const clientInfo = {
            id, token,
            name: parts[0] || 'Player',
            ip: clientIP,
            char_name: parts[1] || '',
            char_idx: parseInt(parts[2]) || 0,
            lastPoll: Date.now(),
            queue: [],
            battle_enemies: null
        };

        httpClients.set(token, clientInfo);

        // Queue messages: welcome, motd, existing players
        let response = encode('WELCOME', id, serverConfig.name, token);
        response += encode('CHAT', 0, 'Server', serverConfig.motd);

        for (const p of getAllPlayers()) {
            if (p.id === id) continue;
            response += encode('ADDPLAYER', p.id, p.name, p.char_name, p.char_idx);
            // Also send battle state of existing players who are in battle
            if (p.battle_enemies) {
                response += encode('BATTLESTART', p.id, p.battle_enemies);
            }
        }

        // Announce to everyone else
        broadcast(encode('ADDPLAYER', id, clientInfo.name, clientInfo.char_name, clientInfo.char_idx), id);

        log(`HTTP Join: ${clientInfo.name} (ID ${id})`);
        dashLog(`Player Joined: ${clientInfo.name} (HTTP, ID: ${id})`);
        dashEvent('player_join', { id, name: clientInfo.name, ip: clientIP, mode: 'HTTP' });
        dashEvent('update_counts', { current: getPlayerCount(), max: serverConfig.maxPlayers });

        res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
        res.end(response);
    });
}

function handleApiSync(req, res) {
    getBody(req).then(body => {
        if (!body) { res.writeHead(400); res.end('Bad'); return; }

        const parts = body.split(DELIM);
        if (parts.length < 1) { res.writeHead(400); res.end('Bad'); return; }

        const token = parts[0];
        const info = httpClients.get(token);
        if (!info) { res.writeHead(401); res.end('Invalid token'); return; }

        info.lastPoll = Date.now();

        // Process position if included (token|map|x|y|dir|spd|cn|ci)
        if (parts.length >= 8) {
            info.char_name = parts[6];
            info.char_idx = parseInt(parts[7]) || 0;
            broadcast(
                encode('POS', info.id, parts[1], parts[2], parts[3], parts[4], parts[5], parts[6], parts[7]),
                info.id
            );
        }

        // Flush queued messages to this client
        const messages = info.queue.join('');
        info.queue = [];

        res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
        res.end(messages);
    });
}

function handleApiChat(req, res) {
    getBody(req).then(body => {
        if (!body) { res.writeHead(400); res.end('Bad'); return; }
        const parts = body.split(DELIM);
        if (parts.length < 2) { res.writeHead(400); res.end('Bad'); return; }

        const token = parts[0];
        const info = httpClients.get(token);
        if (!info) { res.writeHead(401); res.end('Invalid token'); return; }

        info.lastPoll = Date.now();
        const chatPkt = encode('CHAT', info.id, info.name, parts[1]);
        broadcast(chatPkt);
        dashEvent('chat', { name: info.name, msg: parts[1] });

        res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
        res.end('OK');
    });
}

function handleApiBattleStart(req, res) {
    getBody(req).then(body => {
        if (!body) { res.writeHead(400); res.end('Bad'); return; }
        const parts = body.split(DELIM);
        if (parts.length < 2) { res.writeHead(400); res.end('Bad'); return; }

        const token = parts[0];
        const info = httpClients.get(token);
        if (!info) { res.writeHead(401); res.end('Invalid token'); return; }

        info.lastPoll = Date.now();
        info.battle_enemies = parts[1];
        broadcast(encode('BATTLESTART', info.id, parts[1]), info.id);
        log(`HTTP BattleStart: ${info.name} (ID ${info.id}) enemies: ${parts[1]}`);
        dashLog(`Battle Started: ${info.name} vs ${parts[1]}`);

        res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
        res.end('OK');
    });
}

function handleApiBattleEnd(req, res) {
    getBody(req).then(body => {
        if (!body) { res.writeHead(400); res.end('Bad'); return; }
        const token = body.trim();
        const info = httpClients.get(token);
        if (!info) { res.writeHead(401); res.end('Invalid token'); return; }

        info.lastPoll = Date.now();
        info.battle_enemies = null;

        // Notify and unlink battle partner
        if (info.battle_partner) {
            const partner = httpClients.get(info.battle_partner);
            if (partner) {
                partner.queue.push(encode('BATTLEDC', info.id, info.name));
                partner.battle_partner = null;
            }
            info.battle_partner = null;
        }

        broadcast(encode('BATTLEEND', info.id), info.id);
        log(`HTTP BattleEnd: ${info.name} (ID ${info.id})`);
        dashLog(`Battle Ended: ${info.name}`);

        res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
        res.end('OK');
    });
}

function handleApiBattleJoin(req, res) {
    getBody(req).then(body => {
        if (!body) { res.writeHead(400); res.end('Bad'); return; }
        const parts = body.split(DELIM);
        // parts[0] = joiner's token
        // parts[1] = target player ID (Team 1)
        // parts[2] = joiner's party data (comma-sep: name:maxhp:def,...)
        if (parts.length < 3) { res.writeHead(400); res.end('Bad'); return; }

        const token = parts[0];
        const info = httpClients.get(token);
        if (!info) { res.writeHead(401); res.end('Invalid token'); return; }

        info.lastPoll = Date.now();
        const targetPid = parseInt(parts[1]);
        const partyData = parts[2];

        // Find target player (Team 1) by ID
        let targetToken = null;
        let targetInfo = null;
        for (const [t, i] of httpClients) {
            if (i.id === targetPid) {
                targetToken = t;
                targetInfo = i;
                break;
            }
        }

        if (!targetInfo || !targetInfo.battle_enemies) {
            res.writeHead(404); res.end('Battle not found'); return;
        }

        // Check if battle is full (already has a partner)
        if (targetInfo.battle_partner) {
            res.writeHead(409); res.end('Battle full'); return;
        }

        // Link partners
        info.battle_partner = targetToken;
        targetInfo.battle_partner = token;
        info.battle_enemies = targetInfo.battle_enemies;

        // Notify Team 1 that Team 2 joined (with party data)
        targetInfo.queue.push(encode('BATTLEJOIN', info.id, info.name, partyData));

        log(`HTTP BattleJoin: ${info.name} joined ${targetInfo.name}'s battle`);
        dashLog(`Battle Joined: ${info.name} joined ${targetInfo.name}`);

        res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
        res.end('OK');
    });
}

function handleApiBattleAction(req, res) {
    getBody(req).then(body => {
        if (!body) { res.writeHead(400); res.end('Bad'); return; }
        const parts = body.split(DELIM);
        if (parts.length < 2) { res.writeHead(400); res.end('Bad'); return; }

        const token = parts[0];
        const info = httpClients.get(token);
        if (!info) { res.writeHead(401); res.end('Invalid token'); return; }

        info.lastPoll = Date.now();
        const actionData = parts.slice(1).join(DELIM);

        // Relay to battle partner
        if (info.battle_partner) {
            const partner = httpClients.get(info.battle_partner);
            if (partner) {
                partner.queue.push(encode('BATTLEACTION', info.id, actionData));
            }
        }

        res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
        res.end('OK');
    });
}

function handleApiLeave(req, res) {
    getBody(req).then(body => {
        if (!body) { res.writeHead(400); res.end('Bad'); return; }
        const token = body.trim();
        const info = httpClients.get(token);
        if (info) {
            // If player was in battle, broadcast BATTLEEND before removing
            if (info.battle_enemies) {
                broadcast(encode('BATTLEEND', info.id), info.id);
                log(`HTTP BattleEnd (leave): ${info.name} (ID ${info.id})`);
            }
            broadcast(encode('DELPLAYER', info.id), info.id);
            log(`HTTP Left: ${info.name} (ID ${info.id})`);
            dashLog(`Player Left: ${info.name}`);
            dashEvent('player_left', info.id);
            httpClients.delete(token);
            dashEvent('update_counts', { current: getPlayerCount(), max: serverConfig.maxPlayers });
        }
        res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
        res.end('OK');
    });
}

function handleApiList(req, res) {
    const count = getPlayerCount();
    // Determine what IP to show
    let displayIP;
    if (PUBLIC_URL) {
        // Cloud deployment — show the public URL (strip protocol for game client)
        displayIP = PUBLIC_URL.replace(/^https?:\/\//, '');
    } else {
        displayIP = getLocalIP();
    }
    const port = PUBLIC_URL ? 443 : GAME_PORT;
    const mode = PUBLIC_URL ? 'HTTP' : 'TCP';

    // Format: NAME|IP_OR_HOST|PORT|CURRENT|MAX|MODE
    const data = `${serverConfig.name}|${displayIP}|${port}|${count}|${serverConfig.maxPlayers}|${mode}`;
    res.writeHead(200, { 'Content-Type': 'text/plain', 'Access-Control-Allow-Origin': '*' });
    res.end(data);
}

// ─── HTTP TIMEOUT CLEANUP ───────────────────────────────────────────────
setInterval(() => {
    const now = Date.now();
    for (const [token, info] of httpClients) {
        if (now - info.lastPoll > HTTP_TIMEOUT) {
            // If player was in battle, notify partner and broadcast BATTLEEND
            if (info.battle_enemies) {
                // Notify battle partner that this player timed out
                if (info.battle_partner) {
                    const partner = httpClients.get(info.battle_partner);
                    if (partner) {
                        partner.queue.push(encode('BATTLEDC', info.id, info.name));
                        partner.battle_partner = null;
                    }
                    info.battle_partner = null;
                }
                broadcast(encode('BATTLEEND', info.id), info.id);
                log(`HTTP BattleEnd (timeout): ${info.name} (ID ${info.id})`);
            }
            broadcast(encode('DELPLAYER', info.id), info.id);
            log(`HTTP Timeout: ${info.name} (ID ${info.id})`);
            dashLog(`Player Timed Out: ${info.name}`);
            dashEvent('player_left', info.id);
            httpClients.delete(token);
            dashEvent('update_counts', { current: getPlayerCount(), max: serverConfig.maxPlayers });
        }
    }
}, 10000);

// =========================================================================
//  WEB SERVER (Dashboard + HTTP API)
// =========================================================================
const httpServer = http.createServer((req, res) => {
    // ─── API Routes (accept both GET and POST for HTTPS compatibility) ──
    const path = getPath(req.url);
    if (path === '/api/join') { handleApiJoin(req, res); return; }
    if (path === '/api/sync') { handleApiSync(req, res); return; }
    if (path === '/api/chat') { handleApiChat(req, res); return; }
    if (path === '/api/leave') { handleApiLeave(req, res); return; }
    if (path === '/api/battlestart') { handleApiBattleStart(req, res); return; }
    if (path === '/api/battleend') { handleApiBattleEnd(req, res); return; }
    if (path === '/api/battlejoin') { handleApiBattleJoin(req, res); return; }
    if (path === '/api/battleaction') { handleApiBattleAction(req, res); return; }
    if (path === '/api/list') { handleApiList(req, res); return; }
    // Also support /list for backwards compat
    if (path === '/list') { handleApiList(req, res); return; }

    // ─── CORS preflight ─────────────────────────────────────────────
    if (req.method === 'OPTIONS') {
        res.writeHead(204, {
            'Access-Control-Allow-Origin': '*',
            'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
            'Access-Control-Allow-Headers': 'Content-Type'
        });
        res.end();
        return;
    }

    // ─── Socket.IO client library ───────────────────────────────────
    // Let Socket.IO handle its own routes
    if (req.url.startsWith('/socket.io')) return;

    // ─── Dashboard ──────────────────────────────────────────────────
    if (req.method === 'GET' && (req.url === '/' || req.url === '/dashboard')) {
        res.writeHead(200, { 'Content-Type': 'text/html' });
        res.end(dashboardHTML());
        return;
    }

    // ─── Health check (for Render.com) ──────────────────────────────
    if (req.method === 'GET' && req.url === '/health') {
        res.writeHead(200, { 'Content-Type': 'text/plain' });
        res.end('OK');
        return;
    }

    res.writeHead(404);
    res.end('Not found');
});

// ─── SOCKET.IO FOR DASHBOARD ────────────────────────────────────────────
let socketIoLoaded = false;
try {
    const { Server } = require('socket.io');
    ioInstance = new Server(httpServer);

    ioInstance.on('connection', (socket) => {
        socket.emit('config', serverConfig);
        socket.emit('update_counts', { current: getPlayerCount(), max: serverConfig.maxPlayers });

        const playerList = getAllPlayers().map(p => ({
            id: p.id, name: p.name, ip: p.ip || '?',
            mode: httpClients.has(p.token) ? 'HTTP' : 'TCP'
        }));
        socket.emit('full_player_list', playerList);

        socket.on('admin_kick', (id) => {
            // Kick from TCP
            for (const [sock, info] of tcpClients) {
                if (info.id === id) { sock.end(); break; }
            }
            // Kick from HTTP
            for (const [token, info] of httpClients) {
                if (info.id === id) {
                    if (info.battle_enemies) {
                        broadcast(encode('BATTLEEND', info.id), info.id);
                    }
                    broadcast(encode('DELPLAYER', info.id), info.id);
                    httpClients.delete(token);
                    dashLog(`Kicked: ${info.name}`);
                    dashEvent('player_left', info.id);
                    dashEvent('update_counts', { current: getPlayerCount(), max: serverConfig.maxPlayers });
                    break;
                }
            }
        });

        socket.on('admin_chat', (msg) => {
            const chatPkt = encode('CHAT', 0, 'Admin', msg);
            broadcast(chatPkt);
            dashEvent('chat', { name: 'Admin', msg });
        });

        socket.on('update_config', (cfg) => {
            if (cfg.name) serverConfig.name = cfg.name;
            if (cfg.maxPlayers) serverConfig.maxPlayers = parseInt(cfg.maxPlayers);
            if (cfg.motd !== undefined) serverConfig.motd = cfg.motd;
            dashEvent('config', serverConfig);
            log(`Config updated: ${JSON.stringify(serverConfig)}`);
        });
    });

    socketIoLoaded = true;
} catch (e) {
    log('Socket.IO not installed — dashboard will work without live updates');
    log('Run: npm install socket.io');
}

// ─── START SERVERS ──────────────────────────────────────────────────────
gameServer.listen(GAME_PORT, '0.0.0.0', () => {
    log(`TCP Game Server listening on port ${GAME_PORT}`);
});

httpServer.listen(WEB_PORT, '0.0.0.0', () => {
    const localIP = getLocalIP();
    log(`HTTP Server listening on port ${WEB_PORT}`);
    log(`Dashboard: http://${localIP}:${WEB_PORT}`);
    if (PUBLIC_URL) {
        log(`Public URL: ${PUBLIC_URL}`);
    }
    log(`Socket.IO: ${socketIoLoaded ? 'enabled' : 'disabled (npm install socket.io to enable)'}`);
});

// =========================================================================
//  DASHBOARD HTML
// =========================================================================
function dashboardHTML() {
    return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>VXU Server Dashboard</title>
<style>
* { margin: 0; padding: 0; box-sizing: border-box; }
body { font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; background: #1a1a2e; color: #e0e0e0; padding: 20px; }
h1 { color: #4cc9f0; margin-bottom: 20px; }
h2 { color: #7b2cbf; margin-bottom: 10px; font-size: 1.2em; }

.grid { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; }
.card { background: #16213e; border-radius: 8px; padding: 20px; border: 1px solid #0f3460; }

table { width: 100%; border-collapse: collapse; margin-top: 10px; }
th, td { text-align: left; padding: 8px; border-bottom: 1px solid #0f3460; }
th { color: #4cc9f0; font-weight: 600; }

.btn { padding: 6px 14px; border: none; border-radius: 4px; cursor: pointer; font-size: 0.85em; }
.btn-primary { background: #4cc9f0; color: #1a1a2e; }
.btn-danger { background: #e63946; color: #fff; }
.btn-small { padding: 3px 8px; font-size: 0.75em; }

input, textarea { background: #0f3460; border: 1px solid #4cc9f0; color: #e0e0e0; padding: 6px 10px; border-radius: 4px; width: 100%; margin: 4px 0; }
textarea { height: 60px; resize: vertical; }

#chat-box { height: 200px; overflow-y: auto; background: #0f3460; border-radius: 4px; padding: 10px; margin: 10px 0; font-family: monospace; font-size: 0.85em; }
.chat-msg { padding: 2px 0; }

.stat { font-size: 2em; color: #4cc9f0; font-weight: bold; }
.stat-label { font-size: 0.85em; color: #888; }

#no-players { color: #888; font-style: italic; padding: 10px; }

.mode-badge { padding: 2px 8px; border-radius: 10px; font-size: 0.75em; font-weight: bold; }
.mode-tcp { background: #2a9d8f; color: #fff; }
.mode-http { background: #e76f51; color: #fff; }

.chat-input-row { display: flex; gap: 8px; }
.chat-input-row input { flex: 1; }
</style>
</head>
<body>

<h1>VXU Server Dashboard</h1>

<div class="grid">
    <div class="card">
        <h2>Server Status</h2>
        <div class="stat" id="player-count">0</div>
        <div class="stat-label">/ <span id="max-players">20</span> players</div>
    </div>
    <div class="card">
        <h2>Server Config</h2>
        <label>Name: <input id="cfg-name" value="${serverConfig.name}"></label>
        <label>Max Players: <input id="cfg-max" type="number" value="${serverConfig.maxPlayers}"></label>
        <label>MOTD: <textarea id="cfg-motd">${serverConfig.motd}</textarea></label>
        <button class="btn btn-primary" onclick="saveConfig()">Save</button>
    </div>
</div>

<div class="card" style="margin-top:20px">
    <h2>Players</h2>
    <div id="no-players">No players connected</div>
    <table><thead><tr><th>ID</th><th>Name</th><th>IP</th><th>Mode</th><th></th></tr></thead>
    <tbody id="player-table"></tbody></table>
</div>

<div class="card" style="margin-top:20px">
    <h2>Chat / Log</h2>
    <div id="chat-box"></div>
    <div class="chat-input-row">
        <input id="admin-input" placeholder="Send message as Admin..." onkeydown="if(event.key==='Enter')sendChat()">
        <button class="btn btn-primary" onclick="sendChat()">Send</button>
    </div>
</div>

<script>
let socket = null;
let players = [];

function tryConnect() {
    if (typeof io === 'undefined') {
        addLog('<span style="color:#e63946">Socket.IO not available. Install with: npm install socket.io</span>');
        return;
    }
    socket = io();
    socket.on('config', cfg => {
        document.getElementById('cfg-name').value = cfg.name;
        document.getElementById('cfg-max').value = cfg.maxPlayers;
        document.getElementById('cfg-motd').value = cfg.motd;
        document.getElementById('max-players').textContent = cfg.maxPlayers;
    });
    socket.on('update_counts', d => {
        document.getElementById('player-count').textContent = d.current;
        document.getElementById('max-players').textContent = d.max;
    });
    socket.on('full_player_list', list => { players = list; renderPlayers(); });
    socket.on('player_join', p => { players.push(p); renderPlayers(); addLog('<span style="color:#2a9d8f">+ ' + esc(p.name) + ' joined (' + p.mode + ')</span>'); });
    socket.on('player_left', id => { players = players.filter(p => p.id !== id); renderPlayers(); });
    socket.on('log', msg => addLog(esc(msg)));
    socket.on('chat', d => addLog('<b>' + esc(d.name) + ':</b> ' + esc(d.msg)));
}

function esc(s) { const d = document.createElement('div'); d.textContent = s; return d.innerHTML; }

function addLog(html) {
    const box = document.getElementById('chat-box');
    const div = document.createElement('div');
    div.className = 'chat-msg';
    div.innerHTML = html;
    box.appendChild(div);
    box.scrollTop = box.scrollHeight;
}

function renderPlayers() {
    const tbody = document.getElementById('player-table');
    const noP = document.getElementById('no-players');
    tbody.innerHTML = '';
    noP.style.display = players.length === 0 ? 'block' : 'none';
    players.forEach(p => {
        const tr = document.createElement('tr');
        const ip = (p.ip || '?').replace('::ffff:', '');
        const modeClass = (p.mode === 'HTTP') ? 'mode-http' : 'mode-tcp';
        const modeLabel = p.mode || 'TCP';
        tr.innerHTML = '<td>' + p.id + '</td><td>' + esc(p.name) + '</td><td>' + esc(ip) + '</td>'
            + '<td><span class="mode-badge ' + modeClass + '">' + modeLabel + '</span></td>'
            + '<td><button class="btn btn-danger btn-small" onclick="kick(' + p.id + ')">Kick</button></td>';
        tbody.appendChild(tr);
    });
}

function sendChat() {
    const input = document.getElementById('admin-input');
    if (socket && input.value.trim()) {
        socket.emit('admin_chat', input.value);
        input.value = '';
    }
}

function saveConfig() {
    if (socket) {
        socket.emit('update_config', {
            name: document.getElementById('cfg-name').value,
            maxPlayers: parseInt(document.getElementById('cfg-max').value),
            motd: document.getElementById('cfg-motd').value
        });
    }
}

function kick(id) {
    if (socket && confirm('Kick player ID ' + id + '?')) {
        socket.emit('admin_kick', id);
    }
}

// Load Socket.IO dynamically
const script = document.createElement('script');
script.src = '/socket.io/socket.io.js';
script.onload = tryConnect;
script.onerror = tryConnect;
document.head.appendChild(script);
</script>

</body>
</html>`;
}
