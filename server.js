const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const REGISTER_TIMEOUT_MS = 10000;
const MAX_MESSAGE_SIZE = 64 * 1024; // 64KB

// Map<sessionId, { phone: WebSocket | null, pc: WebSocket | null }>
const sessions = new Map();

function send(ws, obj) {
    if (ws && ws.readyState === 1) { // OPEN
        ws.send(JSON.stringify(obj));
    }
}

function closeWithReason(ws, code, reason) {
    if (ws) {
        ws.close(code, reason);
    }
}

function cleanupSession(sessionId, role) {
    const session = sessions.get(sessionId);
    if (!session) return;

    if (role) {
        session[role] = null;
    }

    // if both gone, remove session entirely
    if (!session.phone && !session.pc) {
        sessions.delete(sessionId);
        return;
    }

    // notify the remaining partner
    if (role === 'phone' && session.pc) {
        send(session.pc, { type: 'partner_disconnected' });
    } else if (role === 'pc' && session.phone) {
        send(session.phone, { type: 'partner_disconnected' });
    }
}

const wss = new WebSocketServer({ port: PORT });

console.log(`Relay server listening on port ${PORT}`);

wss.on('connection', (ws, req) => {
    let sessionId = null;
    let role = null;
    let registered = false;

    const registerTimer = setTimeout(() => {
        if (!registered) {
            closeWithReason(ws, 4000, 'registration timeout');
        }
    }, REGISTER_TIMEOUT_MS);

    ws.on('message', (data) => {
        let msg;
        try {
            if (Buffer.isBuffer(data) && data.length > MAX_MESSAGE_SIZE) {
                closeWithReason(ws, 1009, 'message too large');
                return;
            }
            msg = JSON.parse(data.toString());
        } catch {
            send(ws, { type: 'error', message: 'Invalid JSON' });
            return;
        }

        // Only allow register before registration; only allow ping/message after
        if (!registered) {
            if (msg.type !== 'register') {
                send(ws, { type: 'error', message: 'Must register first' });
                return;
            }
            if (!msg.role || !['phone', 'pc'].includes(msg.role)) {
                send(ws, { type: 'error', message: 'Invalid role. Must be "phone" or "pc"' });
                return;
            }
            if (!msg.session_id || typeof msg.session_id !== 'string' || !msg.session_id.trim()) {
                send(ws, { type: 'error', message: 'session_id is required' });
                return;
            }

            sessionId = msg.session_id.trim();
            role = msg.role;
            registered = true;
            clearTimeout(registerTimer);

            // Get or create session
            let session = sessions.get(sessionId);
            if (!session) {
                session = { phone: null, pc: null };
                sessions.set(sessionId, session);
            }

            // Session takeover: replace old connection of same role
            const oldWs = session[role];
            if (oldWs) {
                closeWithReason(oldWs, 4001, 'session takeover');
            }

            session[role] = ws;

            // If both roles present, notify both they're paired
            if (session.phone && session.pc) {
                send(session.phone, { type: 'paired', role: 'phone' });
                send(session.pc, { type: 'paired', role: 'pc' });
            }

            // Set up disconnect handler
            ws.on('close', () => {
                cleanupSession(sessionId, role);
            });

            ws.on('error', () => {
                cleanupSession(sessionId, role);
            });

            return;
        }

        // Already registered — handle message types
        switch (msg.type) {
            case 'message': {
                if (!msg.to || !['phone', 'pc'].includes(msg.to)) {
                    send(ws, { type: 'error', message: 'Invalid "to" field' });
                    return;
                }
                if (!msg.payload) {
                    send(ws, { type: 'error', message: 'Missing payload' });
                    return;
                }

                const session = sessions.get(sessionId);
                if (!session) {
                    send(ws, { type: 'error', message: 'Session not found' });
                    return;
                }

                const target = session[msg.to];
                if (!target || target.readyState !== 1) {
                    send(ws, { type: 'error', message: 'Recipient not connected' });
                    return;
                }

                // Forward message with "from" instead of "to"
                send(target, {
                    type: 'message',
                    from: role,
                    payload: msg.payload
                });
                break;
            }

            case 'ping':
                send(ws, { type: 'pong' });
                break;

            default:
                send(ws, { type: 'error', message: `Unknown message type: ${msg.type}` });
        }
    });

    ws.on('error', (err) => {
        // Error already handled in close handler
    });
});

// Periodic stale session cleanup (every 5 minutes)
setInterval(() => {
    for (const [sid, session] of sessions) {
        const phoneAlive = session.phone && session.phone.readyState === 1;
        const pcAlive = session.pc && session.pc.readyState === 1;
        if (!phoneAlive && !pcAlive) {
            sessions.delete(sid);
        }
    }
}, 5 * 60 * 1000);
