import { WebSocketServer } from 'ws';

const PORT = process.env.PORT || 10000;
const wss = new WebSocketServer({ port: PORT });
const rooms = new Map(); // roomId -> Map(clientId, { ws, role })

function broadcastRoom(roomId, payload, excludeId = null) {
  const room = rooms.get(roomId);
  if (!room) return;
  const raw = JSON.stringify(payload);
  for (const [id, client] of room.entries()) {
    if (id === excludeId) continue;
    if (client.ws.readyState === 1) client.ws.send(raw);
  }
}

wss.on('connection', (ws) => {
  let currentRoom = null;
  let clientId = null;

  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }

    const roomId = String(msg.room || 'casa1').trim() || 'casa1';
    clientId = String(msg.from || clientId || '').trim();
    if (!clientId) return;

    if (!rooms.has(roomId)) rooms.set(roomId, new Map());
    const room = rooms.get(roomId);
    currentRoom = roomId;
    room.set(clientId, { ws, role: msg.role || room.get(clientId)?.role || 'unknown' });

    if (msg.type === 'join') {
      broadcastRoom(roomId, { type: 'peer-joined', room: roomId, from: clientId, role: msg.role }, clientId);
      return;
    }

    if (msg.to && room.has(msg.to)) {
      const target = room.get(msg.to);
      if (target.ws.readyState === 1) {
        target.ws.send(JSON.stringify({ ...msg, room: roomId, from: clientId }));
      }
      return;
    }

    broadcastRoom(roomId, { ...msg, room: roomId, from: clientId }, clientId);
  });

  ws.on('close', () => {
    if (!currentRoom || !clientId) return;
    const room = rooms.get(currentRoom);
    if (!room) return;
    room.delete(clientId);
    broadcastRoom(currentRoom, { type: 'peer-left', room: currentRoom, from: clientId }, clientId);
    if (room.size === 0) rooms.delete(currentRoom);
  });
});
