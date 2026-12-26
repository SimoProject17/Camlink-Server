const { WebSocketServer } = require('ws');
const port = process.env.PORT || 8080;
const wss = new WebSocketServer({ port });

const rooms = new Map();

wss.on('connection', (ws) => {
  let currentRoom = null;

  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    const room = msg.room;
    if (!room) return;

    if (msg.type === 'join') {
      currentRoom = room;
      if (!rooms.has(room)) rooms.set(room, new Set());
      rooms.get(room).add(ws);
      for (const client of rooms.get(room)) {
        if (client !== ws && client.readyState === 1) {
          client.send(JSON.stringify({ type: 'peer-joined' }));
        }
      }
      return;
    }

    const peers = rooms.get(room);
    if (!peers) return;
    for (const client of peers) {
      if (client !== ws && client.readyState === 1) {
        client.send(JSON.stringify(msg));
      }
    }
  });

  ws.on('close', () => {
    if (currentRoom && rooms.has(currentRoom)) {
      const peers = rooms.get(currentRoom);
      peers.delete(ws);
      if (peers.size === 0) rooms.delete(currentRoom);
    }
  });
});

console.log(`Server di segnalazione attivo sulla porta ${port}`);
