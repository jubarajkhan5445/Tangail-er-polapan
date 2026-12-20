const express = require('express');
const http = require('http');
const fs = require('fs');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server);
app.use(express.static('public'));

const UPAZILAS = ['Tangail Sadar','Basail','Bhuapur','Delduar','Dhanbari','Ghatail','Gopalpur','Kalihati','Madhupur','Mirzapur','Nagarpur','Sakhipur'];
const queues = { random: [], gender: [] };
const lobbyHistory = [];
const clean = (s, n) => String(s || '').replace(/[\u0000-\u001f<>]/g, '').trim().slice(0, n);
const broadcastCount = () => io.emit('online', io.engine.clientsCount);

function unqueue(s) { for (const k in queues) queues[k] = queues[k].filter(x => x !== s); }

function leavePartner(s, notify = true) {
  const p = s.data.partner;
  if (p) {
    s.data.partner = null;
    if (p.data.partner === s) {
      p.data.partner = null;
      if (notify) p.emit('partner-left');
    }
  }
}

function pair(a, b) {
  a.data.partner = b; b.data.partner = a;
  a.data.recent = []; b.data.recent = [];
  a.emit('matched', { nick: b.data.nick, upazila: b.data.upazila });
  b.emit('matched', { nick: a.data.nick, upazila: a.data.upazila });
}

io.on('connection', (socket) => {
  socket.data = { partner: null, last: 0, recent: [] };
  broadcastCount();

  socket.on('profile', (p) => {
    const up = UPAZILAS.includes(p.upazila) ? p.upazila : null;
    const nick = clean(p.nick, 20);
    if (!up || !nick || !p.adult) return socket.emit('profile-error', 'Choose your upazila, a nickname, and confirm the checkbox.');
    socket.data.nick = nick;
    socket.data.upazila = up;
    socket.data.gender = ['male', 'female'].includes(p.gender) ? p.gender : null;
    socket.emit('profile-ok');
  });

  socket.on('find', (mode) => {
    if (!socket.data.nick) return;
    leavePartner(socket);
    unqueue(socket);
    socket.leave('lobby');
    if (mode === 'gender') {
      const g = socket.data.gender;
      if (!g) return socket.emit('profile-error', 'Pick Male or Female to use Gender match.');
      const want = g === 'male' ? 'female' : 'male';
      const i = queues.gender.findIndex(x => x.data.gender === want);
      if (i >= 0) return pair(queues.gender.splice(i, 1)[0], socket);
      queues.gender.push(socket);
    } else {
      const other = queues.random.shift();
      if (other) return pair(other, socket);
      queues.random.push(socket);
    }
    socket.emit('waiting');
  });

  socket.on('lobby', () => {
    if (!socket.data.nick) return;
    leavePartner(socket); unqueue(socket);
    socket.join('lobby');
    socket.emit('lobby-ready', lobbyHistory);
  });

  socket.on('typing', () => { socket.data.partner && socket.data.partner.emit('typing'); });

  socket.on('msg', (text) => {
    const now = Date.now();
    if (now - socket.data.last < 400) return;
    socket.data.last = now;
    text = clean(text, 500);
    if (!text) return;
    const m = { nick: socket.data.nick, upazila: socket.data.upazila, text, t: now };
    if (socket.rooms.has('lobby')) {
      lobbyHistory.push(m);
      if (lobbyHistory.length > 50) lobbyHistory.shift();
      io.to('lobby').emit('lobby-msg', m);
    } else if (socket.data.partner) {
      const p = socket.data.partner;
      [socket, p].forEach(x => { x.data.recent.push(m); if (x.data.recent.length > 15) x.data.recent.shift(); });
      p.emit('msg', m);
    }
  });

  socket.on('report', (note) => {
    const entry = { time: new Date().toISOString(), reporter: socket.data.nick, note: clean(note, 300),
      against: socket.data.partner ? socket.data.partner.data.nick : 'lobby', messages: socket.data.recent };
    fs.appendFile('reports.jsonl', JSON.stringify(entry) + '\n', () => {});
    socket.emit('reported');
  });

  socket.on('leave', () => { leavePartner(socket); unqueue(socket); socket.leave('lobby'); });

  socket.on('disconnect', () => { leavePartner(socket); unqueue(socket); broadcastCount(); });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log('Running on ' + PORT));
