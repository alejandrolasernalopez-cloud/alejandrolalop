// Servidor de salas y emparejamiento: npm i ws && node server.js
const { WebSocketServer } = require('ws');
const wss = new WebSocketServer({ port: process.env.PORT || 8080 });
const rooms = {}, queues = { '1v1': [], '2v2': [] };
const cap = m => (m === '2v2' ? 4 : 2);
const send = (w, m) => w.readyState === 1 && w.send(JSON.stringify(m));
const code = () => Math.random().toString(36).slice(2, 7).toUpperCase();
const ok = s => typeof s === 'string' && s.length < 16;

function newRoom(mode) {
  let c; do c = code(); while (rooms[c]);
  return (rooms[c] = { c, mode, p: [] });
}
function add(r, w, auto) {
  if (r.p.length >= cap(r.mode)) return send(w, { t: 'err', m: 'La sala está llena' });
  w.room = r; r.p.push({ w, pick: null });
  send(w, { t: 'room', room: r.c, mode: r.mode, cap: cap(r.mode), auto: !!auto });
  r.p.forEach(p => send(p.w, { t: 'count', n: r.p.length, cap: cap(r.mode) }));
}
function leave(w) {
  for (const k in queues) queues[k] = queues[k].filter(x => x !== w);
  const r = w.room; if (!r) return;
  r.p = r.p.filter(p => p.w !== w); w.room = null;
  if (!r.p.length) delete rooms[r.c];
  else r.p.forEach(p => { p.pick = null; send(p.w, { t: 'count', n: r.p.length, cap: cap(r.mode) }); });
}
function tryStart(r) {
  if (r.p.length < cap(r.mode) || r.p.some(p => !p.pick)) return;
  const h = r.p.length / 2, seed = (Math.random() * 2 ** 32) >>> 0;
  const team = a => ({ sel: a.map(p => p.pick.sel[0]), vr: a.map(p => p.pick.vr[0]) });
  r.p.forEach((p, i) => send(p.w, { t: 'start', seed, mode: r.mode, side: i < h ? 0 : 1, a: team(r.p.slice(0, h)), b: team(r.p.slice(h)) }));
  r.p.forEach(p => (p.pick = null));
}

wss.on('connection', w => {
  w.on('message', d => {
    let m; try { m = JSON.parse(d); } catch (e) { return; }
    const mode = m.mode === '2v2' ? '2v2' : '1v1';
    if (m.t === 'create') { leave(w); add(newRoom(mode), w); }
    if (m.t === 'join') { leave(w); const r = rooms[String(m.room)]; r ? add(r, w) : send(w, { t: 'err', m: 'Sala inexistente' }); }
    if (m.t === 'queue') { // solo jugadores reales, nunca bots
      leave(w); const q = queues[mode]; q.push(w);
      if (q.length >= cap(mode)) { const r = newRoom(mode); q.splice(0, cap(mode)).forEach(x => add(r, x, true)); }
      else send(w, { t: 'err', m: 'Buscando jugadores reales...' });
    }
    if (m.t === 'pick' && w.room && Array.isArray(m.sel) && ok(m.sel[0])) {
      const me = w.room.p.find(p => p.w === w);
      if (me) { me.pick = { sel: [m.sel[0]], vr: [Number(m.vr && m.vr[0]) | 0] }; tryStart(w.room); }
    }
  });
  w.on('close', () => leave(w));
});
console.log('Servidor listo en el puerto', process.env.PORT || 8080);
