/* Онлайн без акаунтів. Кожен гравець шле свій стан через кілька публічних серверів повідомлень (MQTT поверх WebSocket)
   і слухає решту в тій самій кімнаті. Головного гравця немає: поки живий хоч один сервер, усі бачать усіх. */
(() => {
  if (window.claude?.use) return;
  const ROOT = 'psnig2', B = window.__brokers || [['wss://public.cloud.shiftr.io', 125, 'public', 'public'], ['wss://broker.emqx.io:8084/mqtt', 125], ['wss://test.mosquitto.org:8081/mqtt', 125], ['wss://broker.hivemq.com:8884/mqtt', 250]];
  const myId = 'p' + Math.random().toString(36).slice(2, 12), te = new TextEncoder(), td = new TextDecoder();
  let ch = 'PUB', seq = 0, up = false, J = [], U = [], L = [], q = false, ann = null;
  const me = {}, mk = {}, others = new Map(), rooms = new Map(), subs = [], conSubs = [], links = [];
  const plain = o => o && typeof o === 'object' && !Array.isArray(o), OK = /^p[a-z0-9]{4,14}$/;
  const pk = (id, pr) => ({ peer: id, by: null, isMe: id === myId, sameTab: id === myId, kind: 'viewer', guest: false, presence: pr, updatedAt: Date.now() });
  const flush = () => { if (q) return; q = true; queueMicrotask(() => { q = false; const c = { peers: [pk(myId, me), ...[...others].map(([i, o]) => pk(i, o.pr))], joined: J, updated: U, left: L }; J = []; U = []; L = []; subs.forEach(f => { try { f(c); } catch (e) { console.error(e); } }); }); };
  const drop = id => { const o = others.get(id); if (o) { others.delete(id); L.push(pk(id, o.pr)); flush(); } };
  const state = () => { const v = links.some(l => l.ok); if (up !== v) { up = v; conSubs.forEach(f => f(v)); } };
  /* однакове приходить кількома шляхами і не по черзі, тому для кожного поля пам'ятаємо номер останньої зміни */
  const take = (id, m) => {
    if (id === myId || !OK.test(id) || !plain(m)) return; if (m.bye) return drop(id); if (!plain(m.p) || !Number.isFinite(m.s)) return;
    let o = others.get(id), fresh = !o; if (fresh) { if (others.size > 23) return; o = { pr: {}, k: {}, t: 0 }; }
    o.t = Date.now(); let ch1 = false, n = 0; const pr = { ...o.pr };
    for (const k of Object.keys(m.p)) { if (!/^[a-z]{1,8}$/.test(k) || ++n > 24) continue; const v = m.p[k]; if (!Array.isArray(v) || !(v[0] > (o.k[k] ?? -1))) continue; o.k[k] = v[0]; if (v[1] === null) delete pr[k]; else pr[k] = v[1]; ch1 = true; }
    if (fresh) others.set(id, o); if (ch1 || fresh) { o.pr = pr; (fresh ? J : U).push(pk(id, pr)); flush(); } if (m.hi) setTimeout(() => links.forEach(l => l.full = true), Math.random() * 120);
  };
  const str = s => { const b = te.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
  const pkt = (h, v) => { let n = v.length; const l = []; do { let b = n % 128; n = n >> 7; if (n) b |= 128; l.push(b); } while (n); return new Uint8Array([h, ...l, ...v]); };
  const mkLink = ([url, gap, user, pw]) => {
    const l = { ok: false, full: true, hi: true, dirty: new Set(), at: 0, ch: '' }; let ws = null, buf = new Uint8Array(0), heard = 0, ping = 0, tries = 0, on = false, pid = 0;
    const raw = d => { if (ws && ws.readyState === 1 && ws.bufferedAmount < 65536) ws.send(d); };
    l.pub = (t, o) => raw(pkt(0x30, [...str(ROOT + '/' + t + '/' + myId), ...te.encode(JSON.stringify(o))]));
    l.join = () => { if (!on) return; if (l.ch && l.ch !== ch) raw(pkt(0xa2, [0, 9, ...str(`${ROOT}/${l.ch}/+`)])); l.ch = ch; l.ok = false; l.full = l.hi = true; pid = 10 + (pid + 1) % 200; l.pid = pid; raw(pkt(0x82, [0, pid, ...str(`${ROOT}/${ch}/+`), 0, ...str(`${ROOT}/rooms/+`), 0])); };
    const read = () => { for (;;) { let i = 1, n = 0, s = 0, b; do { if (i >= buf.length) return; b = buf[i++]; n |= (b & 127) << s; s += 7; } while (b & 128 && s < 28); if (n > 60000) return ws.close(); if (buf.length < i + n) return; const k = buf[0] >> 4, d = buf.subarray(i, i + n); buf = buf.slice(i + n); hand(k, d); } };
    const hand = (k, d) => {
      if (k === 2) { if (d[1]) return ws.close(); on = true; tries = 0; l.join(); }
      else if (k === 9) { if (d[1] === l.pid && d[2] < 128) { l.ok = true; state(); } }
      else if (k === 3) { const n = d[0] << 8 | d[1], t = td.decode(d.subarray(2, 2 + n)).split('/'); if (t.length !== 3 || d.length > 9000) return; let m; try { m = JSON.parse(td.decode(d.subarray(2 + n))); } catch (e) { return; }
        if (t[1] === 'rooms') { if (t[2] !== myId && plain(m) && /^[A-Z0-9]{4}$/.test(m.c) && (rooms.size < 60 || rooms.has(m.c))) rooms.set(m.c, { c: m.c, n: String(m.n || '').slice(0, 18), k: Math.max(1, Math.min(24, m.k | 0)), t: Date.now(), gone: !!m.x }); } else if (t[1] === ch) take(t[2], m); } };
    const open = () => { on = false; buf = new Uint8Array(0); heard = Date.now(); let w; try { w = ws = new WebSocket(url, 'mqtt'); } catch (e) { return; } w.binaryType = 'arraybuffer';
      w.onopen = () => w.send(pkt(0x10, [...str('MQTT'), 4, user ? 0xc2 : 2, 0, 30, ...str(myId + Math.random().toString(36).slice(2, 8)), ...(user ? [...str(user), ...str(pw)] : [])]));
      w.onmessage = e => { if (w !== ws) return; heard = Date.now(); const a = new Uint8Array(e.data), c = new Uint8Array(buf.length + a.length); c.set(buf); c.set(a, buf.length); buf = c; read(); };
      w.onclose = () => { if (w !== ws) return; ws = null; on = l.ok = false; l.ch = ''; state(); l.next = Date.now() + Math.min(15000, 700 * 2 ** Math.min(5, tries++)); }; };
    l.tick = now => { if (!ws) { if (now >= (l.next || 0)) open(); return; } if (now - heard > 14000) { const w = ws; w.onclose?.(); try { w.close(); } catch (e) {} return; } if (!l.ok) return; if (now - ping > 5000) { ping = now; raw(new Uint8Array([0xc0, 0])); }
      if (now - l.at < gap - 8) return; const full = l.full || now - (l.fa || 0) > 2500; if (!full && !l.dirty.size) return; const p = {}; for (const k of full ? Object.keys(mk) : l.dirty) p[k] = [mk[k], me[k] ?? null]; l.dirty.clear(); l.at = now; if (full) l.fa = now; l.full = false; const m = { s: seq, p }; if (l.hi) { m.hi = 1; l.hi = false; } l.pub(ch, m); };
    l.kick = () => { l.next = 0; tries = 0; }; return l;
  };
  B.forEach(b => links.push(mkLink(b)));
  let lastA = 0; const tick = () => { const now = Date.now(); links.forEach(l => l.tick(now)); if (now - lastA > 1500) { lastA = now; for (const [id, o] of others) if (now - o.t > 9000) drop(id); for (const [c, r] of rooms) if (now - r.t > 7000) rooms.delete(c); if (ann) links.forEach(l => l.ok && l.pub('rooms', ann)); } };
  /* у схованій вкладці звичайні таймери майже зупиняються, а у фоновому потоці ні */
  try { const w = new Worker(URL.createObjectURL(new Blob(['setInterval(()=>postMessage(0),25)'], { type: 'text/javascript' }))); w.onmessage = tick; } catch (e) {} setInterval(tick, 50); tick();
  const bye = () => { if (ann) links.forEach(l => l.ok && l.pub('rooms', { ...ann, x: 1 })); ann = null; links.forEach(l => l.ok && l.pub(ch, { bye: 1 })); };
  addEventListener('pagehide', bye); addEventListener('pageshow', () => links.forEach(l => { l.full = l.hi = true; })); addEventListener('online', () => links.forEach(l => l.kick()));
  const room = { presence: async patch => { seq++; for (const k in patch) { if (patch[k] === null) delete me[k]; else me[k] = JSON.parse(JSON.stringify(patch[k])); mk[k] = seq; links.forEach(l => l.dirty.add(k)); } },
    peers: () => [pk(myId, me), ...[...others].map(([i, o]) => pk(i, o.pr))], connected: () => up, emit: async () => {},
    onPeers: f => { subs.push(f); setTimeout(() => f({ peers: [], joined: [pk(myId, me), ...[...others].map(([i, o]) => pk(i, o.pr))], updated: [], left: [] })); return () => {}; }, onConnection: f => { conSubs.push(f); setTimeout(() => f(up)); return () => {}; } };
  window.P2P = { go: c => { c = c || 'PUB'; if (c === ch) return; bye(); ch = c; for (const id of [...others.keys()]) drop(id); links.forEach(l => l.join()); state(); }, announce: a => { ann = a && ch !== 'PUB' ? { c: ch, n: a.n, k: a.k } : null; }, rooms: () => [...rooms.values()].filter(r => !r.gone && r.c !== ch), get ch() { return ch; }, get n() { return others.size; }, get up() { return links.map(l => l.ok); } };
  window.claude = { use: async n => n === 'room' ? room : null };
})();
