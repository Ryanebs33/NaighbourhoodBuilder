// Hello: Neighbourhood Builder scoreboard service (Vercel function + Upstash Redis).
// Reads KV_REST_API_URL / KV_REST_API_TOKEN (or UPSTASH_REDIS_REST_URL / UPSTASH_REDIS_REST_TOKEN).
const RURL = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const RTOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const YEAR = 31536000, HALF = 15552000;

async function R(...cmd) {
  const r = await fetch(RURL, { method: 'POST', headers: { Authorization: `Bearer ${RTOK}`, 'Content-Type': 'application/json' }, body: JSON.stringify(cmd.map(String)) });
  const j = await r.json();
  if (j.error) throw new Error(j.error);
  return j.result;
}
const torDate = (offDays = 0) => new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Toronto', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date(Date.now() + offDays * 864e5));
const nk = s => String(s || '').trim().toLowerCase().replace(/\s+/g, '-').replace(/[^a-z0-9_-]/g, '').slice(0, 24);
const num = (v, lo, hi) => { v = Number(v); return Number.isFinite(v) ? Math.max(lo, Math.min(hi, Math.round(v))) : lo; };
const MODES = ['classic', 'daily', 'challenge'];
const pairs = a => { const o = []; for (let i = 0; a && i < a.length; i += 2) o.push([a[i], a[i + 1]]); return o; };
const parse = v => { try { return JSON.parse(v); } catch (e) { return null; } };
const fail = (res, status, code, error) => res.status(status).json({ ok: false, code, error });

function cleanPl(pl) { return Array.isArray(pl) && pl.length === 3 ? pl.map(v => num(v, 0, 5)) : null; }
function cleanRec(r) {
  if (!r || typeof r !== 'object') return null;
  const n = String(r.n || '').trim().slice(0, 16);
  if (!nk(n)) return null;
  const o = { n, t: num(r.t, -60, 400) };
  for (const k of ['plans', 'parks', 'pools', 'pylons', 'est', 'ext', 'ref']) o[k] = num(r[k], 0, 200);
  o.np = num(r.np, 0, 3); o.lots = num(r.lots, 0, 33); o.tier = num(r.tier, -1, 2);
  if (r.r !== undefined) o.r = num(r.r, 0, 300);
  if (r.m !== undefined) o.m = num(r.m, 1, 4);
  if (r.d !== undefined) o.d = num(r.d, 0, 9e15);
  if (MODES.includes(r.mode)) o.mode = r.mode;
  const pl = cleanPl(r.pl); if (pl) o.pl = pl;
  if (r.b && typeof r.b === 'object') { const js = JSON.stringify(r.b); if (js.length < 12000) o.b = JSON.parse(js); }
  return o;
}
function cleanGame(g) {
  if (!g || typeof g !== 'object' || !/^g[0-9a-z]{6,30}$/.test(String(g.id))) return null;
  const ps = Array.isArray(g.ps) ? g.ps.slice(0, 4).map(cleanRec).filter(Boolean) : [];
  if (!ps.length) return null;
  return { id: String(g.id), d: num(g.d, 0, 9e15), r: num(g.r, 0, 300), pl: cleanPl(g.pl) || [0, 0, 0], mode: MODES.includes(g.mode) ? g.mode : 'classic', ps,
    w: Array.isArray(g.w) ? g.w.slice(0, 4).map(x => String(x).slice(0, 16)) : [] };
}
const okDate = d => /^\d{4}-\d{2}-\d{2}$/.test(d) && [torDate(-1), torDate(0), torDate(1)].includes(d);
const okId = id => /^[A-Z0-9]{6}$/.test(String(id));
function genId() { const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let o = ''; for (let i = 0; i < 6; i++) o += A[Math.floor(Math.random() * A.length)]; return o; }
async function body(req) {
  if (req.body && typeof req.body === 'object') return req.body;
  if (typeof req.body === 'string') return parse(req.body) || {};
  const chunks = []; for await (const c of req) chunks.push(c);
  return parse(Buffer.concat(chunks).toString('utf8')) || {};
}


// ---------- online rooms: one Redis hash per room ----------
// fields: 'meta' (JSON), 'c0'..'c2' (round a city plan was first claimed), 'p:<pid>' (player JSON)
const ROOM_TTL = 172800, MAXP = 8;
const okPid = p => /^[a-z0-9]{12,32}$/.test(String(p || ''));
const okCode = c => /^[A-Z0-9]{5}$/.test(String(c || ''));
function cleanSnap(b) { if (!b || typeof b !== 'object') return null; const js = JSON.stringify(b); return js.length < 12000 ? JSON.parse(js) : null; }
async function loadRoom(code) {
  const flat = await R('HGETALL', 'hnb:room:' + code); if (!flat || !flat.length) return null;
  const room = { meta: null, claims: {}, players: {} };
  for (const [k, v] of pairs(flat)) {
    if (k === 'meta') room.meta = parse(v);
    else if (/^c[0-2]$/.test(k)) room.claims[k.slice(1)] = num(v, 1, 10000);
    else if (k.startsWith('p:')) { const pl = parse(v); if (pl) room.players[k.slice(2)] = pl; }
  }
  return room.meta ? room : null;
}
const saveMeta = (code, meta) => R('HSET', 'hnb:room:' + code, 'meta', JSON.stringify(meta));
const savePlayer = (code, pid, pl) => R('HSET', 'hnb:room:' + code, 'p:' + pid, JSON.stringify(pl));
const unapplied = p => (p.skips || []).filter(r => !(p.applied || []).includes(r)).length;
async function tryAdvance(code) {
  const room = await loadRoom(code); if (!room || room.meta.status !== 'play') return;
  const ps = Object.values(room.players), rd = room.meta.round;
  if (!ps.length || !ps.every(p => p.sub >= rd)) return;
  if (!(await R('SET', `hnb:rl:${code}:${rd}`, '1', 'NX', 'EX', ROOM_TTL))) return;
  const over = ps.some(p => p.fin || (p.ref || 0) + unapplied(p) >= 3);
  if (over) room.meta.status = 'over'; else room.meta.round = rd + 1;
  room.meta.at = Date.now();
  await saveMeta(code, room.meta);
}
function publicRoom(room, pid) {
  const ps = Object.entries(room.players).sort((a, b) => a[1].i - b[1].i).map(([k, p]) => ({ i: p.i, n: p.n, host: k === room.meta.host, me: k === pid, sub: p.sub || 0, fin: !!p.fin, ref: p.ref || 0, skips: p.skips || [], applied: p.applied || [], snap: p.snap || null }));
  return { code: room.meta.code, status: room.meta.status, round: room.meta.round, seed: room.meta.seed, claims: room.meta.status === 'lobby' ? {} : room.claims, max: MAXP, players: ps, host: room.meta.host === pid };
}

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  const q = req.query || {};
  if (!RURL || !RTOK) {
    if (req.method === 'GET' && q.ping !== undefined) return res.status(200).json({ ok: true, app: 'hnb', db: false });
    return fail(res, 503, 'nodb', 'Database not connected');
  }
  try {
    if (req.method === 'GET') {
      if (q.ping !== undefined) return res.status(200).json({ ok: true, app: 'hnb', db: true });
      if (q.room !== undefined) {
        const code = String(q.room).toUpperCase(); if (!okCode(code)) return fail(res, 400, 'bad', 'Bad room code');
        const room = await loadRoom(code); if (!room) return fail(res, 404, 'notfound', 'No such room');
        return res.status(200).json({ ok: true, room: publicRoom(room, okPid(q.pid) ? String(q.pid) : '') });
      }
      if (q.games !== undefined) {
        const list = await R('LRANGE', 'hnb:games', 0, 999);
        return res.status(200).json({ ok: true, games: (list || []).map(parse).filter(Boolean) });
      }
      if (q.daily !== undefined) {
        const date = String(q.daily);
        if (!/^\d{4}-\d{2}-\d{2}$/.test(date)) return fail(res, 400, 'bad', 'Bad date');
        const all = pairs(await R('HGETALL', 'hnb:d:' + date)).map(([, v]) => parse(v)).filter(Boolean);
        const top = all.filter(x => x.status === 'done' && x.rec).map(x => x.rec).sort((a, b) => b.t - a.t).slice(0, 5);
        return res.status(200).json({ ok: true, date, top, count: all.length });
      }
      if (q.c !== undefined) {
        const id = String(q.c).toUpperCase();
        if (!okId(id)) return fail(res, 400, 'bad', 'Bad code');
        const meta = parse(await R('GET', 'hnb:c:' + id));
        if (!meta) return fail(res, 404, 'notfound', 'No such challenge');
        const results = pairs(await R('HGETALL', 'hnb:cr:' + id)).map(([, v]) => parse(v)).filter(Boolean);
        return res.status(200).json({ ok: true, ch: { ...meta, results } });
      }
      return fail(res, 400, 'bad', 'Unknown request');
    }
    if (req.method !== 'POST') return fail(res, 405, 'bad', 'Method not allowed');
    const b = await body(req);
    if (typeof b.type === 'string' && b.type[0] === 'r' && b.type.length > 2) {
      const pid = String(b.pid || ''); if (!okPid(pid)) return fail(res, 400, 'bad', 'Bad player id');
      const name = String(b.name || '').trim().slice(0, 16);
      if (b.type === 'rnew') {
        if (!nk(name)) return fail(res, 400, 'bad', 'Enter a name');
        let code = null;
        for (let i = 0; i < 8 && !code; i++) { const A = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; let t = ''; for (let j = 0; j < 5; j++) t += A[Math.floor(Math.random() * A.length)]; if (await R('HSETNX', 'hnb:room:' + t, 'meta', JSON.stringify({ code: t, host: pid, status: 'lobby', round: 0, seed: Math.floor(Math.random() * 4294967295), at: Date.now() }))) code = t; }
        if (!code) return fail(res, 500, 'error', 'Could not make a room');
        await savePlayer(code, pid, { i: 0, n: name, sub: 0, at: Date.now() });
        await R('EXPIRE', 'hnb:room:' + code, ROOM_TTL);
        return res.status(200).json({ ok: true, code });
      }
      const code = String(b.code || '').toUpperCase(); if (!okCode(code)) return fail(res, 400, 'bad', 'Bad room code');
      const room = await loadRoom(code); if (!room) return fail(res, 404, 'notfound', 'No such room');
      const meta = room.meta, me = room.players[pid];
      if (b.type === 'rjoin') {
        if (me) return res.status(200).json({ ok: true });
        if (meta.status !== 'lobby') return fail(res, 409, 'started', 'That game has already started');
        if (!nk(name)) return fail(res, 400, 'bad', 'Enter a name');
        const ps = Object.values(room.players);
        if (ps.length >= MAXP) return fail(res, 409, 'full', 'That room is full');
        if (ps.some(p => nk(p.n) === nk(name))) return fail(res, 409, 'nametaken', 'Someone in the room already has that name');
        await savePlayer(code, pid, { i: Math.max(-1, ...ps.map(p => p.i)) + 1, n: name, sub: 0, at: Date.now() });
        return res.status(200).json({ ok: true });
      }
      if (!me) return fail(res, 403, 'notin', 'You are not in this room');
      if (b.type === 'rleave') {
        if (meta.status === 'lobby') { if (meta.host === pid) await R('DEL', 'hnb:room:' + code); else await R('HDEL', 'hnb:room:' + code, 'p:' + pid); }
        return res.status(200).json({ ok: true });
      }
      if (b.type === 'rstart') {
        if (meta.host !== pid) return fail(res, 403, 'nothost', 'Only the host can start');
        if (meta.status !== 'lobby') return res.status(200).json({ ok: true });
        if (Object.keys(room.players).length < 2) return fail(res, 409, 'few', 'Wait for at least one more player');
        meta.status = 'play'; meta.round = 1; meta.at = Date.now(); await saveMeta(code, meta);
        return res.status(200).json({ ok: true });
      }
      if (b.type === 'rturn') {
        if (meta.status !== 'play') return fail(res, 409, 'notplay', 'The game is not running');
        if (num(b.round, 0, 10000) !== meta.round) return fail(res, 409, 'oldround', 'That round is over');
        if ((me.sub || 0) >= meta.round) return res.status(200).json({ ok: true, already: true });
        const snap = cleanSnap(b.snap); if (!snap) return fail(res, 400, 'bad', 'Bad board');
        me.sub = meta.round; me.snap = snap; me.fin = !!b.fin; me.ref = num(b.ref, 0, 3); me.at = Date.now();
        me.applied = Array.isArray(b.applied) ? b.applied.slice(0, 50).map(r => num(r, 0, 10000)) : (me.applied || []);
        await savePlayer(code, pid, me);
        for (const k of (Array.isArray(b.claims) ? b.claims : [])) { const kk = num(k, 0, 2); await R('HSETNX', 'hnb:room:' + code, 'c' + kk, meta.round); }
        await tryAdvance(code);
        return res.status(200).json({ ok: true });
      }
      if (b.type === 'rskip') {
        if (meta.host !== pid) return fail(res, 403, 'nothost', 'Only the host can skip players');
        if (meta.status !== 'play') return fail(res, 409, 'notplay', 'The game is not running');
        const entry = Object.entries(room.players).find(([, p]) => p.i === num(b.target, 0, 99));
        if (!entry) return fail(res, 404, 'notfound', 'No such player');
        const [tpid, tp] = entry;
        if ((tp.sub || 0) < meta.round) { tp.sub = meta.round; tp.skips = [...(tp.skips || []), meta.round]; await savePlayer(code, tpid, tp); }
        await tryAdvance(code);
        return res.status(200).json({ ok: true });
      }
      if (b.type === 'rsync') {
        me.applied = Array.isArray(b.applied) ? b.applied.slice(0, 50).map(r => num(r, 0, 10000)) : (me.applied || []);
        if (typeof b.ref === 'number') me.ref = num(b.ref, 0, 3);
        await savePlayer(code, pid, me);
        return res.status(200).json({ ok: true });
      }
      return fail(res, 400, 'bad', 'Unknown request');
    }
    if (b.type === 'arename') {
      const sec = process.env.HNB_ADMIN;
      if (!sec || typeof b.key !== 'string' || b.key !== sec) return fail(res, 403, 'nope', 'Not allowed');
      const to = String(b.to || '').trim().slice(0, 16), from = String(b.from || '');
      if (!nk(to) || !from) return fail(res, 400, 'bad', 'Bad names');
      const list = (await R('LRANGE', 'hnb:games', 0, 999)) || [];
      const idx = list.findIndex(v => { const g = parse(v); return g && g.id === b.id; });
      if (idx < 0) return fail(res, 404, 'notfound', 'No such game');
      const g = parse(list[idx]); let n = 0;
      g.ps.forEach(pl => { if (pl.n === from) { pl.n = to; n++; } });
      g.w = (g.w || []).map(x => (x === from ? to : x));
      await R('LSET', 'hnb:games', idx, JSON.stringify(g));
      return res.status(200).json({ ok: true, renamed: n });
    }
    if (b.type === 'game') {
      const g = cleanGame(b.g); if (!g) return fail(res, 400, 'bad', 'Bad game');
      if (await R('SADD', 'hnb:gids', g.id)) { await R('LPUSH', 'hnb:games', JSON.stringify(g)); await R('LTRIM', 'hnb:games', 0, 999); }
      return res.status(200).json({ ok: true });
    }
    if (b.type === 'dstart') {
      const date = String(b.date || ''), name = String(b.name || '').trim().slice(0, 16), k = nk(name);
      if (!okDate(date) || !k) return fail(res, 400, 'bad', 'Bad date or name');
      const set = await R('HSETNX', 'hnb:d:' + date, k, JSON.stringify({ n: name, status: 'playing', at: Date.now() }));
      if (!set) return fail(res, 409, 'taken', 'That name has already played today');
      await R('EXPIRE', 'hnb:d:' + date, HALF);
      return res.status(200).json({ ok: true });
    }
    if (b.type === 'dfinish') {
      const date = String(b.date || ''), rec = cleanRec(b.rec);
      if (!okDate(date) || !rec) return fail(res, 400, 'bad', 'Bad date or score');
      rec.mode = 'daily';
      const k = nk(rec.n), cur = parse(await R('HGET', 'hnb:d:' + date, k));
      if (!cur) return fail(res, 409, 'nostart', 'This name did not start today\'s game');
      if (cur.status === 'done') return fail(res, 409, 'done', 'Score already posted');
      await R('HSET', 'hnb:d:' + date, k, JSON.stringify({ n: rec.n, status: 'done', at: Date.now(), t: rec.t, rec }));
      return res.status(200).json({ ok: true });
    }
    if (b.type === 'cnew') {
      const ch = b.ch || {}, pl = cleanPl(ch.pl), results = Array.isArray(ch.results) ? ch.results.slice(0, 4).map(cleanRec).filter(Boolean) : [];
      if (!pl || !results.length) return fail(res, 400, 'bad', 'Bad challenge');
      const meta = { seed: num(ch.seed, 0, 4294967295), pl, from: String(ch.from || 'A friend').slice(0, 40), d: Date.now() };
      let id = null;
      for (let i = 0; i < 6 && !id; i++) { const t = genId(); if (await R('SET', 'hnb:c:' + t, JSON.stringify(meta), 'NX', 'EX', YEAR)) id = t; }
      if (!id) return fail(res, 500, 'error', 'Could not make a code');
      for (const r of results) { r.mode = 'challenge'; await R('HSET', 'hnb:cr:' + id, nk(r.n), JSON.stringify(r)); }
      await R('EXPIRE', 'hnb:cr:' + id, YEAR);
      return res.status(200).json({ ok: true, id });
    }
    if (b.type === 'cres') {
      const id = String(b.id || '').toUpperCase(), rec = cleanRec(b.rec);
      if (!okId(id) || !rec) return fail(res, 400, 'bad', 'Bad challenge result');
      if (!(await R('EXISTS', 'hnb:c:' + id))) return fail(res, 404, 'notfound', 'No such challenge');
      rec.mode = 'challenge';
      if (!(await R('HSETNX', 'hnb:cr:' + id, nk(rec.n), JSON.stringify(rec)))) return fail(res, 409, 'taken', 'That name already has a score');
      await R('EXPIRE', 'hnb:cr:' + id, YEAR);
      return res.status(200).json({ ok: true });
    }
    return fail(res, 400, 'bad', 'Unknown request');
  } catch (e) {
    return fail(res, 500, 'error', 'Server error');
  }
};
