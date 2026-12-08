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
