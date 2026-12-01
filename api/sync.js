// 동부소방서 산불작전도 — 실시간 공유 API v2 (/api/sync) (지휘자 + 분대 공동 편집)
// Vercel 서버 함수 + Upstash Redis
// GET  /api/live?room=R&v=N[&p=id&w=이름][&c=1] → {v, base?, items?, who?}
// POST {op:'create'}                             → {room, key}
// POST {op:'base', room, key, base, items}       → {v}   (지휘자: 발화점·기상·예측 + 전체 항목 교체)
// POST {op:'set', room, items}                   → {v}   (모두: 바뀐 항목만, ''=삭제)
const URL_ = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const TOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const TTL = 2 * 24 * 3600, PRES = 45;

async function redis(cmds) {
  const r = await fetch(URL_ + '/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + TOK, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmds),
  });
  if (!r.ok) throw new Error('저장소 오류 ' + r.status);
  return (await r.json()).map(x => { if (x.error) throw new Error(x.error); return x.result; });
}
const rnd = (n, set) => { let s = ''; const b = new Uint8Array(n); crypto.getRandomValues(b); for (const x of b) s += set[x % set.length]; return s; };
const ROOM_SET = 'abcdefghjkmnpqrstuvwxyz23456789';
const okRoom = r => typeof r === 'string' && /^[a-z0-9]{4,12}$/.test(r);
const okItems = it => it && typeof it === 'object' && !Array.isArray(it) && Object.keys(it).length <= 600 &&
  Object.entries(it).every(([k, v]) => /^[a-z]:?[A-Za-z0-9._-]{0,40}$/.test(k) && typeof v === 'string' && v.length < 60000);
const flat = it => Object.entries(it).flat();

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!URL_ || !TOK) return res.status(503).json({ error: '서버 저장소(Upstash Redis)가 연결되지 않았습니다' });
  try {
    if (req.method === 'GET') {
      const q = req.query, room = q.room, v = Number(q.v);
      if (!okRoom(room)) return res.status(400).json({ error: 'room 형식 오류' });
      const k = 'live:' + room, now = Math.floor(Date.now() / 1000);
      const cmds = [['GET', k + ':v']];
      if (q.p && /^[a-z0-9]{4,12}$/.test(q.p)) cmds.push(['ZADD', k + ':p', now, q.p], ['HSET', k + ':w', q.p, String(q.w || '').slice(0, 40)], ['EXPIRE', k + ':p', TTL], ['EXPIRE', k + ':w', TTL]);
      let iz = -1;
      if (q.c) { cmds.push(['ZREMRANGEBYSCORE', k + ':p', 0, now - PRES]); iz = cmds.length; cmds.push(['ZRANGE', k + ':p', 0, -1]); }
      const out = await redis(cmds);
      if (out[0] === null) return res.status(404).json({ error: '없는 방이거나 공유가 끝났습니다 (room)' });
      const nv = Number(out[0]), resp = { v: nv };
      const more = [];
      if (nv !== v) more.push(['GET', k + ':base'], ['HGETALL', k + ':items']);
      const ids = iz >= 0 ? out[iz] : null;
      if (ids && ids.length) more.push(['HMGET', k + ':w', ...ids]);
      if (more.length) {
        const o2 = await redis(more);
        if (nv !== v) {
          resp.base = o2[0];
          const arr = o2[1] || [], items = {};
          for (let i = 0; i < arr.length; i += 2) items[arr[i]] = arr[i + 1];
          resp.items = items;
        }
        if (ids && ids.length) resp.who = o2[o2.length - 1].filter(x => x !== null);
      } else if (ids) resp.who = [];
      return res.status(200).json(resp);
    }
    if (req.method === 'POST') {
      const b = typeof req.body === 'string' ? JSON.parse(req.body || '{}') : (req.body || {});
      if (b.op === 'create') {
        const room = rnd(6, ROOM_SET), key = rnd(24, ROOM_SET + 'ABCDEFGHJKLMNPQRSTUVWXYZ'), k = 'live:' + room;
        await redis([['SET', k + ':key', key, 'EX', TTL], ['SET', k + ':v', 0, 'EX', TTL]]);
        return res.status(200).json({ room, key });
      }
      if (!okRoom(b.room)) return res.status(400).json({ error: 'room 형식 오류' });
      const k = 'live:' + b.room;
      if (b.op === 'base') {
        if (typeof b.base !== 'string' || b.base.length > 200000 || !okItems(b.items || {})) return res.status(400).json({ error: '요청 형식 오류' });
        const [key] = await redis([['GET', k + ':key']]);
        if (!key || key !== b.key) return res.status(403).json({ error: '지휘자 권한이 없습니다 (key)' });
        const cmds = [['SET', k + ':base', b.base, 'EX', TTL], ['DEL', k + ':items']];
        const f = flat(b.items || {});
        if (f.length) cmds.push(['HSET', k + ':items', ...f], ['EXPIRE', k + ':items', TTL]);
        cmds.push(['INCR', k + ':v'], ['EXPIRE', k + ':v', TTL], ['EXPIRE', k + ':key', TTL]);
        const out = await redis(cmds);
        return res.status(200).json({ v: out[out.length - 3] });
      }
      if (b.op === 'set') {
        if (!okItems(b.items)) return res.status(400).json({ error: '요청 형식 오류' });
        const f = flat(b.items);
        const [ver, base] = await redis([['GET', k + ':v'], ['EXISTS', k + ':base']]);
        if (ver === null) return res.status(404).json({ error: '없는 방이거나 공유가 끝났습니다 (room)' });
        if (!base) return res.status(409).json({ error: '지휘자가 아직 예측을 시작하지 않았습니다' });
        if (!f.length) return res.status(200).json({ v: Number(ver) });
        const out = await redis([['HSET', k + ':items', ...f], ['EXPIRE', k + ':items', TTL], ['INCR', k + ':v']]);
        return res.status(200).json({ v: out[2] });
      }
      return res.status(400).json({ error: '알 수 없는 요청' });
    }
    res.status(405).json({ error: 'GET/POST만 가능' });
  } catch (e) {
    res.status(500).json({ error: String(e.message || e) });
  }
};
