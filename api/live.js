// 동부소방서 산불작전도 — 실시간 공유 API (Vercel 서버 함수 + Upstash Redis)
// GET  /api/live?room=R&v=N[&p=viewerId]  → {v, s?, n}
// POST {op:'create'}                      → {room, key}
// POST {op:'put', room, key, state}       → {v, n}
const URL_ = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const TOK = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;
const TTL = 2 * 24 * 3600;            // 방 유지 2일
const PRES = 45;                      // 접속자 집계 창(초)

async function redis(cmds) {
  const r = await fetch(URL_ + '/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + TOK, 'Content-Type': 'application/json' },
    body: JSON.stringify(cmds),
  });
  if (!r.ok) throw new Error('저장소 오류 ' + r.status);
  const out = await r.json();
  return out.map(x => { if (x.error) throw new Error(x.error); return x.result; });
}
const rnd = (n, set) => { let s = ''; const b = new Uint8Array(n); crypto.getRandomValues(b); for (const x of b) s += set[x % set.length]; return s; };
const ROOM_SET = 'abcdefghjkmnpqrstuvwxyz23456789';
const okRoom = r => typeof r === 'string' && /^[a-z0-9]{4,12}$/.test(r);

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!URL_ || !TOK) return res.status(503).json({ error: '서버 저장소(Upstash Redis)가 연결되지 않았습니다' });
  try {
    if (req.method === 'GET') {
      const room = req.query.room, v = Number(req.query.v), p = req.query.p;
      if (!okRoom(room)) return res.status(400).json({ error: 'room 형식 오류' });
      const k = 'live:' + room, now = Math.floor(Date.now() / 1000);
      const cmds = [['MGET', k + ':v', k + ':s']];
      if (req.query.c) cmds.push(['ZREMRANGEBYSCORE', k + ':p', 0, now - PRES], ['ZCARD', k + ':p']);
      if (p && /^[a-z0-9]{4,12}$/.test(p)) cmds.push(['ZADD', k + ':p', now, p], ['ZREMRANGEBYSCORE', k + ':p', 0, now - PRES], ['EXPIRE', k + ':p', TTL]);
      const out = await redis(cmds);
      const [ver, s] = out[0];
      if (ver === null) return res.status(404).json({ error: '없는 방이거나 공유가 끝났습니다 (room)' });
      const nv = Number(ver);
      const n = req.query.c ? out[2] : undefined;
      return res.status(200).json(nv === v ? { v: nv, n } : { v: nv, s, n });
    }
    if (req.method === 'POST') {
      const b = typeof req.body === 'string' ? JSON.parse(req.body || '{}') : (req.body || {});
      if (b.op === 'create') {
        const room = rnd(6, ROOM_SET), key = rnd(24, ROOM_SET + 'ABCDEFGHJKLMNPQRSTUVWXYZ');
        const k = 'live:' + room;
        await redis([['SET', k + ':key', key, 'EX', TTL], ['SET', k + ':v', 0, 'EX', TTL]]);
        return res.status(200).json({ room, key });
      }
      if (b.op === 'put') {
        if (!okRoom(b.room) || typeof b.state !== 'string') return res.status(400).json({ error: '요청 형식 오류' });
        if (b.state.length > 800000) return res.status(413).json({ error: '상태 데이터가 너무 큽니다' });
        const k = 'live:' + b.room, now = Math.floor(Date.now() / 1000);
        const [key] = await redis([['GET', k + ':key']]);
        if (!key || key !== b.key) return res.status(403).json({ error: '공유 권한이 없습니다 (key)' });
        const out = await redis([['SET', k + ':s', b.state, 'EX', TTL], ['INCR', k + ':v'], ['EXPIRE', k + ':v', TTL], ['EXPIRE', k + ':key', TTL],
          ['ZREMRANGEBYSCORE', k + ':p', 0, now - PRES], ['ZCARD', k + ':p']]);
        return res.status(200).json({ v: out[1], n: out[5] });
      }
      return res.status(400).json({ error: '알 수 없는 요청' });
    }
    res.status(405).json({ error: 'GET/POST만 가능' });
  } catch (e) {
    res.status(500).json({ error: String(e.message || e) });
  }
};
