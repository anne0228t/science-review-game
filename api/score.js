// 모둠 점수판 서버 (버셀 함수). 모둠명과 점수만 다루고 3시간 뒤 자동으로 지워집니다.
// 버셀 프로젝트에 Upstash Redis를 연결하면 아래 환경 변수가 자동으로 들어옵니다.
const URL_ = process.env.KV_REST_API_URL || process.env.UPSTASH_REDIS_REST_URL;
const TOKEN = process.env.KV_REST_API_TOKEN || process.env.UPSTASH_REDIS_REST_TOKEN;

async function redis(commands) {
  const r = await fetch(URL_ + '/pipeline', {
    method: 'POST',
    headers: { Authorization: 'Bearer ' + TOKEN, 'Content-Type': 'application/json' },
    body: JSON.stringify(commands),
  });
  if (!r.ok) throw new Error('redis ' + r.status);
  const out = await r.json();
  const bad = out.find((x) => x.error);
  if (bad) throw new Error(bad.error);
  return out.map((x) => x.result);
}
const num = (v, max) => Math.max(0, Math.min(max, Math.floor(Number(v) || 0)));

module.exports = async (req, res) => {
  res.setHeader('Cache-Control', 'no-store');
  if (!URL_ || !TOKEN) return res.status(503).json({ error: '저장소가 연결되지 않았습니다' });
  const src = req.method === 'POST' ? req.body || {} : req.query;
  const u = String(src.u || ''), c = String(src.c || '');
  if (!/^u[1-9]$/.test(u) || !/^[0-9A-Za-z가-힣-]{1,10}$/.test(c)) return res.status(400).json({ error: '잘못된 요청' });
  const key = `sg:${u}:${c}`;
  try {
    if (req.method === 'POST') {
      const id = String(src.id || ''), n = String(src.n || '').trim().slice(0, 12);
      if (!/^[a-z0-9]{4,12}$/.test(id) || !n) return res.status(400).json({ error: '잘못된 요청' });
      const [size, known] = await redis([['HLEN', key], ['HEXISTS', key, id]]);
      if (!known && size >= 40) return res.status(429).json({ error: '모둠이 너무 많습니다' });
      const team = { id, n, s: num(src.s, 700), r: num(src.r, 6), d: !!src.d };
      await redis([['HSET', key, id, JSON.stringify(team)], ['EXPIRE', key, 10800]]);
    } else if (req.method !== 'GET') return res.status(405).end();
    const [flat] = await redis([['HGETALL', key]]);
    const teams = (flat || []).filter((_, i) => i % 2).map((x) => JSON.parse(x));
    return res.status(200).json({ teams });
  } catch (e) {
    console.error(e);
    return res.status(502).json({ error: '점수판 저장소 오류' });
  }
};
