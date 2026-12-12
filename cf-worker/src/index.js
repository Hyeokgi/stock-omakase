// 웹앱 화면(정적 파일)을 내보내고 /api 요청을 GAS 로 넘기는 Cloudflare Worker — 직전 응답을 먼저 주고 뒤에서 새로 받는다
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    // 🆕 2026-12-12 금요일 후보의 다음 거래일 시가 — GAS 를 거치지 않고 네이버 일봉에서 직접 계산한다.
    if (url.pathname === '/api/next-open') {
      return handleNextOpen(url, ctx);
    }
    // /api 로 오는 요청만 GAS로 전달 (데이터), 그 외에는 화면(정적 파일) 서빙
    if (url.pathname === '/api' || url.pathname.startsWith('/api/')) {
      return handleApi(url, env, ctx);
    }
    return env.ASSETS.fetch(request);
  },

  // 🆕 2026-10-29 [예열] 평일 장중 · 저녁(KST 08~20시) 5분마다 기본 /api 를 한 번 받아 둔다.
  //    GAS 는 한동안 안 쓰면 첫 호출이 느리다(콜드 스타트). 예열로 GAS 를 깨워 두고 이 지역 캐시도 채운다.
  //    (Cloudflare 캐시는 데이터센터별이라 예열이 도는 곳과 사용자가 붙는 곳이 다를 수 있다 — GAS 를 깨우는 효과가 주목적)
  async scheduled(event, env, ctx) {
    if (!env.GAS_URL) return;
    ctx.waitUntil(refresh(env.GAS_URL, cacheKeyFor(env.GAS_URL), caches.default).catch(() => {}));
  }
}

// [짧은 캐시] 20초 이내 재요청(재시도/연속 새로고침/여러 사용자)은 GAS를 다시 안 타고 바로 응답
//    자동 갱신 주기(3분)보다 훨씬 짧아서 데이터 신선도에는 영향 없음
const FRESH_SEC = 20;
// 🆕 2026-10-29 [직전 사본 먼저] 20초가 지났어도 6시간 안의 마지막 정상 응답이 있으면 GAS 를 기다리지 않고 그것부터 준다.
//    동시에 뒤에서 GAS 를 새로 불러 캐시를 바꿔 둔다. 응답 머리글 X-Data-Age(초)로 자료 나이를 알려 화면이 표시 · 재요청한다.
const STALE_SEC = 6 * 3600;
// [시간제한] GAS가 비정상적으로 오래 걸리면 무한정 기다리지 않고 실패 처리
// 🔧 2026-12-12 12초 → 25초. 시트가 커지고 예열 cron 을 뺀 뒤(10/30) GAS 첫 호출이 12초를 넘기면
//    매번 502 → 화면 재시도 3회 모두 실패 → '연동 실패(이전 데이터 유지)' 로 갱신이 멈췄다.
//    뒤에서 받는 갱신(waitUntil)은 응답 뒤 30초까지 살아 있으므로 그 안에 끝나도록 25초로 둔다.
const TIMEOUT_MS = 25000;
// 🔧 2026-12-12 화면은 브라우저 캐시를 깨려고 매 요청에 `_ts=시각` 을 붙인다. 이것까지 캐시 열쇠에 넣으면
//    요청마다 열쇠가 달라 20초 캐시도 '직전 사본 먼저' 도 한 번도 맞지 않고 매번 GAS 를 기다렸다.
//    GAS 로 넘기는 주소와 캐시 열쇠에서 뺀다(GAS 는 이 값을 쓰지 않는다).
const CACHE_BUST_PARAMS = ['_ts'];

function cacheKeyFor(target) {
  return new Request(target, { method: 'GET' });
}

// 나머지 쿼리는 받은 글자 그대로 넘긴다(다시 인코딩하지 않는다).
function gasTarget(gasUrl, url) {
  const kept = url.search.replace(/^\?/, '').split('&')
    .filter(part => part && !CACHE_BUST_PARAMS.includes(part.split('=')[0]));
  return kept.length ? `${gasUrl}?${kept.join('&')}` : gasUrl;
}

async function handleApi(url, env, ctx) {
  const gasUrl = env.GAS_URL; // Cloudflare 대시보드에서 Secret으로 등록 (코드에 직접 쓰지 않음)

  if (!gasUrl) {
    return new Response(JSON.stringify({ error: "GAS_URL이 설정되지 않았습니다." }), { status: 500 });
  }

  const target = gasTarget(gasUrl, url); // ?mode=themeDetail&date=... 등 쿼리 전달(캐시 깨기용 _ts 는 뺀다)
  const key = cacheKeyFor(target);
  const cache = caches.default;
  const hit = await cache.match(key);
  const age = hit ? (Date.now() - Number(hit.headers.get('X-Fetched-At') || 0)) / 1000 : Infinity;

  if (hit && age <= FRESH_SEC) return forClient(hit, age);
  if (hit && age <= STALE_SEC) {
    ctx.waitUntil(refresh(target, key, cache).catch(() => {}));
    return forClient(hit, age);
  }
  try {
    return forClient(await refresh(target, key, cache), 0);
  } catch (e) {
    const timedOut = e.name === 'AbortError';
    return new Response(JSON.stringify({ error: String(e), timedOut }), { status: 502 });
  }
}

// GAS 를 한 번 불러 정상 응답(200 · JSON · error 칸 없음)만 캐시에 넣는다. 반환은 받은 그대로.
async function refresh(target, key, cache) {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), TIMEOUT_MS);
  let resp, body;
  try {
    resp = await fetch(target, { signal: controller.signal, cf: { cacheTtl: 0, cacheEverything: false } });
    body = await resp.text();
  } finally {
    clearTimeout(timeoutId);
  }
  const out = new Response(body, {
    status: resp.status,
    headers: {
      'Content-Type': 'application/json',
      'Cache-Control': `public, max-age=${STALE_SEC}`,
      'X-Fetched-At': String(Date.now())
    }
  });
  if (resp.ok && isGoodBody(body)) {
    await cache.put(key, out.clone());
  }
  return out;
}

function isGoodBody(body) {
  try {
    const v = JSON.parse(body);
    return v !== null && typeof v === 'object' && !('error' in v);
  } catch {
    return false;
  }
}

// 브라우저에는 저장하지 말라고 하고(화면이 따로 캐시를 깬다) 자료 나이를 붙여 준다.
function forClient(resp, ageSec) {
  const r = new Response(resp.body, resp);
  r.headers.set('Cache-Control', 'no-store');
  r.headers.set('X-Data-Age', String(Math.max(0, Math.round(ageSec))));
  r.headers.set('Access-Control-Expose-Headers', 'X-Data-Age');
  return r;
}

// ─────────────────────────────────────────────────────────────────────────────
// 🆕 2026-12-12 금요일 관측 — 지난 금요일 후보의 '금요일 KRX 종가 → 다음 거래일 KRX 시가' 변화.
//    사용자 2026-12-12 "이 종목들의 그 다음주 월요일 시가와 차이를 보여주면 좋겟어" → 판정일 전 비열람 약속을 풀고
//    "지금 바로 보여 줘". 시트(🌙금요일관측)에는 월요일 값이 없어서, Worker 가 네이버 일봉(fchart, 수정주가)을 읽는다.
// 🔧 2026-12-12 오후 — 기준을 금요일 15:30 KRX 정규장 종가로 바꿨다. 네이버 일봉의 '종가' 는 NXT 를 합친 마지막 체결
//    (20:00 무렵 값)이라 15:30 종가와 다르다(한컴위드 12/4 — 15:30 5,900 · 일봉 종가 5,670 · 월 시가 5,840 → +3.0% 로 잘못
//    보였고 15:30 기준은 −1.0%). 15:30 종가는 네이버 수급 화면 자료(tradeType=KRX, omakase.py 가 쓰는 경로)의 closePrice 를
//    쓰고, 다음 거래일 시가는 그대로 일봉 시가를 쓴다. KRX 종가를 못 읽으면 다른 값으로 대신하지 않고 error 로 둔다.
//    요청: /api/next-open?q=005930:2026-12-04,000660:2026-11-27   (코드:금요일, 최대 40개)
//    응답: { items: [{ code, date, status: 'ok'|'wait'|'nofri'|'error', friClose, nextDate, nextOpen, pct }] }
//      ok    — 다음 거래일 시가가 있다(월요일이 휴장이면 그다음 거래일)
//      wait  — 다음 거래일 봉이 아직 없다(월요일 09:00 전 등)
//      nofri — 그 금요일의 KRX 종가나 일봉이 없다(거래정지 등)
//      error — 일봉이나 KRX 종가를 못 읽었다
//      adjusted — 일봉 종가와 KRX 종가가 30% 넘게 달라 수정주가 조정으로 보인다(비율을 믿을 수 없어 % 를 내지 않는다)
const NEXT_OPEN_MAX = 40;
const NEXT_OPEN_DONE_SEC = 12 * 3600;  // 모두 ok 면 값이 더 바뀌지 않는다
const NEXT_OPEN_WAIT_SEC = 5 * 60;     // 대기 · 오류가 섞이면 5분 뒤 다시 읽는다
const FCHART_TIMEOUT_MS = 8000;
const KRX_TREND_PAGE = 20;             // 수급 화면 자료는 한 번에 20일씩 넘긴다(omakase.py 와 같은 크기)
const KRX_TREND_MAX_PAGES = 5;         // 최대 100거래일 — 화면이 묻는 금요일(최근 12주)을 덮는다

export function parseNextOpenQuery(q) {
  const out = [], seen = new Set();
  for (const part of String(q || '').split(',')) {
    const m = /^([0-9A-Z]{6}):(\d{4}-\d{2}-\d{2})$/.exec(part.trim());
    if (!m || seen.has(part.trim())) continue;
    seen.add(part.trim());
    out.push({ code: m[1], date: m[2] });
    if (out.length >= NEXT_OPEN_MAX) break;
  }
  return out;
}

// fchart XML → [{date:'YYYY-MM-DD', open, close}] (날짜순). 형식: <item data="20261204|시|고|저|종|거래량" />
export function parseFchartBars(xml) {
  const bars = [];
  for (const m of String(xml || '').matchAll(/data="([^"]*)"/g)) {
    const p = m[1].split('|');
    if (p.length < 5 || !/^\d{8}$/.test(p[0])) continue;
    const open = Number(p[1]), close = Number(p[4]);
    bars.push({ date: `${p[0].slice(0, 4)}-${p[0].slice(4, 6)}-${p[0].slice(6, 8)}`, open, close });
  }
  return bars.sort((a, b) => (a.date < b.date ? -1 : a.date > b.date ? 1 : 0));
}

// 수급 화면 자료(tradeType=KRX) 한 쪽 → [{date, close}]. bizdate 'YYYYMMDD', closePrice 는 '5,900' 같은 글자일 수 있다.
export function parseKrxTrend(list) {
  if (!Array.isArray(list)) return [];
  const out = [];
  for (const x of list) {
    const bd = String((x && x.bizdate) || '');
    const close = Number(String((x && x.closePrice) ?? '').replace(/[,+\s]/g, ''));
    if (!/^\d{8}$/.test(bd) || !(close > 0)) continue;
    out.push({ date: `${bd.slice(0, 4)}-${bd.slice(4, 6)}-${bd.slice(6, 8)}`, close });
  }
  return out;
}

// krxClose = 그 금요일 15:30 KRX 종가. 다음 거래일 시가는 일봉에서 금요일 다음 봉의 시가.
export function nextOpenFromBars(bars, date, krxClose) {
  const i = bars.findIndex(b => b.date === date);
  if (i < 0 || !(krxClose > 0)) return { status: 'nofri' };
  const fri = bars[i], nx = bars[i + 1];
  if (fri.close > 0 && Math.abs(fri.close / krxClose - 1) > 0.3) return { status: 'adjusted', friClose: krxClose };
  if (!nx || !(nx.open > 0)) return { status: 'wait', friClose: krxClose };
  return { status: 'ok', friClose: krxClose, nextDate: nx.date, nextOpen: nx.open,
           pct: Math.round((nx.open / krxClose - 1) * 10000) / 100 };
}

// 구 PC 화면 frgn.naver(외국인·기관 표) HTML → [{date, close}]. 첫 칸 'YYYY.MM.DD', 둘째 칸 종가.
//    omakase.py 가 1순위로 쓰는 표이고, KRX 수급 JSON 과 값이 같다(2026-08-26 실측). 숫자·날짜만 읽으므로 EUC-KR 해독이 필요 없다.
export function parseFrgnHtml(html) {
  const out = [];
  for (const tr of String(html || '').split(/<tr[\s>]/i).slice(1)) {
    const tds = [...tr.split(/<\/tr>/i)[0].matchAll(/<td[^>]*>([\s\S]*?)<\/td>/gi)]
      .map(m => m[1].replace(/<[^>]*>/g, '').replace(/&nbsp;/g, ' ').trim());
    if (tds.length < 7 || !/^\d{4}\.\d{2}\.\d{2}$/.test(tds[0])) continue;
    const close = Number(tds[1].replace(/[,\s]/g, ''));
    if (close > 0) out.push({ date: tds[0].replace(/\./g, '-'), close });
  }
  return out;
}

const NAVER_HEADERS = { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
                        'Accept': 'application/json, text/plain, */*', 'Referer': 'https://stock.naver.com/' };

async function timedFetch(u, headers) {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), FCHART_TIMEOUT_MS);
  try {
    const resp = await fetch(u, { signal: controller.signal, headers });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    return await resp.text();
  } finally {
    clearTimeout(timeoutId);
  }
}

// 15:30 KRX 종가 원천 — 위에서부터 차례로 시도한다(셋 다 KRX 정규장 종가, 20:00 값으로 대신하지 않는다).
// 🔧 2026-12-12 오후 배포 뒤 화면에 값이 안 나왔다 — Worker 에서 ① 이 읽히지 않은 것으로 보여 ②·③ 을 덧붙이고
//    응답에 어느 원천을 썼는지(src)와 실패 이유(krxError)를 남긴다.
export const KRX_SOURCES = [
  { name: 'trend', url: (code, page) => `https://stock.naver.com/api/domestic/detail/${code}/trend?tradeType=KRX`
      + `&startIdx=${page * KRX_TREND_PAGE}&pageSize=${KRX_TREND_PAGE}`,
    parse: text => parseKrxTrend(JSON.parse(text)) },
  { name: 'frgn', url: (code, page) => `https://finance.naver.com/item/frgn.naver?code=${code}&page=${page + 1}`,
    parse: parseFrgnHtml, headers: { 'User-Agent': NAVER_HEADERS['User-Agent'], 'Referer': 'https://finance.naver.com/' } },
  { name: 'mobile', url: (code, page) => page ? null : `https://m.stock.naver.com/api/stock/${code}/trend`,
    parse: text => parseKrxTrend(JSON.parse(text)) },
];

// 금요일들의 15:30 KRX 종가. 가장 오래된 날짜가 나올 때까지 쪽을 넘긴다. 원천 하나가 필요한 날짜를 덮으면 거기서 멈춘다.
async function fetchKrxCloses(code, oldest) {
  const errors = [];
  for (const srcDef of KRX_SOURCES) {
    const closes = new Map();
    try {
      for (let page = 0; page < KRX_TREND_MAX_PAGES; page++) {
        const u = srcDef.url(code, page);
        if (!u) break;
        const list = srcDef.parse(await timedFetch(u, srcDef.headers || NAVER_HEADERS));
        if (!list.length) break;
        const before = closes.size;
        list.forEach(r => closes.set(r.date, r.close));
        if (closes.size === before || list.some(r => r.date <= oldest)) break;
      }
      if (!closes.size) throw new Error('0개');
      return { closes, src: srcDef.name };
    } catch (e) {
      errors.push(`${srcDef.name}: ${String(e && e.message || e).slice(0, 60)}`);
    }
  }
  throw new Error(errors.join(' / '));
}

async function fetchDailyBars(code, count) {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), FCHART_TIMEOUT_MS);
  try {
    const resp = await fetch(`https://fchart.stock.naver.com/sise.nhn?symbol=${code}&timeframe=day&count=${count}&requestType=0`,
      { signal: controller.signal, headers: { 'User-Agent': 'Mozilla/5.0' } });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const bars = parseFchartBars(await resp.text());
    if (!bars.length) throw new Error('봉 0개');
    return bars;
  } finally {
    clearTimeout(timeoutId);
  }
}

async function handleNextOpen(url, ctx) {
  const items = parseNextOpenQuery(url.searchParams.get('q'));
  const json = (obj, maxAge) => new Response(JSON.stringify(obj), {
    headers: { 'Content-Type': 'application/json', 'Cache-Control': `public, max-age=${maxAge}`, 'X-Fetched-At': String(Date.now()) }
  });
  if (!items.length) return new Response(JSON.stringify({ items: [] }), { headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' } });

  // v2 — 기준을 15:30 KRX 종가로 바꾼 뒤(2026-12-12 오후) 예전 기준(일봉 종가) 캐시를 쓰지 않는다.
  const keyUrl = `https://next-open.cache/v3?q=${items.map(x => `${x.code}:${x.date}`).sort().join(',')}`;
  const key = new Request(keyUrl, { method: 'GET' });
  const cache = caches.default;
  const hit = await cache.match(key);
  if (hit) {
    const maxAge = Number(/max-age=(\d+)/.exec(hit.headers.get('Cache-Control') || '')?.[1] || 0);
    const age = (Date.now() - Number(hit.headers.get('X-Fetched-At') || 0)) / 1000;
    if (age <= maxAge) return forClient(hit, age);
  }

  // 종목별로 한 번만 읽는다. 가장 오래된 금요일까지 덮을 만큼(달력일 × 0.75 + 여유) 받는다.
  const today = Date.now();
  const byCode = new Map();
  for (const it of items) {
    const days = Math.max(0, (today - Date.parse(it.date + 'T00:00:00+09:00')) / 86400000);
    byCode.set(it.code, Math.max(byCode.get(it.code) || 0, Math.min(500, Math.ceil(days * 0.75) + 10)));
  }
  const oldestByCode = new Map();
  for (const it of items) if (!oldestByCode.has(it.code) || it.date < oldestByCode.get(it.code)) oldestByCode.set(it.code, it.date);
  const barsByCode = new Map(), krxByCode = new Map();
  await Promise.all([...byCode].map(async ([code, count]) => {
    const [bars, krx] = await Promise.all([
      fetchDailyBars(code, count).catch(() => null),
      fetchKrxCloses(code, oldestByCode.get(code)).catch(e => ({ error: String(e && e.message || e) }))]);
    barsByCode.set(code, bars); krxByCode.set(code, krx);
  }));

  const out = items.map(it => {
    const bars = barsByCode.get(it.code), krx = krxByCode.get(it.code);
    if (!bars) return { code: it.code, date: it.date, status: 'error', barsError: true };
    if (!krx || krx.error) return { code: it.code, date: it.date, status: 'error', krxError: krx ? krx.error : 'unknown' };
    return { code: it.code, date: it.date, src: krx.src, ...nextOpenFromBars(bars, it.date, krx.closes.get(it.date)) };
  });
  const allDone = out.every(x => x.status === 'ok' || x.status === 'nofri' || x.status === 'adjusted');
  const resp = json({ items: out }, allDone ? NEXT_OPEN_DONE_SEC : NEXT_OPEN_WAIT_SEC);
  if (!out.every(x => x.status === 'error')) ctx.waitUntil(cache.put(key, resp.clone()).catch(() => {}));
  return forClient(resp, 0);
}
