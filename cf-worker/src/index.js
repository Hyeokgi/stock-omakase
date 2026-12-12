// 웹앱 화면(정적 파일)을 내보내고 /api 요청을 GAS 로 넘기는 Cloudflare Worker — 직전 응답을 먼저 주고 뒤에서 새로 받는다
export default {
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    // 🆕 2026-12-12 금요일 후보의 다음 거래일 시가 — GAS 를 거치지 않고 네이버 일봉에서 직접 계산한다.
    if (url.pathname === '/api/next-open') {
      return handleNextOpen(url, ctx);
    }
    // 🆕 2026-12-12 리포트 탭 — 최근 리포트 종목의 '다음 거래일 시가 → 최근가' 수익률(네이버 일봉).
    if (url.pathname === '/api/pick-perf') {
      return handlePickPerf(url, ctx);
    }
    // 🆕 2026-12-12 점검 — 지금 Worker 가 받는 GAS 응답에 어떤 칸이 있는지 보여 준다(비밀값은 앞뒤 몇 글자만).
    if (url.pathname === '/api/diag') {
      return handleDiag(env);
    }
    // /api 로 오는 요청만 GAS로 전달 (데이터), 그 외에는 화면(정적 파일) 서빙
    if (url.pathname === '/api' || url.pathname.startsWith('/api/')) {
      return handleApi(url, env, ctx);
    }
    return htmlNoCache(await env.ASSETS.fetch(request));
  },

  // 🆕 2026-10-29 [예열] 평일 장중 · 저녁(KST 08~20시) 5분마다 기본 /api 를 한 번 받아 둔다.
  //    GAS 는 한동안 안 쓰면 첫 호출이 느리다(콜드 스타트). 예열로 GAS 를 깨워 두고 이 지역 캐시도 채운다.
  //    (Cloudflare 캐시는 데이터센터별이라 예열이 도는 곳과 사용자가 붙는 곳이 다를 수 있다 — GAS 를 깨우는 효과가 주목적)
  async scheduled(event, env, ctx) {
    if (!env.GAS_URL) return;
    ctx.waitUntil(refresh(env.GAS_URL, cacheKeyFor(env.GAS_URL), caches.default).catch(() => {}));
  }
}

// 🆕 2026-12-12 화면(HTML)은 브라우저가 저장해 두고 쓰지 말고 매번 서버에 바뀌었는지 묻게 한다(no-cache = 저장은 하되 재확인).
//    휴대폰에서 새로 배포한 화면 대신 예전 화면이 남는 일을 줄인다. 그림 · 아이콘 등 다른 파일은 건드리지 않는다.
export function htmlNoCache(resp) {
  if (!/text\/html/i.test(resp.headers.get('Content-Type') || '')) return resp;
  const r = new Response(resp.body, resp);
  r.headers.set('Cache-Control', 'no-cache');
  return r;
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
// 🔧 2026-12-12 저장된 사본이 하나도 없을 때(처음 · GAS 주소를 바꾼 직후)는 화면이 어차피 기다리고 있으니 55초까지 기다린다.
//    GAS 자체 캐시(60초)가 비어 있을 때 첫 호출이 32.6초 걸린 실측이 있다(PC 확인). 25초에서 끊으면 502 만 남고
//    새 주소의 첫 사본이 생기지 않는다. 뒤에서 받는 갱신은 waitUntil 30초 한도 때문에 위 25초를 그대로 쓴다.
const FIRST_FETCH_TIMEOUT_MS = 55000;
// 🔧 2026-12-12 화면은 브라우저 캐시를 깨려고 매 요청에 `_ts=시각` 을 붙인다. 이것까지 캐시 열쇠에 넣으면
//    요청마다 열쇠가 달라 20초 캐시도 '직전 사본 먼저' 도 한 번도 맞지 않고 매번 GAS 를 기다렸다.
//    GAS 로 넘기는 주소와 캐시 열쇠에서 뺀다(GAS 는 이 값을 쓰지 않는다).
const CACHE_BUST_PARAMS = ['_ts'];

// 🔧 2026-12-12 GAS 를 부를 때마다 주소에 고유값을 붙인다. 글자가 똑같은 주소(기본 /api)만 예전 응답(reportHistory
//    추가 전)이 계속 돌아왔고, 뒤에 값을 붙인 주소는 새 응답이었다(PC Chrome 실측). 캐시 열쇠에는 넣지 않는다.
function bustUrl(target) {
  return `${target}${target.includes('?') ? '&' : '?'}_cb=${Date.now()}`;
}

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
    return forClient(await refresh(target, key, cache, FIRST_FETCH_TIMEOUT_MS), 0);
  } catch (e) {
    const timedOut = e.name === 'AbortError';
    return new Response(JSON.stringify({ error: String(e), timedOut }), { status: 502 });
  }
}

// GAS 를 한 번 불러 정상 응답(200 · JSON · error 칸 없음)만 캐시에 넣는다. 반환은 받은 그대로.
async function refresh(target, key, cache, timeoutMs = TIMEOUT_MS) {
  const controller = new AbortController();
  const timeoutId = setTimeout(() => controller.abort(), timeoutMs);
  let resp, body;
  try {
    resp = await fetch(bustUrl(target), { signal: controller.signal, cf: { cacheTtl: 0, cacheEverything: false } });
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

// 🆕 2026-12-12 [점검] 화면이 받는 /api 에 reportHistory 가 없는데 PC 에서 부른 GAS 배포 응답에는 있었다.
//    Worker 안에서 무엇을 받는지 직접 보려고 만든다. 기본 /api 와 같은 GAS 주소 · 같은 캐시 열쇠를 쓴다.
//    ① 지금 캐시에 든 사본의 나이 · 칸 목록 ② GAS 를 지금 새로 불러 받은 칸 목록 · 걸린 시간을 돌려준다.
//    새로 받은 응답이 정상이면 캐시도 그것으로 바꾼다(화면이 다음 요청부터 새 자료를 받는다).
//    GAS 주소는 배포 ID 의 앞 8 · 뒤 6 글자만 보인다.
export function maskGasUrl(gasUrl) {
  const m = /\/s\/([^/]+)\//.exec(gasUrl || '');
  if (!m) return gasUrl ? '(형식이 다른 주소)' : '(없음)';
  const id = m[1];
  return id.length > 16 ? `${id.slice(0, 8)}…${id.slice(-6)}` : '(짧은 ID)';
}

export function describeBody(text) {
  try {
    const v = JSON.parse(text);
    if (v === null || typeof v !== 'object' || Array.isArray(v)) return { json: true, keys: [], note: '객체가 아님' };
    const keys = Object.keys(v);
    const rh = v.reportHistory;
    return {
      json: true, keys,
      hasReportHistory: Array.isArray(rh),
      reportHistoryCount: Array.isArray(rh) ? rh.length : null,
      error: 'error' in v ? String(v.error).slice(0, 200) : undefined,
    };
  } catch {
    return { json: false, head: String(text).slice(0, 200) };
  }
}

async function handleDiag(env) {
  const gasUrl = env.GAS_URL;
  const out = { gas: maskGasUrl(gasUrl), at: new Date().toISOString() };
  if (!gasUrl) return diagJson(out);
  const key = cacheKeyFor(gasUrl);
  const cache = caches.default;
  const hit = await cache.match(key);
  if (hit) {
    out.cached = {
      ageSec: Math.round((Date.now() - Number(hit.headers.get('X-Fetched-At') || 0)) / 1000),
      ...describeBody(await hit.text()),
    };
  } else {
    out.cached = null;
  }
  const t0 = Date.now();
  try {
    const resp = await refresh(gasUrl, key, cache, FIRST_FETCH_TIMEOUT_MS);
    const text = await resp.text();
    out.live = { status: resp.status, ms: Date.now() - t0, bytes: text.length, savedToCache: resp.ok && isGoodBody(text), ...describeBody(text) };
  } catch (e) {
    out.live = { ms: Date.now() - t0, failed: String(e), timedOut: e.name === 'AbortError' };
  }
  return diagJson(out);
}

function diagJson(obj) {
  return new Response(JSON.stringify(obj, null, 2), {
    headers: { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' }
  });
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
// 🆕 2026-12-12 금요일 관측 — 지난 금요일 후보의 '금요일 20:00 가격(네이버 일봉 종가) → 다음 거래일 시가' 변화.
//    일봉 종가는 NXT 를 포함한 마지막 체결(20:00 무렵)이다. 15:30 KRX 종가로 바꿔 봤지만(PR #42·#43) Worker 에서
//    KRX 종가를 거의 읽지 못해 사용자 2026-12-12 "이전으로 돌리고 20시 기준이라고 명시" → 20:00 기준으로 되돌림.
//    사용자 2026-12-12 "이 종목들의 그 다음주 월요일 시가와 차이를 보여주면 좋겟어" → 판정일 전 비열람 약속을 풀고
//    "지금 바로 보여 줘". 시트(🌙금요일관측)에는 월요일 값이 없어서, Worker 가 네이버 일봉(fchart, 수정주가)을 읽는다.
//    같은 계열의 금요일 종가와 다음 봉 시가로 % 를 내므로 수정주가 조정이 있어도 비율은 맞다.
//    요청: /api/next-open?q=005930:2026-12-04,000660:2026-11-27   (코드:금요일, 최대 40개)
//    응답: { items: [{ code, date, status: 'ok'|'wait'|'nofri'|'error', friClose, nextDate, nextOpen, pct }] }
//      ok    — 다음 거래일 시가가 있다(월요일이 휴장이면 그다음 거래일)
//      wait  — 다음 거래일 봉이 아직 없다(월요일 09:00 전 등)
//      nofri — 일봉에 그 금요일 봉이 없다(거래정지 등)
//      error — 일봉을 못 읽었다
const NEXT_OPEN_MAX = 40;
const NEXT_OPEN_DONE_SEC = 12 * 3600;  // 모두 ok 면 값이 더 바뀌지 않는다
const NEXT_OPEN_WAIT_SEC = 5 * 60;     // 대기 · 오류가 섞이면 5분 뒤 다시 읽는다
const FCHART_TIMEOUT_MS = 8000;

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

export function nextOpenFromBars(bars, date) {
  const i = bars.findIndex(b => b.date === date);
  if (i < 0 || !(bars[i].close > 0)) return { status: 'nofri' };
  const fri = bars[i], nx = bars[i + 1];
  if (!nx || !(nx.open > 0)) return { status: 'wait', friClose: fri.close };
  return { status: 'ok', friClose: fri.close, nextDate: nx.date, nextOpen: nx.open,
           pct: Math.round((nx.open / fri.close - 1) * 10000) / 100 };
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

  const keyUrl = `https://next-open.cache/v1?q=${items.map(x => `${x.code}:${x.date}`).sort().join(',')}`;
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
  const barsByCode = new Map();
  await Promise.all([...byCode].map(async ([code, count]) => {
    try { barsByCode.set(code, await fetchDailyBars(code, count)); }
    catch (e) { barsByCode.set(code, null); }
  }));

  const out = items.map(it => {
    const bars = barsByCode.get(it.code);
    return { code: it.code, date: it.date, ...(bars ? nextOpenFromBars(bars, it.date) : { status: 'error' }) };
  });
  const allDone = out.every(x => x.status === 'ok' || x.status === 'nofri');
  const resp = json({ items: out }, allDone ? NEXT_OPEN_DONE_SEC : NEXT_OPEN_WAIT_SEC);
  if (!out.every(x => x.status === 'error')) ctx.waitUntil(cache.put(key, resp.clone()).catch(() => {}));
  return forClient(resp, 0);
}

// ─────────────────────────────────────────────────────────────────────────────
// 🆕 2026-12-12 리포트 탭 — 최근 리포트 종목(단기 · 장기)의 성과.
//    사용자 2026-12-12 "리포트탭에도 최근 단기, 장기 종목의 성과를 확인할 수 있게 띄워줘".
//    종목 목록(발행일 · 채널 · 종목)은 GAS reportHistory 키(시트 '백테스트_로그' 의 리포트TOP2 행)가 준다.
//    수익률은 백테스트_로그와 같은 진입 규약 — 발행일 다음 거래일 시가 — 을 기준으로, 최근 일봉 종가(장중엔 현재가)까지.
//    요청: /api/pick-perf?q=005930:2026-12-08:5,000660:2026-12-01:60   (코드:발행일[:보유 거래일], 최대 40개)
//    응답: { items: [{ code, date, h, status: 'ok'|'wait'|'nodate'|'error', entryDate, entryOpen, lastDate, last, days, pct, done }] }
//      ok     — 다음 거래일 시가가 있다. days 는 진입일부터 끝 봉까지 거래일 수(진입일 당일 = 1)
//               🔧 2026-12-12 보유 거래일 h 를 주면 백테스트_로그의 종목T+h 와 같은 끝값에서 끊는다
//               (발행일 T 기준 T+h 종가 = 진입일 포함 h번째 봉). 아직 h 봉이 안 됐으면 최근 봉까지 · done:false.
//               사용자 2026-12-12 "단기리포트인데 10일이 넘은걸 보는건 중기이상으로 봐야하지 않을까?" → 단기 5 · 장기 60.
//      wait   — 발행일 다음 거래일 봉이 아직 없다(발행 당일 · 다음 날 09:00 전)
//      nodate — 받은 일봉이 발행일까지 거슬러 가지 않는다
//      error  — 일봉을 못 읽었다
const PICK_PERF_MAX = 40;
const PICK_PERF_CACHE_SEC = 5 * 60;    // 최근가가 계속 바뀌므로 5분

export function pickPerfFromBars(bars, date, h = 0) {
  if (!bars.length || bars[0].date > date) return { status: 'nodate' };
  const i = bars.findIndex(b => b.date > date && b.open > 0);
  if (i < 0) return { status: 'wait' };
  const done = h > 0 && bars.length - i >= h;
  const entry = bars[i], last = done ? bars[i + h - 1] : bars[bars.length - 1];
  if (!(last.close > 0)) return { status: 'error' };
  return { status: 'ok', entryDate: entry.date, entryOpen: entry.open, lastDate: last.date, last: last.close,
           days: done ? h : bars.length - i, pct: Math.round((last.close / entry.open - 1) * 10000) / 100,
           ...(h > 0 ? { done } : {}) };
}

// '코드:발행일[:보유 거래일]' 목록. 보유 거래일은 1~250, 없으면 0(최근 봉까지).
export function parsePickPerfQuery(q) {
  const out = [], seen = new Set();
  for (const part of String(q || '').split(',')) {
    const m = /^([0-9A-Z]{6}):(\d{4}-\d{2}-\d{2})(?::(\d{1,3}))?$/.exec(part.trim());
    if (!m) continue;
    const h = m[3] ? Number(m[3]) : 0;
    if (h > 250) continue;
    const k = `${m[1]}:${m[2]}:${h}`;
    if (seen.has(k)) continue;
    seen.add(k);
    out.push({ code: m[1], date: m[2], h });
    if (out.length >= PICK_PERF_MAX) break;
  }
  return out;
}

async function handlePickPerf(url, ctx) {
  const items = parsePickPerfQuery(url.searchParams.get('q'));
  if (!items.length) return new Response(JSON.stringify({ items: [] }), { headers: { 'Content-Type': 'application/json', 'Cache-Control': 'no-store' } });

  const key = new Request(`https://pick-perf.cache/v2?q=${items.map(x => `${x.code}:${x.date}:${x.h}`).sort().join(',')}`, { method: 'GET' });
  const cache = caches.default;
  const hit = await cache.match(key);
  if (hit) {
    const age = (Date.now() - Number(hit.headers.get('X-Fetched-At') || 0)) / 1000;
    if (age <= PICK_PERF_CACHE_SEC) return forClient(hit, age);
  }

  const today = Date.now();
  const byCode = new Map();
  for (const it of items) {
    const days = Math.max(0, (today - Date.parse(it.date + 'T00:00:00+09:00')) / 86400000);
    byCode.set(it.code, Math.max(byCode.get(it.code) || 0, Math.min(500, Math.ceil(days * 0.75) + 10)));
  }
  const barsByCode = new Map();
  await Promise.all([...byCode].map(async ([code, count]) => {
    try { barsByCode.set(code, await fetchDailyBars(code, count)); }
    catch (e) { barsByCode.set(code, null); }
  }));

  const out = items.map(it => {
    const bars = barsByCode.get(it.code);
    return { code: it.code, date: it.date, ...(it.h ? { h: it.h } : {}), ...(bars ? pickPerfFromBars(bars, it.date, it.h) : { status: 'error' }) };
  });
  const resp = new Response(JSON.stringify({ items: out }), {
    headers: { 'Content-Type': 'application/json', 'Cache-Control': `public, max-age=${PICK_PERF_CACHE_SEC}`, 'X-Fetched-At': String(Date.now()) }
  });
  if (!out.every(x => x.status === 'error')) ctx.waitUntil(cache.put(key, resp.clone()).catch(() => {}));
  return forClient(resp, 0);
}
