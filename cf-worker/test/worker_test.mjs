// Worker 의 직전 사본 먼저 · 예열 동작을 가짜 GAS · 가짜 캐시로 확인하는 시험 — 실행: node cf-worker/test/worker_test.mjs
import assert from 'node:assert/strict';

const store = new Map();
globalThis.caches = { default: {
  async match(req) { const r = store.get(req.url); return r ? r.clone() : undefined; },
  async put(req, res) { store.set(req.url, res); },
}};
let calls = 0, gasBody = '{"scanner":[1]}', gasStatus = 200;
globalThis.fetch = async () => { calls++; return new Response(gasBody, { status: gasStatus }); };

const mod = await import(new URL('../src/index.js', import.meta.url));
const W = mod.default;
const env = { GAS_URL: 'https://gas.example/exec', ASSETS: { fetch: async () => new Response('html') } };
const pending = [];
const ctx = { waitUntil: p => pending.push(p) };
const get = async q => W.fetch(new Request('https://app.example/api' + q), env, ctx);
const realNow = Date.now;

// 1) 처음 — GAS 를 부르고 나이 0
let r = await get('');
assert.equal(calls, 1); assert.equal(r.headers.get('X-Data-Age'), '0'); assert.equal(r.headers.get('Cache-Control'), 'no-store');
assert.equal(await r.text(), '{"scanner":[1]}');

// 2) 20초 안 — GAS 를 다시 안 부른다
r = await get('');
assert.equal(calls, 1);

// 3) 5분 뒤 — 직전 사본을 바로 주고(나이 약 300초) 뒤에서 새로 받는다
Date.now = () => realNow() + 300_000;
gasBody = '{"scanner":[2]}';
r = await get('');
assert.equal(await r.text(), '{"scanner":[1]}');
assert.ok(Number(r.headers.get('X-Data-Age')) >= 299);
await Promise.all(pending.splice(0));
assert.equal(calls, 2);
r = await get('');
assert.equal(await r.text(), '{"scanner":[2]}', '뒤에서 받은 새 자료가 다음 요청에 나간다');

// 4) GAS 가 error 칸을 주면 캐시를 바꾸지 않는다
Date.now = () => realNow() + 900_000;
gasBody = '{"error":"boom"}';
r = await get('');
await Promise.all(pending.splice(0));
r = await get('');
assert.equal(await r.text(), '{"scanner":[2]}', '오류 응답으로 정상 사본을 덮지 않는다');

// 5) 7시간 뒤 — 사본이 너무 오래됐으면 기다려서 새로 받는다
Date.now = () => realNow() + 7 * 3600_000;
gasBody = '{"scanner":[3]}';
r = await get('');
assert.equal(await r.text(), '{"scanner":[3]}'); assert.equal(r.headers.get('X-Data-Age'), '0');

// 6) 처음인데 GAS 가 500 — 그대로 실패를 알린다(캐시 안 함)
store.clear(); gasStatus = 500; gasBody = '{"x":1}';
r = await get('?mode=themeDetail');
assert.equal(r.status, 500);
assert.equal(store.size, 0);

// 7) 예열 — 기본 /api 를 캐시에 채운다
gasStatus = 200; gasBody = '{"scanner":[4]}';
await W.scheduled({}, env, ctx); await Promise.all(pending.splice(0));
assert.ok(store.has('https://gas.example/exec'));

// 8) 화면 요청은 그대로 정적 파일
assert.equal(await (await W.fetch(new Request('https://app.example/'), env, ctx)).text(), 'html');

// 9) 2026-12-12 — 화면은 매 요청에 _ts=시각 을 붙인다. 그래도 같은 자료로 보고 캐시가 맞아야 한다(예전엔 매번 GAS).
store.clear(); calls = 0; gasBody = '{"scanner":[5]}';
let seenTargets = [], rawTargets = [];
globalThis.fetch = async (t) => { calls++; seenTargets.push(String(t).replace(/[?&]_cb=\d+$/, '')); rawTargets.push(String(t)); return new Response(gasBody, { status: 200 }); };
r = await get('?_ts=1001');
r = await get('?_ts=1002');
r = await get('?_ts=1003');
assert.equal(calls, 1, '20초 안의 _ts 만 다른 요청은 GAS 를 한 번만 부른다');
assert.equal(seenTargets[0], 'https://gas.example/exec', 'GAS 로는 _ts 를 넘기지 않는다');
assert.match(rawTargets[0], /^https:\/\/gas\.example\/exec\?_cb=\d+$/, 'GAS 주소에는 고유값을 붙인다');
assert.ok(store.has('https://gas.example/exec'), '캐시 열쇠에는 고유값을 넣지 않는다');
Date.now = () => realNow() + 7 * 3600_000 + 300_000;
gasBody = '{"scanner":[6]}';
r = await get('?_ts=2001');
assert.equal(await r.text(), '{"scanner":[5]}', '_ts 가 달라도 직전 사본을 먼저 준다');
await Promise.all(pending.splice(0));
assert.equal(calls, 2);

// 10) 다른 쿼리는 받은 글자 그대로 넘기고 그것으로 캐시를 가른다
seenTargets = [];
r = await get('?mode=themeDetail&date=2026-12-11&theme=%EB%B0%98%EB%8F%84%EC%B2%B4&_ts=3001');
assert.equal(seenTargets[0], 'https://gas.example/exec?mode=themeDetail&date=2026-12-11&theme=%EB%B0%98%EB%8F%84%EC%B2%B4');
r = await get('?_ts=3002&mode=themeDetail&date=2026-12-11&theme=%EB%B0%98%EB%8F%84%EC%B2%B4');
assert.equal(seenTargets.length, 1, '_ts 위치가 달라도 같은 캐시');
r = await get('?mode=themeDetail&date=2026-12-10&_ts=3003');
assert.equal(seenTargets.length, 2, '날짜가 다르면 다른 자료');
assert.match(rawTargets.at(-1), /date=2026-12-10&_cb=\d+$/, '쿼리가 있으면 & 로 붙인다');

// 11) GAS 가 느려도 25초까지는 기다린다(12초에서 끊던 것) — 시간제한 상수만 확인
const src = await (await import('node:fs/promises')).readFile(new URL('../src/index.js', import.meta.url), 'utf8');
assert.match(src, /const TIMEOUT_MS = 25000;/);
// 11-2) 사본이 없을 때(처음 · GAS 주소 변경 직후)는 55초까지 기다리고, 뒤에서 받는 갱신은 25초 그대로
assert.match(src, /const FIRST_FETCH_TIMEOUT_MS = 55000;/);
assert.match(src, /refresh\(target, key, cache, FIRST_FETCH_TIMEOUT_MS\)/);
assert.match(src, /ctx\.waitUntil\(refresh\(target, key, cache\)\.catch/);

// 12) 2026-12-12 금요일 후보의 다음 거래일 시가(/api/next-open) — 네이버 일봉을 가짜로
const { parseNextOpenQuery, parseFchartBars, nextOpenFromBars } = mod;
assert.deepEqual(parseNextOpenQuery('005930:2026-12-04,bad,0001A0:2026-11-27,005930:2026-12-04,12345:2026-12-04'),
  [{ code: '005930', date: '2026-12-04' }, { code: '0001A0', date: '2026-11-27' }], '형식이 틀리거나 겹치는 것은 버린다');
const bars = parseFchartBars('<chartdata><item data="20261127|9000|9500|8900|9400|100" />'
  + '<item data="20261204|10000|12500|9800|12260|500" /><item data="20261207|12800|13000|11900|12000|300" />'
  + '<item data="20261211|11000|11500|10500|11200|200" /></chartdata>');
assert.equal(bars.length, 4);
assert.deepEqual(nextOpenFromBars(bars, '2026-12-04'),
  { status: 'ok', friClose: 12260, nextDate: '2026-12-07', nextOpen: 12800, pct: 4.4 }, '금 종가 12,260 → 월 시가 12,800 = +4.4%');
assert.equal(nextOpenFromBars(bars, '2026-12-11').status, 'wait', '다음 거래일 봉이 아직 없으면 대기');
assert.equal(nextOpenFromBars(bars, '2026-11-20').status, 'nofri', '금요일 봉이 없으면 nofri');
// 월요일 휴장 — 다음 봉(화요일) 시가를 쓴다
const holiday = parseFchartBars('<item data="20261224|100|110|90|100|1" /><item data="20261229|95|99|90|97|1" />');
assert.equal(nextOpenFromBars(holiday, '2026-12-24').nextDate, '2026-12-29');

Date.now = realNow;
store.clear();
let fchartCalls = [];
globalThis.fetch = async (t) => {
  const u = String(t); fchartCalls.push(u);
  if (u.includes('symbol=999999')) return new Response('down', { status: 503 });
  if (u.includes('symbol=005930')) return new Response('<item data="20261204|10000|12500|9800|12260|500" /><item data="20261207|12800|13000|11900|12000|300" /><item data="20261211|11000|11500|10500|11200|200" />');
  return new Response('<item data="20261204|500|520|490|500|1" />');
};
const getNO = async q => W.fetch(new Request('https://app.example/api/next-open?q=' + encodeURIComponent(q)), env, ctx);
r = await getNO('005930:2026-12-04,005930:2026-12-11,000660:2026-12-04,999999:2026-12-04');
let j = await r.json();
assert.equal(fchartCalls.length, 3, '종목마다 한 번만 읽는다(GAS 는 부르지 않는다)');
assert.ok(fchartCalls.every(u => u.startsWith('https://fchart.stock.naver.com/sise.nhn?symbol=')));
assert.deepEqual(j.items.map(x => x.status), ['ok', 'wait', 'wait', 'error']);
assert.equal(j.items[0].pct, 4.4);
assert.equal(r.headers.get('Cache-Control'), 'no-store');
await Promise.all(pending.splice(0));
// 대기가 섞인 응답은 5분 캐시 — 1분 뒤엔 캐시, 6분 뒤엔 다시 읽는다
Date.now = () => realNow() + 60_000;
await getNO('005930:2026-12-04,005930:2026-12-11,000660:2026-12-04,999999:2026-12-04');
assert.equal(fchartCalls.length, 3, '5분 안에는 다시 읽지 않는다');
Date.now = () => realNow() + 6 * 60_000;
await getNO('999999:2026-12-04,000660:2026-12-04,005930:2026-12-11,005930:2026-12-04');
assert.equal(fchartCalls.length, 6, '5분이 지나면 다시 읽는다(순서가 달라도 같은 열쇠)');
await Promise.all(pending.splice(0));
// 모두 끝난 묶음은 12시간 캐시
fchartCalls = [];
await getNO('005930:2026-12-04'); await Promise.all(pending.splice(0));
Date.now = () => realNow() + 6 * 3600_000;
await getNO('005930:2026-12-04');
assert.equal(fchartCalls.length, 1, '값이 다 나온 묶음은 오래 캐시');
// 빈 요청
j = await (await getNO('')).json();
assert.deepEqual(j, { items: [] });

// 🆕 2026-12-12 화면(HTML)은 no-cache 로 내보내 휴대폰이 예전 화면을 붙들지 않게 한다. 다른 파일은 그대로.
{
  const htmlEnv = { ...env, ASSETS: { fetch: async () => new Response('<html>', { headers: { 'Content-Type': 'text/html; charset=utf-8', 'ETag': '"abc"' } }) } };
  let a = await W.fetch(new Request('https://app.example/'), htmlEnv, ctx);
  assert.equal(a.headers.get('Cache-Control'), 'no-cache');
  assert.equal(a.headers.get('ETag'), '"abc"', 'ETag 는 그대로 둔다(새 버전 확인에 쓴다)');
  assert.equal(await a.text(), '<html>');
  const pngEnv = { ...env, ASSETS: { fetch: async () => new Response('x', { headers: { 'Content-Type': 'image/png', 'Cache-Control': 'public, max-age=3600' } }) } };
  a = await W.fetch(new Request('https://app.example/icon.png'), pngEnv, ctx);
  assert.equal(a.headers.get('Cache-Control'), 'public, max-age=3600');
}

// 🆕 2026-12-12 리포트 종목 성과(/api/pick-perf) — 발행일 다음 거래일 시가 → 최근 봉 종가
{
  const { pickPerfFromBars } = mod;
  const pb = parseFchartBars('<item data="20261204|100|110|90|100|1" /><item data="20261207|120|130|110|125|1" />'
    + '<item data="20261208|126|140|120|138|1" /><item data="20261211|130|150|129|150|1" />');
  assert.deepEqual(pickPerfFromBars(pb, '2026-12-04'),
    { status: 'ok', entryDate: '2026-12-07', entryOpen: 120, lastDate: '2026-12-11', last: 150, days: 3, pct: 25 },
    '12/4 발행 → 12/7 시가 120 에서 최근 종가 150 = +25%, 3거래일');
  assert.equal(pickPerfFromBars(pb, '2026-12-11').status, 'wait', '발행 당일은 다음 날 시가를 기다린다');
  assert.equal(pickPerfFromBars(pb, '2026-12-05').entryDate, '2026-12-07', '발행일 봉이 없어도 그다음 거래일 시가');
  assert.equal(pickPerfFromBars(pb, '2026-11-20').status, 'nodate', '받은 일봉이 발행일까지 안 가면 nodate');
  assert.equal(pickPerfFromBars([], '2026-12-04').status, 'nodate');
  const down = parseFchartBars('<item data="20261208|100|100|100|100|1" /><item data="20261209|200|200|150|150|1" />');
  assert.equal(pickPerfFromBars(down, '2026-12-08').pct, -25, '하락도 음수로');

  // 🔧 2026-12-12 보유 거래일에서 끊기 — 백테스트_로그 종목T+h 와 같은 끝값(진입일 포함 h번째 봉의 종가)
  assert.deepEqual(pickPerfFromBars(pb, '2026-12-04', 2),
    { status: 'ok', entryDate: '2026-12-07', entryOpen: 120, lastDate: '2026-12-08', last: 138, days: 2, pct: 15, done: true },
    'T=12/4 → T+1 시가 120, T+2 종가 138(12/8) = +15%, 그 뒤 12/11 값은 쓰지 않는다');
  assert.deepEqual(pickPerfFromBars(pb, '2026-12-04', 3).done, true, '딱 h 봉이면 확정');
  const prog = pickPerfFromBars(pb, '2026-12-04', 5);
  assert.equal(prog.done, false); assert.equal(prog.days, 3); assert.equal(prog.lastDate, '2026-12-11', '덜 찼으면 최근 봉까지');
  assert.equal('done' in pickPerfFromBars(pb, '2026-12-04'), false, 'h 가 없으면 예전과 같다');
  assert.deepEqual(mod.parsePickPerfQuery('005930:2026-12-04:5,005930:2026-12-04:60,005930:2026-12-04,000660:2026-12-01:999,bad'),
    [{ code: '005930', date: '2026-12-04', h: 5 }, { code: '005930', date: '2026-12-04', h: 60 }, { code: '005930', date: '2026-12-04', h: 0 }]);

  Date.now = realNow;
  store.clear();
  let calls2 = [];
  globalThis.fetch = async (t) => {
    const u = String(t); calls2.push(u);
    if (u.includes('symbol=999999')) return new Response('down', { status: 503 });
    return new Response('<item data="20261204|100|110|90|100|1" /><item data="20261207|120|130|110|125|1" /><item data="20261211|130|150|129|150|1" />');
  };
  const getPP = async q => W.fetch(new Request('https://app.example/api/pick-perf?q=' + encodeURIComponent(q)), env, ctx);
  let rr = await getPP('005930:2026-12-04,005930:2026-12-11,999999:2026-12-04');
  let jj = await rr.json();
  assert.equal(calls2.length, 2, '종목마다 한 번만 읽고 GAS 는 부르지 않는다');
  assert.deepEqual(jj.items.map(x => x.status), ['ok', 'wait', 'error']);
  assert.equal(jj.items[0].pct, 25);
  assert.equal(rr.headers.get('Cache-Control'), 'no-store');
  await Promise.all(pending.splice(0));
  Date.now = () => realNow() + 60_000;
  await getPP('999999:2026-12-04,005930:2026-12-11,005930:2026-12-04');
  assert.equal(calls2.length, 2, '5분 안에는 캐시(순서가 달라도 같은 열쇠)');
  Date.now = () => realNow() + 6 * 60_000;
  await getPP('005930:2026-12-04,005930:2026-12-11,999999:2026-12-04');
  assert.equal(calls2.length, 4, '5분이 지나면 최근가를 다시 읽는다');
  await Promise.all(pending.splice(0));
  jj = await (await getPP('005930:2026-12-04:2,005930:2026-12-04:5')).json();
  assert.deepEqual(jj.items.map(x => [x.h, x.done, x.lastDate, x.pct]), [[2, true, '2026-12-11', 25], [5, false, '2026-12-11', 25]],
    '같은 종목 · 날짜라도 보유 거래일이 다르면 따로 계산');
  await Promise.all(pending.splice(0));
  assert.deepEqual(await (await getPP('')).json(), { items: [] });
}

Date.now = realNow;
console.log('worker ok');

// 🆕 2026-12-12 점검(/api/diag) — 캐시 사본과 새로 받은 GAS 응답의 칸 목록 · reportHistory 유무, 주소는 일부만
{
  assert.equal(mod.maskGasUrl('https://script.google.com/macros/s/AKfycbxPMM5ICpH5ibmCbSUXdFNemoQgxiSAoYiE-Yln/exec'), 'AKfycbxP…iE-Yln');
  assert.equal(mod.maskGasUrl(''), '(없음)');
  assert.deepEqual(mod.describeBody('{"a":1,"reportHistory":[1,2]}'), { json: true, keys: ['a', 'reportHistory'], hasReportHistory: true, reportHistoryCount: 2, error: undefined });
  assert.equal(mod.describeBody('<html>login</html>').json, false);
  store.clear();
  globalThis.fetch = async () => { calls++; return new Response(gasBody, { status: gasStatus }); };
  const dEnv = { GAS_URL: 'https://script.google.com/macros/s/AKfycbxPMM5ICpH5ibmCbSUXdFNemoQgxiSAoYiE-Yln/exec', ASSETS: env.ASSETS };
  gasStatus = 200; gasBody = '{"scanner":[1]}';
  await W.fetch(new Request('https://app.example/api'), dEnv, ctx);           // 옛 사본(reportHistory 없음)
  gasBody = '{"scanner":[1],"reportHistory":[{"code":"005930"}]}';
  const before = calls;
  const d = await (await W.fetch(new Request('https://app.example/api/diag'), dEnv, ctx)).json();
  assert.equal(calls, before + 1, '점검은 GAS 를 한 번 새로 부른다');
  assert.equal(d.gas, 'AKfycbxP…iE-Yln');
  assert.equal(d.cached.hasReportHistory, false);
  assert.equal(d.live.hasReportHistory, true); assert.equal(d.live.reportHistoryCount, 1); assert.equal(d.live.savedToCache, true);
  assert.ok(!JSON.stringify(d).includes('AKfycbxPMM5ICpH5'), '배포 ID 전체를 내보내지 않는다');
  const r2 = await W.fetch(new Request('https://app.example/api'), dEnv, ctx);
  assert.ok((await r2.text()).includes('reportHistory'), '점검 뒤 /api 는 새 사본을 준다');
}
console.log('diag ok');
