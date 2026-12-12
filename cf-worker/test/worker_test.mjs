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
let seenTargets = [];
globalThis.fetch = async (t) => { calls++; seenTargets.push(String(t)); return new Response(gasBody, { status: 200 }); };
r = await get('?_ts=1001');
r = await get('?_ts=1002');
r = await get('?_ts=1003');
assert.equal(calls, 1, '20초 안의 _ts 만 다른 요청은 GAS 를 한 번만 부른다');
assert.equal(seenTargets[0], 'https://gas.example/exec', 'GAS 로는 _ts 를 넘기지 않는다');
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

// 11) GAS 가 느려도 25초까지는 기다린다(12초에서 끊던 것) — 시간제한 상수만 확인
const src = await (await import('node:fs/promises')).readFile(new URL('../src/index.js', import.meta.url), 'utf8');
assert.match(src, /const TIMEOUT_MS = 25000;/);

// 12) 2026-12-12 금요일 후보의 다음 거래일 시가(/api/next-open) — 기준은 금요일 15:30 KRX 종가
const { parseNextOpenQuery, parseFchartBars, parseKrxTrend, parseFrgnHtml, nextOpenFromBars } = mod;
assert.deepEqual(parseNextOpenQuery('005930:2026-12-04,bad,0001A0:2026-11-27,005930:2026-12-04,12345:2026-12-04'),
  [{ code: '005930', date: '2026-12-04' }, { code: '0001A0', date: '2026-11-27' }], '형식이 틀리거나 겹치는 것은 버린다');
assert.deepEqual(parseKrxTrend([{ bizdate: '20261204', closePrice: '5,900' }, { bizdate: 'x', closePrice: '1' }, { bizdate: '20261203', closePrice: 0 }]),
  [{ date: '2026-12-04', close: 5900 }], 'KRX 종가는 쉼표를 떼고, 틀린 줄은 버린다');
// 한컴위드 12/4 실측 — 15:30 종가 5,900 · 일봉 종가(20:00 무렵 NXT 마지막) 5,670 · 월 시가 5,840
const hk = parseFchartBars('<item data="20261204|5600|6000|5500|5670|1" /><item data="20261207|5840|5900|5700|5800|1" />');
assert.deepEqual(nextOpenFromBars(hk, '2026-12-04', 5900),
  { status: 'ok', friClose: 5900, nextDate: '2026-12-07', nextOpen: 5840, pct: -1.02 }, '15:30 종가 기준 −1.0% (일봉 종가 기준이면 +3.0%)');
const bars = parseFchartBars('<chartdata><item data="20261127|9000|9500|8900|9400|100" />'
  + '<item data="20261204|10000|12500|9800|12260|500" /><item data="20261207|12800|13000|11900|12000|300" />'
  + '<item data="20261211|11000|11500|10500|11200|200" /></chartdata>');
assert.equal(bars.length, 4);
assert.equal(nextOpenFromBars(bars, '2026-12-04', 12300).pct, 4.07);
assert.equal(nextOpenFromBars(bars, '2026-12-11', 11300).status, 'wait', '다음 거래일 봉이 아직 없으면 대기');
assert.equal(nextOpenFromBars(bars, '2026-11-20', 9000).status, 'nofri', '금요일 봉이 없으면 nofri');
assert.equal(nextOpenFromBars(bars, '2026-12-04', undefined).status, 'nofri', 'KRX 종가가 없으면 다른 값으로 대신하지 않는다');
assert.equal(nextOpenFromBars(bars, '2026-12-04', 24520).status, 'adjusted', '일봉과 KRX 종가가 30% 넘게 다르면 % 를 내지 않는다');
// 월요일 휴장 — 다음 봉(화요일) 시가를 쓴다
const holiday = parseFchartBars('<item data="20261224|100|110|90|100|1" /><item data="20261229|95|99|90|97|1" />');
assert.equal(nextOpenFromBars(holiday, '2026-12-24', 100).nextDate, '2026-12-29');

Date.now = realNow;
store.clear();
let fchartCalls = [], trendCalls = [];
const trendRows = { '005930': [['20261211', '11,300'], ['20261210', '11,000'], ['20261204', '12,300']],
                    '000660': [['20261204', '500']] };
globalThis.fetch = async (t) => {
  const u = String(t);
  if (u.startsWith('https://stock.naver.com/api/domestic/detail/')) {
    trendCalls.push(u);
    const code = /detail\/(\w+)\/trend/.exec(u)[1];
    if (!u.includes('tradeType=KRX')) return new Response('[]');
    if (code === '777777') return new Response('err', { status: 500 });
    const start = Number(/startIdx=(\d+)/.exec(u)[1]);
    return new Response(JSON.stringify(start ? [] : (trendRows[code] || []).map(([bizdate, closePrice]) => ({ bizdate, closePrice }))));
  }
  if (u.startsWith('https://finance.naver.com/') || u.startsWith('https://m.stock.naver.com/')) return new Response('nope', { status: 403 });
  fchartCalls.push(u);
  if (u.includes('symbol=999999')) return new Response('down', { status: 503 });
  if (u.includes('symbol=005930') || u.includes('symbol=777777')) return new Response('<item data="20261204|10000|12500|9800|12260|500" /><item data="20261207|12800|13000|11900|12000|300" /><item data="20261211|11000|11500|10500|11200|200" />');
  return new Response('<item data="20261204|500|520|490|500|1" />');
};
const getNO = async q => W.fetch(new Request('https://app.example/api/next-open?q=' + encodeURIComponent(q)), env, ctx);
r = await getNO('005930:2026-12-04,005930:2026-12-11,000660:2026-12-04,999999:2026-12-04,777777:2026-12-04');
let j = await r.json();
assert.equal(fchartCalls.length, 4, '종목마다 일봉 한 번(GAS 는 부르지 않는다)');
assert.ok(fchartCalls.every(u => u.startsWith('https://fchart.stock.naver.com/sise.nhn?symbol=')));
assert.ok(trendCalls.every(u => u.includes('tradeType=KRX')), 'KRX 정규장 자료만 읽는다');
assert.deepEqual(j.items.map(x => x.status), ['ok', 'wait', 'wait', 'error', 'error'], 'KRX 종가를 못 읽으면 error');
assert.equal(j.items[0].pct, 4.07, '12,300(15:30) → 12,800');
assert.equal(j.items[0].friClose, 12300);
assert.equal(r.headers.get('Cache-Control'), 'no-store');
await Promise.all(pending.splice(0));
// 대기가 섞인 응답은 5분 캐시 — 1분 뒤엔 캐시, 6분 뒤엔 다시 읽는다
Date.now = () => realNow() + 60_000;
await getNO('005930:2026-12-04,005930:2026-12-11,000660:2026-12-04,999999:2026-12-04,777777:2026-12-04');
assert.equal(fchartCalls.length, 4, '5분 안에는 다시 읽지 않는다');
Date.now = () => realNow() + 6 * 60_000;
await getNO('777777:2026-12-04,999999:2026-12-04,000660:2026-12-04,005930:2026-12-11,005930:2026-12-04');
assert.equal(fchartCalls.length, 8, '5분이 지나면 다시 읽는다(순서가 달라도 같은 열쇠)');
await Promise.all(pending.splice(0));
// 모두 끝난 묶음은 12시간 캐시
fchartCalls = [];
await getNO('005930:2026-12-04'); await Promise.all(pending.splice(0));
Date.now = () => realNow() + 6 * 3600_000;
await getNO('005930:2026-12-04');
assert.equal(fchartCalls.length, 1, '값이 다 나온 묶음은 오래 캐시');
// 예전 기준(v1) 캐시 열쇠는 쓰지 않는다
const srcNow = await (await import('node:fs/promises')).readFile(new URL('../src/index.js', import.meta.url), 'utf8');
assert.match(srcNow, /next-open\.cache\/v3\?q=/);
// 빈 요청
j = await (await getNO('')).json();
assert.deepEqual(j, { items: [] });

// 13) 2026-12-12 배포 뒤 모든 줄 '–' — Worker 에서 KRX 수급 JSON 이 막히면 frgn.naver 표 → 모바일 순서로 읽는다
const FRGN = (rows) => '<table class="type2"><tr><th>날짜</th></tr>' + rows.map(([d, c]) =>
  `<tr onMouseOver="x"><td class="tc"><span class="tah p10 gray03">${d}</span></td>`
  + `<td class="num"><span class="tah p11">${c}</span></td><td class="num"><img src="x"><span class="tah p11 nv01">50</span></td>`
  + `<td class="num"><span class="tah p11 nv01">-0.84%</span></td><td class="num"><span class="tah p11">123,456</span></td>`
  + `<td class="num"><span class="tah p11 red01">+1,000</span></td><td class="num"><span class="tah p11 nv01">-2,000</span></td>`
  + `<td class="num"><span class="tah p11">1,234</span></td><td class="num"><span class="tah p11">3.21%</span></td></tr>`).join('')
  + '<tr><td colspan="9">&nbsp;</td></tr></table>';
assert.deepEqual(parseFrgnHtml(FRGN([['2026.12.04', '5,900'], ['2026.12.03', '6,010']])),
  [{ date: '2026-12-04', close: 5900 }, { date: '2026-12-03', close: 6010 }], 'frgn 표의 날짜 · 종가');
Date.now = realNow; store.clear();
let seen = [];
globalThis.fetch = async (t) => {
  const u = String(t); seen.push(u);
  if (u.startsWith('https://stock.naver.com/')) return new Response('blocked', { status: 403 });
  if (u.startsWith('https://finance.naver.com/item/frgn.naver?code=123456')) {
    const page = Number(/page=(\d+)/.exec(u)[1]);
    return new Response(page === 1 ? FRGN([['2026.12.11', '6,100'], ['2026.12.04', '5,900']]) : '<table></table>');
  }
  if (u.startsWith('https://finance.naver.com/')) return new Response('nope', { status: 403 });
  if (u.startsWith('https://m.stock.naver.com/')) return new Response('nope', { status: 403 });
  return new Response('<item data="20261204|5600|6000|5500|5670|1" /><item data="20261207|5840|5900|5700|5800|1" />');
};
j = await (await getNO('123456:2026-12-04,654321:2026-12-04')).json();
assert.equal(j.items[0].status, 'ok'); assert.equal(j.items[0].pct, -1.02); assert.equal(j.items[0].src, 'frgn', 'KRX JSON 이 막히면 frgn 표로');
assert.equal(j.items[1].status, 'error');
assert.match(j.items[1].krxError, /trend: HTTP 403 .* frgn: HTTP 403 .* mobile: HTTP 403/, '세 원천이 모두 막히면 이유를 남긴다');
assert.ok(!seen.some(u => u.includes('frgn.naver?code=123456&page=2')), '필요한 금요일이 나오면 쪽 넘김을 멈춘다');

Date.now = realNow;
console.log('worker ok');
