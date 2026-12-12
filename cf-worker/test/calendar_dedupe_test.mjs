// 캘린더 중복 일정 정리 시험 — 실행: node cf-worker/test/calendar_dedupe_test.mjs
// index.html 의 CAL_DEDUPE_BEGIN ~ CAL_DEDUPE_END 사이 코드를 그대로 꺼내 돌린다.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const html = readFileSync(new URL('../public/index.html', import.meta.url), 'utf8');
const code = html.split('// CAL_DEDUPE_BEGIN')[1].split('// CAL_DEDUPE_END')[0];
const { dedupeCalEvents, calSameEvent } = new Function(code + '\nreturn { dedupeCalEvents, calSameEvent };')();
const titles = evs => dedupeCalEvents(evs.map(t => typeof t === 'string' ? { title: t, brief: null } : t)).map(e => e.title);

// 1) 2026-12-12 시트 '주요일정' 에서 캘린더에 실제로 겹쳐 보이던 것들 — 하나만, 정보가 많은 쪽
assert.deepEqual(titles(['미국혈액학회(ASH) 개최', '미국 혈액학회(ASH) 연례회의 (~15일)', '미국 혈액학회(ASH, ~15일)']),
  ['미국 혈액학회(ASH) 연례회의 (~15일)']);
assert.deepEqual(titles(['G20 정상회의', 'G20 정상회의 (~15일)']), ['G20 정상회의 (~15일)']);
assert.deepEqual(titles(['유럽중앙은행(ECB) 통화정책회의 (~17일)', '마이크론 실적 발표', 'ECB 통화정책회의(~17일)']),
  ['유럽중앙은행(ECB) 통화정책회의 (~17일)', '마이크론 실적 발표']);
assert.deepEqual(titles(['통합 대한항공\' 출범', '영국중앙은행(BOE) 통화정책회의', '일본중앙은행(BOJ) 금융정책위원회 (~18일)',
  'EU 정상회의 (~18일)', 'BOE 통화정책회의', 'BOJ 금융정책위원회(~18일)', '액센츄어 실적 발표']),
  ['통합 대한항공\' 출범', '영국중앙은행(BOE) 통화정책회의', '일본중앙은행(BOJ) 금융정책위원회 (~18일)', 'EU 정상회의 (~18일)', '액센츄어 실적 발표']);
assert.deepEqual(titles(['미국 선물·옵션 동시만기일', '미국 선물옵션 동시만기일', '미국 12월 미시간대 소비자심리지수 및 기대인플레이션 확정치 발표']).length, 2);
assert.deepEqual(titles(['한국·미국 증시 휴장 (크리스마스)', '한국, 미국, 홍콩 증시 휴장 (크리스마스)', '대만 증시 휴장 (헌법기념일)']),
  ['한국, 미국, 홍콩 증시 휴장 (크리스마스)', '대만 증시 휴장 (헌법기념일)']);
assert.deepEqual(titles(['메타 커넥트 2026 (시작)', '메타 커넥트 2026(~24일)']), ['메타 커넥트 2026(~24일)']);

// 2) 같은 뉴스 제목이 여러 번 — 하나만
assert.equal(titles(Array(9).fill("1000원 벽' 못 넘긴 뉴인텍 등 5곳…첫 '동전주 상장폐지' 수순")).length, 1);

// 3) 다른 일정은 그대로 — 나라·숫자가 다르거나, 짧은 일정이 긴 기사 제목 안에 들어 있을 뿐인 경우
assert.equal(calSameEvent('미국 11월 생산자물가지수(PPI) 발표', '한국 11월 생산자물가지수(PPI) 발표'), false);
assert.equal(calSameEvent('미국 11월 생산자물가지수(PPI) 발표', '미국 12월 생산자물가지수(PPI) 발표'), false);
assert.equal(calSameEvent('한국, 일본 증시 휴장 (연말 휴장일)', '미국 채권시장, 홍콩 증시 조기폐장'), false);
assert.equal(calSameEvent('미국 3분기 GDP 확정치(3차) 발표', '미국 11월 개인소비지출(PCE) 물가지수 발표'), false);
assert.deepEqual(titles(['FOMC(~28일)', '원·달러 환율, 월말 네고에 하락 압력…FOMC 앞두고 1320원대 보합 [김혜란의 FX]']).length, 2);

// 4) 요약(🧠)이 있는 쪽을 남긴다 — 제목이 더 짧아도
assert.deepEqual(dedupeCalEvents([{ title: 'ECB 통화정책회의(~17일)', brief: '[핵심] ...' }, { title: '유럽중앙은행(ECB) 통화정책회의 (~17일)', brief: null }]),
  [{ title: 'ECB 통화정책회의(~17일)', brief: '[핵심] ...' }]);

// 5) 빈 값·이상한 값에 죽지 않는다
assert.deepEqual(dedupeCalEvents(undefined), []);
assert.deepEqual(dedupeCalEvents([null, { title: '' }, { title: 'CES 2027 개최(~9일)', brief: null }]).map(e => e.title), ['CES 2027 개최(~9일)']);

console.log('calendar_dedupe_test ok');
