# -*- coding: utf-8 -*-
"""구글 시트 쓰기 — 분당 쓰기 한도(429) 대응.

🔴 2026-12-14 — 15시 리포트가 두 번 연속(15:00 정규 · 19:35 강제) 같은 오류로 죽었다.
    APIError: [429] Quota exceeded ... 'Write requests per minute per user'
    3단계가 DB_스캐너 · 주가데이터_보조 를 **종목마다 칸 하나씩** 썼다(종목당 최대 6회 쓰기 +
    종목당 2회 전체 읽기, 간격 3.5초). 같은 서비스 계정을 10분마다 도는 스캐너도 쓰므로
    분당 한도(사용자당 60회)를 넘는다. 3단계에서 한도를 다 쓰면 4단계(가상계좌)가 죽고,
    PDF · 텔레그램 · 원장 · 영수증이 전부 남지 않아 그날 판정이 FAIL 이 된다.

    그래서 두 가지를 한다.
    ① 3단계 쓰기를 모아 **시트당 batch_update 1회**로 보낸다(plan_updates).
       쓰기 직전에 시트를 한 번 다시 읽어 종목코드로 행을 찾는다 — 스캐너가 그 사이 행을
       옮겨도 엉뚱한 행에 쓰지 않는다(기존의 '매 종목 전체 다시 읽기'와 같은 목적).
    ② 한도 초과(429)만 기다렸다가 다시 시도한다(call). 429 는 서버가 **요청을 거절한** 것이라
       다시 보내도 두 번 쓰이지 않는다. 502·503 처럼 반영 여부를 모르는 오류는 재시도하지
       않는다 — append 가 두 번 들어갈 수 있다.

이 모듈은 gspread 를 import 하지 않는다. 로직만 시험할 수 있게 하려는 것이다
(hyeoks_analyst.py 는 최상단 import 가 무거워 시험이 실행하지 않는다).
"""
import time

# 분당 한도는 60초 창이다. 합계(20+40+65=125초)가 두 창을 넘도록 잡는다.
RETRY_WAITS = (20, 40, 65)


def is_quota_error(exc):
    """쓰기·읽기 한도 초과(429)인가. 그 밖의 오류는 False — 재시도하지 않는다."""
    s = str(exc)
    return "[429]" in s or "RESOURCE_EXHAUSTED" in s or "Quota exceeded" in s


def call(fn, *args, waits=RETRY_WAITS, sleep=time.sleep, label="", **kwargs):
    """fn(*args, **kwargs) 를 부르고, 429 면 waits 만큼 기다렸다가 다시 부른다.

    마지막 시도도 429 면 원래 예외를 그대로 올린다(조용히 삼키지 않는다).
    """
    for n in range(len(waits) + 1):
        try:
            return fn(*args, **kwargs)
        except Exception as e:
            if n >= len(waits) or not is_quota_error(e):
                raise
            print(f"⚠️ [시트 한도 초과 — {waits[n]}초 뒤 재시도 {n + 1}/{len(waits)}] "
                  f"{label} {type(e).__name__}")
            sleep(waits[n])


def norm_code(v):
    """시트의 종목코드 칸 → 6자리 문자열(앞 작은따옴표 · 공백 제거)."""
    return str(v).replace("'", "").strip().zfill(6)


def col_letter(col):
    """1 → A, 10 → J, 26 → Z, 27 → AA."""
    if col < 1:
        raise ValueError(f"열 번호는 1 이상이다: {col}")
    s = ""
    while col:
        col, r = divmod(col - 1, 26)
        s = chr(65 + r) + s
    return s


def plan_updates(rows, code_col, cells_by_code):
    """batch_update 에 넘길 목록을 만든다.

    rows          : worksheet.get_all_values() 결과(1행이 머리글이어도 된다)
    code_col      : 종목코드가 든 열(0부터 센다). DB_스캐너=2, 주가데이터_보조=1
    cells_by_code : {종목코드: {열번호(1부터): 값}}

    기존 update_cell 루프와 같이 **코드가 처음 일치하는 행 하나**에만 쓴다.
    시트에 없는 코드는 건너뛴다(기존 동작: real_row_idx == -1 이면 continue).
    반환: ([{'range': 'J5', 'values': [[값]]}, ...], 못 찾은 코드 목록)
    """
    want = {norm_code(c): cells for c, cells in cells_by_code.items() if cells}
    found = {}
    for idx, r in enumerate(rows, start=1):
        if len(r) > code_col:
            c = norm_code(r[code_col])
            if c in want and c not in found:
                found[c] = idx
    updates = []
    for c, cells in want.items():
        if c not in found:
            continue
        for col in sorted(cells):
            updates.append({"range": f"{col_letter(col)}{found[c]}", "values": [[cells[col]]]})
    missing = sorted(c for c in want if c not in found)
    return updates, missing


def _selftest():
    ok = True

    def chk(name, cond):
        nonlocal ok
        print(("  ✅ " if cond else "  ❌ ") + name)
        ok = ok and cond

    print("🧪 sheets_write — 열 문자")
    chk("1→A, 10→J, 16→P, 24→X, 25→Y, 26→Z, 27→AA",
        [col_letter(i) for i in (1, 10, 16, 24, 25, 26, 27)] == ["A", "J", "P", "X", "Y", "Z", "AA"])

    print("🧪 plan_updates — 코드로 행을 찾는다")
    rows = [["종목명", "x", "종목코드"], ["가", "", "'005930"], ["나", "", "35720"],
            ["다", "", "005930"], ["짧은행"]]
    ups, miss = plan_updates(rows, 2, {"005930": {16: "1원", 10: "요약", 15: "2원"},
                                       "035720": {10: "b"}, "000660": {10: "c"}})
    chk("처음 일치하는 행 하나에만 쓴다(중복 코드 4행은 건드리지 않는다)",
        [u["range"] for u in ups if u["range"].endswith("2")] == ["J2", "O2", "P2"]
        and not any(u["range"].endswith("4") for u in ups))
    chk("작은따옴표·앞자리 0 을 맞춘다(35720 → 035720)", {"range": "J3", "values": [["b"]]} in ups)
    chk("시트에 없는 코드는 쓰지 않고 따로 알린다", miss == ["000660"])
    chk("머리글 '종목코드' 는 코드로 일치하지 않는다", not any(u["range"].endswith("1") for u in ups))
    chk("빈 칸 묶음은 건너뛴다", plan_updates(rows, 2, {"005930": {}}) == ([], []))

    print("🧪 call — 429 만 기다렸다 재시도한다")
    waited = []

    class Q(Exception):
        pass

    seq = [Q("APIError: [429]: Quota exceeded for quota metric 'Write requests'"), Q("[429]: x"), "ok"]

    def flaky():
        v = seq.pop(0)
        if isinstance(v, Exception):
            raise v
        return v

    chk("두 번 429 뒤 세 번째에 성공", call(flaky, sleep=waited.append) == "ok" and waited == [20, 40])

    def always429():
        raise Q("[429] RESOURCE_EXHAUSTED")
    waited.clear()
    try:
        call(always429, sleep=waited.append)
        chk("끝까지 429 면 예외를 올린다", False)
    except Q:
        chk("끝까지 429 면 예외를 올린다(대기 3회 뒤)", waited == list(RETRY_WAITS))

    def bad502():
        raise Q("APIError: [502]: Bad Gateway")
    waited.clear()
    try:
        call(bad502, sleep=waited.append)
        chk("502 는 재시도하지 않는다(append 가 두 번 들어갈 수 있다)", False)
    except Q:
        chk("502 는 재시도하지 않는다(append 가 두 번 들어갈 수 있다)", waited == [])

    chk("인자·키워드를 그대로 넘긴다",
        call(lambda a, b=0: a + b, 1, b=2, sleep=waited.append) == 3)
    return ok


if __name__ == "__main__":
    import sys
    if "--self-test" in sys.argv:
        sys.exit(0 if _selftest() else 1)
    print("사용: python sheets_write.py --self-test")
