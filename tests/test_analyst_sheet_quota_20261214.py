# 분석기 시트 쓰기 한도(429) 대응 시험 — 2026-12-14 15시 · 강제 재실행 연속 실패
"""12/14 15:00 정규 실행과 19:35 강제 재실행이 모두
`APIError: [429] ... 'Write requests per minute per user'` 로 죽었다.
3단계가 종목마다 칸을 하나씩 썼고, 한도를 다 쓴 뒤 4단계(가상계좌)에서 죽어
PDF · 원장 · 영수증이 남지 않았다.

분석기는 오프라인에서 통째로 돌릴 수 없어서
① 3단계 소스에 칸 단위 쓰기가 다시 들어오지 않는지 보고
② 4단계 `update_portfolio` 를 떼어 가짜 시트로 429 를 맞혀 실제로 다시 시도하는지 본다.
로직은 sheets_write 의 자체검증이 맡는다."""
import ast
import datetime
import pathlib
import types
import unittest

import sheets_write
import stability_gate as G

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = (ROOT / "hyeoks_analyst.py").read_text(encoding="utf-8")
TREE = ast.parse(SRC)


def _step3():
    a = SRC.index("▶ [3단계]")
    b = SRC.index("▶ [4단계]")
    return SRC[a:b]


class Step3Batches(unittest.TestCase):
    def test_no_per_cell_writes_in_step3(self):
        self.assertNotIn("update_cell", _step3(),
                         "3단계에서 칸 단위 쓰기는 분당 한도를 넘긴다 — 모아서 batch_update 로 보낸다")

    def test_step3_does_not_reread_sheets_per_row(self):
        # 예전엔 종목마다 DB_스캐너 · 주가데이터_보조 를 통째로 다시 읽었다(읽기 한도도 같이 쓴다)
        self.assertNotIn("current_db_snapshot", _step3())
        self.assertNotIn("helper_snapshot", _step3())

    def test_step3_writes_through_retry_and_batch(self):
        s = _step3()
        self.assertIn("sheets_write.plan_updates", s)
        self.assertIn("batch_update", s)
        self.assertIn('value_input_option="USER_ENTERED"', s,
                      "update_cell 과 같은 입력 방식이어야 '12,300원' 같은 값이 예전처럼 들어간다")

    def test_same_columns_as_before(self):
        # DB_스캐너 J·O·P(10·15·16), 주가데이터_보조 J·X·Y(10·24·25) — 열이 바뀌면 화면이 어긋난다
        s = _step3()
        self.assertIn("{10: text}", s)
        self.assertIn("{15: target_val, 16: stop_val}", s)
        self.assertIn("{24: target_val, 25: stop_val}", s)

    def test_module_is_fingerprinted(self):
        self.assertIn("sheets_write.py", G.FINGERPRINT_FILES,
                      "분석기가 위임한 모듈이 지문에 없으면 쓰기 규칙이 바뀌어도 지문이 그대로다")


def _portfolio(fail_first_n):
    fn = next(n for n in ast.walk(TREE) if isinstance(n, ast.FunctionDef) and n.name == "update_portfolio")
    import price_levels
    waits = []

    class Quota(Exception):
        pass

    class Sheet:
        def __init__(self, rows, fails=0):
            self.rows, self.written, self.appended, self.fails = rows, None, [], fails

        def get_all_values(self):
            return self.rows

        def clear(self):
            pass

        def update(self, range_name=None, values=None, value_input_option=None):
            if self.fails:
                self.fails -= 1
                raise Quota("APIError: [429]: Quota exceeded for quota metric 'Write requests'")
            self.written = values

        def append_rows(self, rs, value_input_option=None):
            self.appended.extend(rs)

    class Doc:
        def __init__(self, hold, closed):
            self.s = {"가상계좌_보유": hold, "가상계좌_종료": closed}

        def worksheet(self, n):
            return self.s[n]

    class Req:
        @staticmethod
        def get(url, timeout=None):
            raise ConnectionError("offline")

    sw = types.SimpleNamespace(
        call=lambda fn_, *a, **k: sheets_write.call(fn_, *a, sleep=waits.append, **k))
    headers = ["종목명", "종목코드", "매입단가", "투자금액", "현재가", "수익률(%)", "편입일", "목표가", "손절가", "수동매도"]
    hold = Sheet([headers], fails=fail_first_n)
    closed = Sheet([["종목명"]])
    env = {"doc": Doc(hold, closed), "requests": Req, "price_levels": price_levels, "sheets_write": sw,
           "datetime": datetime, "KST": datetime.timezone(datetime.timedelta(hours=9)),
           "print": lambda *a, **k: None}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), "hyeoks_analyst.py", "exec"), env)
    return env["update_portfolio"], hold, waits, Quota


class Step4Retries(unittest.TestCase):
    PICK = {"name": "가", "code": "123450", "curr": 10000, "target": 12000, "stop": 9000, "split": False}

    def test_quota_on_portfolio_write_is_retried(self):
        fn, hold, waits, _ = _portfolio(fail_first_n=2)
        fn([self.PICK])
        self.assertEqual(waits, [20, 40])
        self.assertEqual(len(hold.written), 2, "머리글 + 새 편입 1행이 결국 써져야 한다")

    def test_quota_that_never_clears_still_fails_loudly(self):
        fn, hold, waits, Quota = _portfolio(fail_first_n=99)
        with self.assertRaises(Quota):
            fn([self.PICK])
        self.assertEqual(waits, list(sheets_write.RETRY_WAITS))


if __name__ == "__main__":
    unittest.main()
