# -*- coding: utf-8 -*-
"""스캐너 축소 풀 가드 2026-12-19 (사용자 승인) — 지문 변경.

12/17 15:01 실행은 수급_Raw 읽기가 구글 시트 HTML 오류를 받아 31종목만 스캔했고, 첫 적재 고정 규칙 때문에
그 축소 풀의 진입 10행이 그날 진입으로 굳었다. 대상 목록 읽기 실패나 스캔 수 미달이면 전수조사 보존과
15시 진입 적재를 건너뛰고 다음 회차에 맡긴다.

omakase.py 는 무거운 의존성 때문에 import 하지 않는다. 순수 함수는 AST 로 떼어 실행하고,
본문 연결은 소스 구조로 본다(test_scanner_fixes_20261009 와 같은 방식).
"""
import ast
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SRC = (ROOT / "omakase.py").read_text(encoding="utf-8")
TREE = ast.parse(SRC)

_WANT = {"MIN_SCAN_FOR_ENTRY", "scan_universe_ok"}


def _load():
    ns = {}
    for node in TREE.body:
        names = ({t.id for t in node.targets if isinstance(t, ast.Name)} if isinstance(node, ast.Assign)
                 else {node.name} if isinstance(node, ast.FunctionDef) else set())
        if names & _WANT:
            exec(compile(ast.Module([node], []), "omakase.py", "exec"), ns)
    missing = _WANT - set(ns)
    assert not missing, missing
    return ns


NS = _load()


def _body_src(name):
    fn = next(n for n in ast.walk(TREE) if isinstance(n, ast.FunctionDef) and n.name == name)
    return ast.get_source_segment(SRC, fn)


class UniverseOkTests(unittest.TestCase):
    def test_floor_is_well_below_normal_scan(self):
        # 9월~12월 평소 스캔 726~816종목. 바닥이 평소 범위를 건드리지 않는다.
        self.assertEqual(NS["MIN_SCAN_FOR_ENTRY"], 500)
        self.assertEqual(NS["scan_universe_ok"](True, 726), (True, ""))
        self.assertEqual(NS["scan_universe_ok"](True, 816), (True, ""))

    def test_1217_shape_is_rejected(self):
        ok, why = NS["scan_universe_ok"](False, 31)
        self.assertFalse(ok)
        self.assertIn("읽기 실패", why)

    def test_read_failure_alone_blocks_even_if_count_is_large(self):
        # 다른 원천(테마 상위·테마 지도)만으로 수가 차더라도 주 대상 목록을 못 읽었으면 막는다
        ok, why = NS["scan_universe_ok"](False, 700)
        self.assertFalse(ok)
        self.assertIn("수급_Raw", why)

    def test_count_below_floor_blocks(self):
        ok, why = NS["scan_universe_ok"](True, 499)
        self.assertFalse(ok)
        self.assertIn("499", why)
        self.assertEqual(NS["scan_universe_ok"](True, 500), (True, ""))

    def test_custom_minimum(self):
        self.assertFalse(NS["scan_universe_ok"](True, 9, minimum=10)[0])
        self.assertTrue(NS["scan_universe_ok"](True, 10, minimum=10)[0])


class WiringTests(unittest.TestCase):
    BODY = _body_src("update_technical_data")

    def test_read_failure_sets_flag(self):
        b = self.BODY
        i_flag = b.index("_universe_raw_ok = True")
        i_read = b.index('doc.worksheet("수급_Raw").get_all_values()', i_flag)
        i_fail = b.index("_universe_raw_ok = False", i_read)
        i_msg = b.index("target_names Raw Extraction Error", i_fail)
        self.assertLess(i_flag, i_read)
        self.assertLess(i_fail, i_msg)

    def test_check_runs_after_scan_and_before_census_and_eod(self):
        b = self.BODY
        i_scan = b.index("스캔 소요시간")
        i_check = b.index("scan_universe_ok(_universe_raw_ok, len(results))")
        i_census = b.index("scanner_census.record(")
        i_eod_guard = b.index("if is_eod_log_window and not _universe_ok:")
        self.assertLess(i_scan, i_check)
        self.assertLess(i_check, i_census)
        self.assertLess(i_census, i_eod_guard)

    def test_census_record_only_when_universe_ok(self):
        b = self.BODY
        i_if = b.index("if _universe_ok:")
        i_rec = b.index("scanner_census.record(", i_if)
        i_else = b.index("else:", i_rec)
        self.assertLess(i_if, i_rec)
        self.assertIn("스캔 대상 축소", b[i_else:i_else + 200])

    def test_eod_guard_closes_window_after_holiday_guard_before_entry_rows(self):
        b = self.BODY
        i_holiday = b.index("[휴장일 감지]")
        i_guard = b.index("if is_eod_log_window and not _universe_ok:")
        i_close = b.index("is_eod_log_window = False", i_guard)
        i_rows = b.index("new_rows = []", i_guard)
        self.assertLess(i_holiday, i_guard)
        self.assertLess(i_close, i_rows)


if __name__ == "__main__":
    unittest.main()
