# -*- coding: utf-8 -*-
"""스캐너 진입 품질 표시 파일 형식 시험 (2026-12-19, 사용자 결정 '품질 표시만').

data/quality_marks/scanner_entries.csv 는 공개 저장소에 있다.
진입일 · 채널 단위로만 표시하고 종목 이름 · 코드는 한 칸도 두지 않는다.
표시는 분석 제외가 아니다(analysis_effect 가 none 으로 시작).
"""
import ast
import csv
import datetime
import os
import re
import unittest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MARKS = os.path.join(ROOT, "data", "quality_marks", "scanner_entries.csv")
HEADER = ["entry_date", "channels", "unaffected_channels", "mark", "reason", "evidence",
          "ledger_rows", "analysis_effect", "decision", "recorded_at"]
KNOWN_MARKS = {"reduced_universe"}


def _scanner_channels():
    with open(os.path.join(ROOT, "omakase.py"), encoding="utf-8") as f:
        tree = ast.parse(f.read())
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id == "SCANNER_ENTRY_CHANNELS" for t in node.targets):
            return set(ast.literal_eval(node.value))
    raise AssertionError("SCANNER_ENTRY_CHANNELS 없음")


def _rows():
    with open(MARKS, encoding="utf-8", newline="") as f:
        return list(csv.reader(f))


class QualityMarkFileTests(unittest.TestCase):
    def test_header(self):
        self.assertEqual(_rows()[0], HEADER)

    def test_rows_well_formed(self):
        channels = _scanner_channels()
        for row in _rows()[1:]:
            self.assertEqual(len(row), len(HEADER), row)
            rec = dict(zip(HEADER, row))
            datetime.date.fromisoformat(rec["entry_date"])
            datetime.date.fromisoformat(rec["recorded_at"])
            marked = set(rec["channels"].split("|"))
            spared = set(filter(None, rec["unaffected_channels"].split("|")))
            self.assertTrue(marked, rec)
            self.assertLessEqual(marked | spared, channels, rec)
            self.assertFalse(marked & spared, rec)
            self.assertIn(rec["mark"], KNOWN_MARKS)
            self.assertTrue(rec["decision"].strip(), rec)

    def test_no_stock_codes_in_public_file(self):
        with open(MARKS, encoding="utf-8") as f:
            text = f.read()
        self.assertIsNone(re.search(r"(?<!\d)\d{6}(?!\d)", text))

    def test_1217_marked_display_only(self):
        recs = [dict(zip(HEADER, r)) for r in _rows()[1:]]
        hit = [r for r in recs if r["entry_date"] == "2026-12-17"]
        self.assertEqual(len(hit), 1)
        r = hit[0]
        self.assertEqual(set(r["channels"].split("|")),
                         {"차트TOP2", "수급TOP2", "랜덤2", "랜덤2_배지"})
        self.assertEqual(set(r["unaffected_channels"].split("|")),
                         {"지수벤치_KOSPI", "지수벤치_KOSDAQ"})
        self.assertTrue(r["analysis_effect"].startswith("none"))


if __name__ == "__main__":
    unittest.main()
