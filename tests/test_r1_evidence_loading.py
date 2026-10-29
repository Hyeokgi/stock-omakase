# -*- coding: utf-8 -*-
"""R1-1c 정책 결속 증거 적재를 합성 자료로 고정한다 (2026-10-30, Codex 결정 R1).

증거는 두 갈래다.
  · scanner 영수증 — 공개 저장소 `data/receipts/<거래일>/*.json`
  · 순위 풀 — 2026-10-25 부터 드라이브(비공개)에만 있다. 분석할 때 내려받은 `rank_pool_<날짜>_<태그>.csv.gz`
    조각을 공개 색인 `private_index.csv` 의 sha256 과 맞춰 본 뒤에만 쓴다.
맞지 않거나 읽을 수 없는 증거는 버리고 사유·건수만 남긴다 — 버린 결과는 결속 단계에서 닫힘이 된다.
실제 원장·수익률·후보 풀은 쓰지 않는다. 아래 값은 전부 지어낸 것이다.
"""
import csv
import gzip
import hashlib
import io
import json
import os
import shutil
import tempfile
import unittest

import hyeoks_verdict as v
import private_store as P
import rank_pool as RP

D = "2026-10-13"
NEW = "aaaa1111"


def contains(sha, boundary):
    return {NEW: True}.get(sha)


def ledger(*rows):
    h = [""] * 38
    h[0], h[1], h[2], h[4] = "trade_id", "진입일", "채널", "종목코드"
    out = [h]
    for tid, day, ch, code in rows:
        r = [""] * 38
        r[0], r[1], r[2], r[4] = tid, day, ch, code
        out.append(r)
    return out


def pool_chunk(rows, header=None):
    buf = io.StringIO()
    w = csv.writer(buf, lineterminator="\n")
    w.writerow(header or RP.HEADER)
    for r in rows:
        w.writerow([r.get(k, "") for k in (header or RP.HEADER)])
    return gzip.compress(buf.getvalue().encode("utf-8"), mtime=0)


def pool_row(day, ch, code, run, sha, policy, picked="Y"):
    return {"date": day, "channel": ch, "code": code, "picked": picked,
            "policy_id": policy, "run_id": run, "code_sha": sha}


class EvidenceFixture(unittest.TestCase):
    def setUp(self):
        self.d = tempfile.mkdtemp()
        self.receipts = os.path.join(self.d, "receipts")
        self.pool_dir = os.path.join(self.d, "pool")
        self.index = os.path.join(self.d, "private_index.csv")
        os.makedirs(self.receipts)
        os.makedirs(self.pool_dir)

    def tearDown(self):
        shutil.rmtree(self.d, ignore_errors=True)

    def put_receipt(self, day, name, rec):
        os.makedirs(os.path.join(self.receipts, day), exist_ok=True)
        with open(os.path.join(self.receipts, day, name), "w", encoding="utf-8") as fh:
            fh.write(rec if isinstance(rec, str) else json.dumps(rec, ensure_ascii=False))

    def put_pool(self, name, data, index_sha=None, status=P.DONE, indexed=True):
        with open(os.path.join(self.pool_dir, name), "wb") as fh:
            fh.write(data)
        if indexed:
            new = not os.path.exists(self.index)
            with open(self.index, "a", encoding="utf-8", newline="") as fh:
                w = csv.DictWriter(fh, fieldnames=P.COLS)
                if new:
                    w.writeheader()
                w.writerow({"kind": "rank_pool", "date": D, "channel": "차트TOP2", "name": name,
                            "sha256": index_sha or hashlib.sha256(data).hexdigest(), "status": status})


def scanner(day, run, sha, tids):
    return {"kind": "scanner", "cycle_date": day, "run_id": run, "code_sha": sha,
            "emitted_at": day + "T15:30:00+09:00",
            "payload": {"today_str": day, "ledger": {"expected_trade_ids": list(tids),
                                                     "found_trade_ids": list(tids)}}}


class ReceiptLoadingTests(EvidenceFixture):
    def test_reads_trading_day_dirs_and_skips_incidents(self):
        self.put_receipt(D, "scanner-R1.json", scanner(D, "R1", NEW, ["T1"]))
        self.put_receipt("_incidents", "x.json", {"kind": "scanner", "run_id": "BAD"})
        recs, errors = v.load_receipts(self.receipts)
        self.assertEqual([r["run_id"] for r in recs], ["R1"])
        self.assertEqual(errors, {})

    def test_broken_receipt_is_counted_not_silently_dropped(self):
        self.put_receipt(D, "scanner-R1.json", scanner(D, "R1", NEW, ["T1"]))
        self.put_receipt(D, "broken.json", "{not json")
        self.put_receipt(D, "nokind.json", {"run_id": "R9"})
        recs, errors = v.load_receipts(self.receipts)
        self.assertEqual(len(recs), 1)
        self.assertEqual(errors, {"receipt_unreadable": 2})

    def test_missing_receipt_root_is_an_error(self):
        recs, errors = v.load_receipts(os.path.join(self.d, "nope"))
        self.assertEqual(recs, [])
        self.assertEqual(errors, {"receipts_dir_missing": 1})


class PoolLoadingTests(EvidenceFixture):
    def test_indexed_chunk_with_matching_sha_loads(self):
        data = pool_chunk([pool_row(D, "차트TOP2", "111111", "R1", NEW, "chart-top2/v1")])
        self.put_pool(f"rank_pool_{D}_R1.csv.gz", data)
        rows, errors = v.load_pool(self.pool_dir, self.index)
        self.assertEqual(errors, {})
        self.assertEqual([(r["code"], r["policy_id"]) for r in rows], [("111111", "chart-top2/v1")])

    def test_sealed_copy_status_also_counts(self):
        data = pool_chunk([pool_row(D, "차트TOP2", "111111", "R1", NEW, "p")])
        self.put_pool(f"rank_pool_{D}_R1.csv.gz", data, status=P.SEALED)
        rows, errors = v.load_pool(self.pool_dir, self.index)
        self.assertEqual((len(rows), errors), (1, {}))

    def test_sha_mismatch_is_dropped(self):
        data = pool_chunk([pool_row(D, "차트TOP2", "111111", "R1", NEW, "p")])
        self.put_pool(f"rank_pool_{D}_R1.csv.gz", data, index_sha="0" * 64)
        rows, errors = v.load_pool(self.pool_dir, self.index)
        self.assertEqual((rows, errors), ([], {"pool_sha_mismatch": 1}))

    def test_unindexed_or_failed_upload_chunk_is_dropped(self):
        a = pool_chunk([pool_row(D, "차트TOP2", "111111", "R1", NEW, "p")])
        b = pool_chunk([pool_row(D, "차트TOP2", "222222", "R2", NEW, "p")])
        self.put_pool(f"rank_pool_{D}_R1.csv.gz", a, indexed=False)
        self.put_pool(f"rank_pool_{D}_R2.csv.gz", b, status="실패")
        rows, errors = v.load_pool(self.pool_dir, self.index)
        self.assertEqual((rows, errors), ([], {"pool_unindexed": 2}))

    def test_header_without_policy_columns_is_dropped(self):
        header = ["date", "channel", "code", "picked"]
        data = pool_chunk([pool_row(D, "차트TOP2", "111111", "R1", NEW, "p")], header=header)
        self.put_pool(f"rank_pool_{D}_R1.csv.gz", data)
        rows, errors = v.load_pool(self.pool_dir, self.index)
        self.assertEqual((rows, errors), ([], {"pool_header_invalid": 1}))

    def test_corrupt_gzip_is_dropped(self):
        self.put_pool(f"rank_pool_{D}_R1.csv.gz", b"not gzip")
        rows, errors = v.load_pool(self.pool_dir, self.index)
        self.assertEqual((rows, errors), ([], {"pool_unreadable": 1}))

    def test_no_pool_dir_means_no_pool_evidence(self):
        rows, errors = v.load_pool(None, self.index)
        self.assertIsNone(rows)
        self.assertEqual(errors, {"pool_dir_missing": 1})


class EvidenceToBindingTests(EvidenceFixture):
    """적재한 증거가 그대로 결속에 들어가고, 버린 증거는 닫힘으로 이어진다."""

    def _bind(self):
        ev = v.load_policy_evidence(self.receipts, self.pool_dir, self.index)
        rows = ledger(("T1", D, "차트TOP2", "111111"))
        return ev, v.bind_policy(rows, ev["receipts"], ev["pool_rows"], contains)[1]

    def test_verified_evidence_binds(self):
        self.put_receipt(D, "scanner-R1.json", scanner(D, "R1", NEW, ["T1"]))
        self.put_pool(f"rank_pool_{D}_R1.csv.gz",
                      pool_chunk([pool_row(D, "차트TOP2", "111111", "R1", NEW, "chart-top2/v1")]))
        ev, b = self._bind()
        self.assertEqual(ev["errors"], {})
        self.assertTrue(b["ok"], b)
        self.assertEqual(b["policy_id"], "chart-top2/v1")

    def test_tampered_pool_chunk_closes_the_row(self):
        self.put_receipt(D, "scanner-R1.json", scanner(D, "R1", NEW, ["T1"]))
        self.put_pool(f"rank_pool_{D}_R1.csv.gz",
                      pool_chunk([pool_row(D, "차트TOP2", "111111", "R1", NEW, "chart-top2/v1")]),
                      index_sha="f" * 64)
        ev, b = self._bind()
        self.assertEqual(ev["errors"], {"pool_sha_mismatch": 1})
        self.assertFalse(b["ok"])
        self.assertEqual(b["reason"], "pool_row_missing")

    def test_policy_string_alone_without_receipt_does_not_bind(self):
        self.put_pool(f"rank_pool_{D}_R1.csv.gz",
                      pool_chunk([pool_row(D, "차트TOP2", "111111", "R1", NEW, "chart-top2/v1")]))
        ev, b = self._bind()
        self.assertFalse(b["ok"])
        self.assertEqual(b["reason"], "receipt_missing")

    def test_errors_from_both_sources_are_merged(self):
        self.put_receipt(D, "broken.json", "{")
        ev = v.load_policy_evidence(self.receipts, None, self.index)
        self.assertIsNone(ev["pool_rows"])
        self.assertEqual(ev["errors"], {"receipt_unreadable": 1, "pool_dir_missing": 1})


class WorkflowHistoryTests(unittest.TestCase):
    def test_verdict_checkout_fetches_full_history_for_lineage(self):
        # git_contains 는 얕은 clone 에서 None(확인 불가)이 된다 → 모든 행이 code_ancestry_unknown 으로 닫힌다.
        here = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        with open(os.path.join(here, ".github", "workflows", "verdict.yml"), encoding="utf-8") as fh:
            text = fh.read()
        step = text.split("actions/checkout@", 1)[1].split("- name:", 1)[0]
        self.assertIn("fetch-depth: 0", step)


if __name__ == "__main__":
    unittest.main()
