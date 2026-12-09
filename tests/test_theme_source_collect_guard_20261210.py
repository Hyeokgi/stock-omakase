"""stockinfo7 병행 수집 — 창 밖 헛돌이 방지 가드(2026-12-10).

계기 둘.
  ① 2026-12-10 02:08 KST — 12-09 12:30 예약이 13시간 반 밀려 새벽에 깨어났다. 그 실행은 16:35 까지
     붙잡혀 concurrency(`theme-source-collect`)를 쥐고 있었고, 그대로 두면 12:18 GAS 실행이 창 밖으로
     밀려 그날 수집을 통째로 잃는다(2026-12-02 이 같은 모양으로 하루가 비었다). 06:37 에 사람이 취소했다.
  ② 2026-12-02 run 46801643251 — 12:18 에 정상 시작했는데 17:03 에 'runner lost communication' 으로 끝났다.
     비공개 보관(15:19 체크포인트)은 남았으나 공개 메타·요약은 한 줄도 못 남겼다.

가드는 셋: 시작 하한 12:15 · 관측일 변경(자정 넘김) · 날짜불일치 연속 상한.
아래 시험은 **정상 창(12:18~16:35)을 절대 자르지 않는다**는 쪽에 무게를 둔다 — 실측에 연속 날짜불일치가
23~26회까지 정상적으로 났고(2026-10-06·10-26·11-12·11-27), 그 뒤에 그날 화면이 늦게 올라온 날도 있다.
네트워크 없이 합성 HTML 로만 돈다.
"""
import csv
import datetime
import itertools
import gzip
import json
import os
import shutil
import tempfile
import unittest
import unittest.mock

import hyeoks_theme_source_collect as C

KST = datetime.timezone(datetime.timedelta(hours=9))


def page(stock, header="2026-12-10 15시 테마랭킹"):
    return "".join(f"<div>{x}</div>" for x in [
        header, "비밀테마", "10%", "&nbsp;",
        stock, "12%", "&nbsp;&nbsp;시총", "1,000", "억", "&nbsp;거래 100억",
    ])


STALE = page("비밀A", "2026-12-09 16시 테마랭킹")      # 전날 화면 → 날짜불일치


class Resp:
    def __init__(self, text, code=200):
        self.text, self.status_code = text, code


class Up:
    def __init__(self):
        self.files = {}

    def __call__(self, name, data):
        self.files[name] = json.loads(gzip.decompress(data))
        return "id"


class Clock:
    def __init__(self, h, m, day=(2026, 12, 10)):
        self.t = datetime.datetime(*day, h, m, tzinfo=KST)

    def now(self):
        self.t += datetime.timedelta(seconds=1)
        return self.t

    def sleep(self, s):
        self.t += datetime.timedelta(seconds=s)


def at(hm, day="2026-12-10"):
    return datetime.datetime.fromisoformat(f"{day}T{hm}:00+09:00")


class StartFloorTests(unittest.TestCase):
    """① 12:15 이전에 깨어난 실행은 수집도 조회도 하지 않고 0 으로 끝난다."""

    def setUp(self):
        self.d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.d, ignore_errors=True)

    def fake_out(self):
        return {"observations": 26, "valid": 26, "updates": 1, "errors": 0, "uploads": [], "uploadFailed": 0,
                "stopReason": "", "windowDone": True}

    def test_before_1215_does_nothing_at_all(self):
        def boom(*a, **k):
            self.fail("하한 이전 실행이 조회하면 안 된다")
        for hm in ("02:08", "04:04", "07:28", "11:51", "12:14"):
            with self.subTest(hm=hm):
                with unittest.mock.patch.object(C, "collect", side_effect=AssertionError("수집 금지")) as col:
                    code = C.main([], env={"GITHUB_RUN_ID": "stale"}, now=at(hm), get=boom, runs_dir=self.d)
                self.assertEqual(code, 0, "정상 종료(0)")
                self.assertEqual(col.call_count, 0)
                self.assertFalse(os.path.exists(os.path.join(self.d, "stockinfo7_runs.csv")), "요약도 안 쓴다")
                self.assertFalse(os.path.exists(os.path.join(self.d, "stockinfo7_obs.csv")), "관측도 안 쓴다")

    def test_from_1215_collects(self):
        for hm in ("12:15", "12:18", "12:19", "14:54"):
            with self.subTest(hm=hm):
                with unittest.mock.patch.object(C, "collect", return_value=self.fake_out()) as col:
                    code = C.main([], env={"GITHUB_RUN_ID": "gas"}, now=at(hm), get=object(), runs_dir=self.d)
                self.assertEqual(code, 0)
                self.assertEqual(col.call_count, 1, "정상 창은 그대로 수집한다")

    def test_1635_and_later_still_does_nothing(self):
        with unittest.mock.patch.object(C, "collect", side_effect=AssertionError("수집 금지")) as col:
            for hm in ("16:35", "16:40", "23:44"):
                with self.subTest(hm=hm):
                    self.assertEqual(C.main([], env={}, now=at(hm), get=object(), runs_dir=self.d), 0)
        self.assertEqual(col.call_count, 0, "늦게 깨어난 실행 처리(기존 동작)는 그대로")

    def test_floor_is_1215(self):
        self.assertEqual(C.START_FLOOR, (12, 15))

    def test_floor_comes_before_dedupe_and_collect(self):
        """하한 판정은 중복 판정·조회보다 먼저 — 새벽 실행이 '오늘 이미 완료' 를 읽거나 조회하지 않는다."""
        import inspect
        body = inspect.getsource(C.main)
        self.assertLess(body.index("START_FLOOR"), body.index("completed_today"))
        self.assertLess(body.index("START_FLOOR"), body.index("collect("))


class MismatchStreakTests(unittest.TestCase):
    """③ 날짜불일치 연속 — 정상 창은 자르지 않고, 창을 넘겨 도는 실행만 멈춘다."""

    def setUp(self):
        self.d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.d, ignore_errors=True)

    def run_collect(self, get, start=(12, 20), until=(16, 35), every=600):
        clock = Clock(*start)
        out = C.collect("2026-12-10", get, now=clock.now, sleep=clock.sleep, until=until, every=every,
                        run_id="9", uploader=Up(), runs_dir=self.d, private_dir=os.path.join(self.d, "p"))
        return out

    def seq(self, kinds, then="날짜불일치"):
        """kinds 대로 응답을 돌려주는 get — '날짜불일치' 는 전날 화면, '정상' 은 오늘 화면, '실패' 는 예외.
        kinds 를 다 쓰면 `then` 을 계속 돌려준다(루프는 until 에서 끝난다)."""
        it = itertools.chain(kinds, itertools.repeat(then))

        def get(*a, **k):
            k2 = next(it)
            if k2 == "실패":
                raise TimeoutError("synthetic")
            return Resp(STALE if k2 == "날짜불일치" else page("비밀B"))
        return get

    def test_three_consecutive_mismatches_never_stop_the_window(self):
        """작은 값(3회)으로 끊으면 10-06·10-26·11-26 같은 날의 화면을 통째로 잃는다."""
        out = self.run_collect(self.seq(["날짜불일치"] * 3 + ["정상"] * 2, then="정상"), until=(13, 10))
        self.assertEqual(out["stopReason"], "")
        self.assertEqual(out["observations"], 5)
        self.assertGreaterEqual(out["valid"], 1, "불일치 뒤에 온 그날 화면은 잡힌다")

    def test_observed_legit_streak_26_does_not_stop(self):
        """11-27 실측: 창 전체(26회)가 연속 날짜불일치여도 수집기는 계속 본다(그날 화면이 늦게 올 수 있다)."""
        out = self.run_collect(self.seq(["날짜불일치"] * 26), until=(16, 35))
        self.assertEqual(out["stopReason"], "", "정상 창의 연속 불일치는 멈출 이유가 아니다")
        self.assertEqual(out["observations"], 26)

    def test_streak_resets_on_other_classes(self):
        out = self.run_collect(self.seq(["날짜불일치"] * 30 + ["실패"] + ["날짜불일치"] * 30),
                              until=(17, 25), every=300)
        self.assertEqual(out["stopReason"], "", "사이에 다른 class 가 끼면 '연속' 이 아니다")
        self.assertEqual(out["observations"], 61)

    def test_long_runaway_streak_stops(self):
        out = self.run_collect(self.seq(["날짜불일치"] * C.MISMATCH_STREAK_LIMIT), until=(17, 20), every=300)
        self.assertEqual(out["observations"], C.MISMATCH_STREAK_LIMIT)
        self.assertEqual(out["stopReason"], f"날짜불일치 연속 {C.MISMATCH_STREAK_LIMIT}회")
        self.assertEqual(C.run_status(out), "보류")

    def test_limit_cannot_truncate_a_normal_window(self):
        """12:15~16:35(260분)를 최소 간격 300초로 도는 실행은 최대 52회 — 상한은 그 위에 있어야 한다."""
        max_obs = ((16 * 60 + 35) - (12 * 60 + 15)) // (C.MIN_EVERY_S // 60)
        self.assertLessEqual(max_obs, 52)
        self.assertGreater(C.MISMATCH_STREAK_LIMIT, max_obs)


class MidnightTests(unittest.TestCase):
    """② 관측일이 바뀌면 멈춘다 — 시·분만 보는 창 판정은 자정을 넘기면 영원히 안 끝난다."""

    def setUp(self):
        self.d = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.d, ignore_errors=True)

    def test_crossing_midnight_stops_the_loop(self):
        clock = Clock(23, 58)
        up = Up()
        out = C.collect("2026-12-10", lambda *a, **k: Resp(page("비밀A")), now=clock.now, sleep=clock.sleep,
                        until=(23, 59), every=600, run_id="9", uploader=up,
                        runs_dir=self.d, private_dir=os.path.join(self.d, "p"))
        self.assertEqual(out["observations"], 1, "자정을 넘긴 뒤에는 조회하지 않는다")
        self.assertEqual(out["stopReason"], "날짜변경(자정 넘김)")
        self.assertFalse(out["windowDone"])
        self.assertEqual(C.run_status(out), "보류")
        self.assertEqual(len(up.files), 1, "멈춰도 모아 둔 화면은 finally 에서 올린다")
        with open(os.path.join(self.d, "stockinfo7_obs.csv"), encoding="utf-8") as fh:
            rows = list(csv.DictReader(fh))
        self.assertEqual(len(rows), 1, "멈추기까지의 관측은 공개 메타에 남는다")


if __name__ == "__main__":
    unittest.main()
