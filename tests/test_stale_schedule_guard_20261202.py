"""2026-12-02 — 깃허브 schedule 큐가 10시간 넘게 밀려 새벽에 깨어난 수집 실행이 헛돌던 문제.

실측: 12-01 09:10~13:10 KST 예약이 다음 날 00:54 · 04:04 · 07:28 KST 에 시작됐다.
두 수집기는 '당일 15:08 까지' 조회하므로 장 시작(09:00) 전부터 5시간 반을 빈 채로 돌았다.
08:50 이전 시작은 전날 지연분으로 보고 아무것도 하지 않고 끝낸다 — 수동 실행은 막지 않는다.
"""
import datetime
import inspect
import unittest

import hyeoks_dart_disclosures as D
import hyeoks_kis_news as N


def at(hm, day="2026-12-02"):
    return datetime.datetime.fromisoformat(f"{day}T{hm}:00+09:00")


class StaleStartTests(unittest.TestCase):
    MODS = (N, D)

    def test_before_0850_is_stale(self):
        for mod in self.MODS:
            with self.subTest(mod=mod.__name__):
                for hm in ("00:54", "04:04", "07:28", "08:49"):
                    self.assertTrue(mod.stale_start(at(hm)), hm)

    def test_from_0850_is_not_stale(self):
        for mod in self.MODS:
            with self.subTest(mod=mod.__name__):
                for hm in ("08:50", "09:10", "12:25", "14:54"):
                    self.assertFalse(mod.stale_start(at(hm)), hm)

    def test_manual_dispatch_is_never_stale(self):
        """사람이 일부러 낸 실행은 막지 않는다 — 막는 것은 '전날 예약이 늦게 깨어난' 실행이다."""
        for mod in self.MODS:
            with self.subTest(mod=mod.__name__):
                self.assertFalse(mod.stale_start(at("04:04"), event="workflow_dispatch"))
                self.assertTrue(mod.stale_start(at("04:04"), event="schedule"))


class EarlyExitTests(unittest.TestCase):
    """새벽 실행은 **아무것도 하지 않고** 0 으로 끝난다 — 조회도 인증도 하지 않는다."""

    def test_kis_news_early_schedule_run_does_nothing(self):
        def boom(*a, **k):
            self.fail("새벽 실행이 API 를 부르면 안 된다")
        out = N.main([], env={"KIS_APP_KEY": "k", "KIS_APP_SECRET": "s", "GITHUB_EVENT_NAME": "schedule"},
                     get=boom, post=boom, clock=lambda: at("04:04"))
        self.assertEqual(out, 0)

    def test_dart_early_schedule_run_does_nothing(self):
        def boom(*a, **k):
            self.fail("새벽 실행이 DART 를 부르면 안 된다")
        out = D.main([], env={"DART_API_KEY": "k", "GITHUB_EVENT_NAME": "schedule"},
                     get=boom, clock=lambda: at("07:28"))
        self.assertEqual(out, 0)

    def test_manual_dispatch_before_0850_is_not_stopped_by_the_guard(self):
        """가드가 아니라 '키 없음' 으로 1 이 나와야 한다 — 막힌 것이 아니다."""
        out = N.main([], env={"GITHUB_EVENT_NAME": "workflow_dispatch"}, clock=lambda: at("04:04"))
        self.assertEqual(out, 1)

    def test_no_event_name_still_guards(self):
        """깃허브 밖에서 돌려도(로컬·테스트) 새벽 시각이면 같이 막는다."""
        out = D.main([], env={"DART_API_KEY": "k"}, get=lambda *a, **k: self.fail("새벽에는 부르지 않는다"),
                     clock=lambda: at("05:00"))
        self.assertEqual(out, 0)


class WiringTests(unittest.TestCase):
    def test_both_collectors_check_the_guard_before_collecting(self):
        for mod in (N, D):
            with self.subTest(mod=mod.__name__):
                src = inspect.getsource(mod.main)
                self.assertIn("stale_start(now", src)
                self.assertLess(src.index("stale_start(now"), src.index("R.poll_deadline(now, a.until)"),
                                "가드는 한도 계산보다 먼저 — 새벽 실행이 5시간 반을 잡지 않는다")

    def test_guard_hour_is_0850(self):
        for mod in (N, D):
            with self.subTest(mod=mod.__name__):
                self.assertEqual(mod.EARLY_GUARD, "08:50")


if __name__ == "__main__":
    unittest.main()
