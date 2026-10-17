import copy
import unittest
import capacity_screen as screen


class ScreenTests(unittest.TestCase):
    def test_window_threshold_is_not_erased_by_later_catchup(self):
        work = dict(rate=10, warmup=0, duration=20)
        for shortfall in (5, 6):
            counts = [10] * 20
            counts[9] -= shortfall
            counts[10] += shortfall
            result = screen.evaluate(work, counts, 200, 0, 10, 600000000)
            self.assertEqual(result["windowAttainmentPassed"], shortfall == 5)
            self.assertEqual(result["loadAttainment"], "ATTAINED")
            self.assertNotIn("passed", result)
            self.assertEqual(result["inWindowEmittedEvents"], 200)
            self.assertEqual(screen.verify(work, result), result)

    def test_warmup_and_postwindow_cannot_inflate_measured_rate(self):
        result = screen.evaluate(dict(rate=10, warmup=1, duration=2), [0, 20, 9], 30, 1, 10, 1000000000)
        self.assertEqual(result["measurementCohortPerSecond"], [0, 10, 9])
        self.assertEqual(result["measuredEmittedRowsPerSecond"], 9.5)
        self.assertEqual(result["loadAttainment"], "UNDERDELIVERED")

    def test_persistent_backlog_is_ten_consecutive_excess_samples(self):
        for duration in (10, 11):
            result = screen.evaluate(dict(rate=10, warmup=0, duration=duration), [0] * duration, 0, 0, 0, 0)
            self.assertEqual(result["longestExcessBacklogSamples"], duration - 1)
            self.assertEqual(result["persistentBacklogPassed"], duration == 10)

    def test_short_final_window_and_missing_or_tampered_evidence(self):
        work = dict(rate=100, warmup=5, duration=61)
        result = screen.evaluate(work, [100] * 66, 6600, 0, 0, 0)
        self.assertEqual(result["windows"][-1]["planned"], 100)
        self.assertEqual(result["loadAttainment"], "ATTAINED")
        for field in ("loadAttainment", "measuredEmittedEvents", "measurementCohortPerSecond", "policy"):
            broken = copy.deepcopy(result)
            broken[field] = None
            with self.assertRaises(ValueError):
                screen.verify(work, broken)
        with self.assertRaises(ValueError):
            screen.evaluate(work, [100] * 65, 6500, 0, 0, 0)

    def test_sustained_undersupply(self):
        result = screen.evaluate(dict(rate=100, warmup=5, duration=60), [50] * 65, 3250, 0, 3200, 1000000000)
        self.assertFalse(result["windowAttainmentPassed"])
        self.assertFalse(result["persistentBacklogPassed"])
        self.assertEqual(result["plannedEvents"], 6500)


if __name__ == "__main__":
    unittest.main()
