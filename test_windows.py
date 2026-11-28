import time
import tracemalloc
import unittest

from windows import (
    BufferFull,
    HandoffLimit,
    InactiveGeneration,
    LateEvent,
    OutsideGeneration,
    Window,
    Windows,
)


class WindowsTest(unittest.TestCase):
    def test_slowest_source_holds_window_and_out_of_order_events_count(self):
        job = Windows(["west", "east"], 10)
        job.add("west", 8, "jobs", 4)
        self.assertEqual(job.advance("west", 30), ())
        job.add("east", 7, "jobs", -1)
        job.add("east", 1, "jobs", 2)
        self.assertEqual(job.advance("east", 9), ())
        self.assertEqual(job.advance("east", 10), (Window(0, 10, "jobs", 3, 5),))
        self.assertEqual(job.advance("east", 10), ())

    def test_source_promise_is_enforced_even_while_other_source_blocks(self):
        job = Windows(["west", "east"], 10)
        job.advance("west", 10)
        with self.assertRaises(LateEvent):
            job.add("west", 9, "jobs", 100)
        job.add("west", 10, "jobs", 2)
        job.add("east", 9, "jobs", 1)
        self.assertEqual(job.advance("east", 20), (Window(0, 10, "jobs", 1, 1),))
        self.assertEqual(job.advance("west", 20), (Window(10, 20, "jobs", 1, 2),))

    def test_sorted_output_negative_ticks_and_regression(self):
        job = Windows(["west"], 10)
        job.add("west", 1, "z", 4)
        job.add("west", 0, "a", 3)
        job.add("west", -1, "z", 2)
        self.assertEqual(job.advance("west", 10), (
            Window(-10, 0, "z", 1, 2), Window(0, 10, "a", 1, 3), Window(0, 10, "z", 1, 4),
        ))
        with self.assertRaises(ValueError):
            job.advance("west", 9)
        with self.assertRaises(KeyError):
            job.add("unknown", 20, "a", 1)

    def test_generation_keyword_is_rejected_in_default_mode(self):
        job = Windows(["west"], 10)
        with self.assertRaises(ValueError):
            job.add("west", 0, "a", 1, generation=True)
        with self.assertRaises(InactiveGeneration):
            job.add("west", 0, "a", 1, generation=1)
        with self.assertRaises(InactiveGeneration):
            job.advance("west", 0, generation=1)
        with self.assertRaises(ValueError):
            job.handoff("west", 0, 5)


class HandoffAcceptanceTest(unittest.TestCase):
    def test_handoff_capacity_and_delivery_scenario(self):
        w = Windows(["west", "east"], 10, pending_limit=6)
        w.add("west", 4, "jobs", 11)
        w.add("west", 16, "jobs", 13)
        self.assertEqual(w.advance("west", 20), ())
        w.add("east", 2, "jobs", 5)
        w.add("east", 8, "jobs", 90)
        w.add("east", 18, "jobs", 80)
        self.assertEqual(w.advance("east", 4), ())

        self.assertEqual(w.handoff("east", 0, 6), 1)
        w.add("east", 6, "jobs", 7, generation=1)
        w.add("east", 12, "jobs", 3, generation=1)
        w.add("east", 15, "jobs", 70, generation=1)
        with self.assertRaises(BufferFull) as full:
            w.add("west", 20, "jobs", 99)
        print(f"容量门槛: {full.exception}")
        w.add("east", 12, "jobs", 2, generation=1)

        self.assertEqual(w.handoff("east", 1, 14), 2)
        w.add("east", 14, "jobs", 17, generation=2)
        self.assertEqual(w.advance("east", 20, generation=2), ())
        self.assertEqual(w.advance("east", 10, generation=1), ())

        with self.assertRaises(OutsideGeneration) as outside:
            w.add("east", 6, "jobs", 1)
        print(f"区间门槛: {outside.exception}")
        self.assertEqual(w.advance("east", 5), ())
        with self.assertRaises(LateEvent) as late:
            w.add("east", 4, "jobs", 1)
        print(f"水位门槛: {late.exception}")
        first = w.advance("east", 6)
        print(f"交付 [0,10): {first}")
        self.assertEqual(first, (Window(0, 10, "jobs", 3, 23),))
        with self.assertRaises(InactiveGeneration):
            w.advance("east", 7)

        self.assertEqual(w.advance("east", 13, generation=1), ())
        second = w.advance("east", 14, generation=1)
        print(f"交付 [10,20): {second}")
        self.assertEqual(second, (Window(10, 20, "jobs", 4, 35),))

        self.assertEqual(w.advance("west", 30), ())
        self.assertEqual(w.advance("east", 30, generation=2), ())
        self.assertEqual(w.advance("east", 30, generation=2), ())
        self.assertFalse(any(window.total == 99 for window in first + second))

    def test_handoff_limit_then_retry_after_gap_closes(self):
        w = Windows(["s"], 10, pending_limit=100)
        for cut in (10, 20, 30, 40, 50, 60, 70):
            self.assertEqual(w.handoff("s", cut // 10 - 1, cut), cut // 10)
        w.advance("s", 60, generation=5)  # a newer interval completes first
        with self.assertRaises(HandoffLimit):
            w.handoff("s", 7, 80)
        self.assertEqual(w.advance("s", 10), ())  # closes the oldest gap
        self.assertEqual(w.handoff("s", 7, 80), 8)
        self.assertEqual(sorted(w._sources["s"].generations), list(range(1, 9)))

    def test_advance_without_boundary_stays_fast_with_large_backlog(self):
        budget = 8.0
        w = Windows(["a", "b"], 1_000_000, pending_limit=65_536)
        for tick in range(32_768):
            w.add("a", tick, f"k{tick}", 1)
        w.advance("a", 0)
        w.handoff("a", 0, 500_000)
        w.advance("b", 1_000_000)
        w.advance("a", 1_000_000, generation=1)

        started = time.perf_counter()
        for step in range(25_001):
            self.assertEqual(w.advance("a", step), ())
        elapsed = time.perf_counter() - started
        self.assertLess(elapsed, budget)
        print(f"25,001 次 advance 耗时 {elapsed:.3f}s")

        delivered = w.advance("a", 500_000)
        self.assertEqual(len(delivered), 32_768)
        self.assertEqual({window.key for window in delivered}, {f"k{i}" for i in range(32_768)})
        self.assertEqual(w.advance("b", 1_000_000), ())
        self.assertEqual(w.advance("a", 1_000_000, generation=1), ())
    def test_single_slot_appends_do_not_grow_with_event_count(self):
        w = Windows(["s"], 10, pending_limit=1)
        tracemalloc.start()
        try:
            baseline = tracemalloc.get_traced_memory()[0]
            for _ in range(200_000):
                w.add("s", 5, "k", 1)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertLess(peak - baseline, 2 * 1024 * 1024)
        self.assertEqual(w.advance("s", 10),
                         (Window(0, 10, "k", 200_000, 200_000),))


class HandoffSemanticsTest(unittest.TestCase):
    def test_handoff_revokes_at_and_after_cut_and_frees_capacity(self):
        w = Windows(["s"], 10, pending_limit=2)
        w.add("s", 5, "a", 1)
        w.add("s", 15, "b", 2)
        with self.assertRaises(BufferFull):
            w.add("s", 25, "c", 3)
        self.assertEqual(w.handoff("s", 0, 10), 1)
        # Tick 15 of generation 0 was revoked, tick 5 stays.
        w.add("s", 25, "c", 3, generation=1)
        with self.assertRaises(BufferFull):
            w.add("s", 26, "d", 4, generation=1)
        self.assertEqual(w.advance("s", 10),
                         (Window(0, 10, "a", 1, 1),))
        self.assertEqual(w.advance("s", 30, generation=1),
                         (Window(20, 30, "c", 1, 3),))

    def test_existing_slot_accepts_events_while_new_slots_are_rejected(self):
        w = Windows(["s"], 10, pending_limit=1)
        w.add("s", 5, "k", 1)
        w.add("s", 5, "k", 2)
        w.add("s", 5, "k", 3)
        with self.assertRaises(BufferFull):
            w.add("s", 6, "k", 9)
        self.assertEqual(w.advance("s", 10), (Window(0, 10, "k", 3, 6),))
        # Capacity is free again after delivery.
        w.add("s", 12, "y", 4)
        self.assertEqual(w.advance("s", 20), (Window(10, 20, "y", 1, 4),))

    def test_contiguous_progress_chains_through_completed_intervals(self):
        w = Windows(["s"], 10, pending_limit=4)
        w.add("s", 4, "a", 1)
        w.handoff("s", 0, 10)
        w.add("s", 12, "b", 2, generation=1)
        w.handoff("s", 1, 20)
        w.add("s", 24, "c", 3, generation=2)
        # Generation 2 having reported proves nothing until 0 and 1 finish.
        self.assertEqual(w.advance("s", 20, generation=2), ())
        self.assertEqual(w.advance("s", 10), (Window(0, 10, "a", 1, 1),))
        self.assertEqual(w.advance("s", 20, generation=1),
                         (Window(10, 20, "b", 1, 2),))
        self.assertEqual(w.advance("s", 30, generation=2),
                         (Window(20, 30, "c", 1, 3),))

    def test_newer_watermark_cannot_cross_older_gap(self):
        w = Windows(["s"], 10, pending_limit=4)
        w.add("s", 4, "a", 1)
        w.handoff("s", 0, 10)
        w.advance("s", 5)
        w.advance("s", 100, generation=1)
        self.assertEqual(w.advance("s", 5), ())
        self.assertEqual(w.advance("s", 10), (Window(0, 10, "a", 1, 1),))

    def test_generation_zero_without_watermark_blocks_source(self):
        w = Windows(["s", "t"], 10, pending_limit=4)
        w.add("s", 4, "a", 1)
        w.advance("t", 100)
        w.handoff("s", 0, 10)
        self.assertEqual(w.advance("s", 100, generation=1), ())
        self.assertEqual(w.advance("s", 100, generation=1), ())

    def test_watermark_equal_to_event_tick_is_accepted(self):
        w = Windows(["s"], 10, pending_limit=2)
        w.advance("s", 5)
        w.add("s", 5, "k", 1)
        with self.assertRaises(LateEvent):
            w.add("s", 4, "k", 1)
        self.assertEqual(w.advance("s", 10), (Window(0, 10, "k", 1, 1),))

    def test_interval_is_checked_before_late_event_rule(self):
        w = Windows(["s"], 10, pending_limit=2)
        w.handoff("s", 0, 10)
        w.advance("s", 15, generation=1)
        # Tick 9 is both below the generation's left edge and below its
        # watermark; the interval owns the rejection.
        with self.assertRaises(OutsideGeneration) as outside:
            w.add("s", 9, "k", 1, generation=1)
        print(f"先查区间: {outside.exception}")
        with self.assertRaises(LateEvent):
            w.add("s", 12, "k", 1, generation=1)

    def test_old_generation_bounds_after_handoff(self):
        w = Windows(["s"], 10, pending_limit=4)
        w.handoff("s", 0, 10)
        with self.assertRaises(OutsideGeneration):
            w.add("s", 10, "k", 1, generation=0)
        with self.assertRaises(OutsideGeneration):
            w.add("s", 9, "k", 1, generation=1)
        w.advance("s", 10)
        with self.assertRaises(InactiveGeneration):
            w.add("s", 9, "k", 1, generation=0)

    def test_generation_ends_at_its_right_edge_even_with_older_gap(self):
        w = Windows(["s"], 10, pending_limit=4)
        w.add("s", 4, "a", 1)
        w.advance("s", 5)
        w.handoff("s", 0, 10)
        w.handoff("s", 1, 15)
        self.assertEqual(w.advance("s", 20, generation=1), ())
        with self.assertRaises(InactiveGeneration):
            w.add("s", 12, "b", 2, generation=1)
        with self.assertRaises(InactiveGeneration):
            w.advance("s", 25, generation=1)
        # Generation 0 is still alive and can still submit within its range.
        w.add("s", 9, "c", 3)
        self.assertEqual(w.advance("s", 10), (
            Window(0, 10, "a", 1, 1), Window(0, 10, "c", 1, 3),
        ))

    def test_new_generation_starts_at_cut_with_independent_watermark(self):
        w = Windows(["west", "east"], 10, pending_limit=8)
        w.add("east", 2, "jobs", 5)
        w.advance("east", 4)
        self.assertEqual(w.handoff("east", 0, 6), 1)
        w.advance("west", 7)
        self.assertEqual(w.handoff("west", 0, 7), 1)
        with self.assertRaises(ValueError):
            w.advance("east", 5, generation=1)
        w.add("east", 6, "jobs", 7, generation=1)
        self.assertEqual(w.advance("east", 6, generation=1), ())
        self.assertEqual(w.advance("west", 20, generation=1), ())
        self.assertEqual(w.advance("east", 6), ())
        self.assertEqual(w.advance("east", 10, generation=1),
                         (Window(0, 10, "jobs", 2, 12),))

    def test_handoff_must_target_latest_generation(self):
        w = Windows(["s"], 10, pending_limit=8)
        w.handoff("s", 0, 10)
        w.handoff("s", 1, 20)
        with self.assertRaises(ValueError):
            w.handoff("s", 0, 30)
        with self.assertRaises(InactiveGeneration):
            w.handoff("s", 5, 30)
        with self.assertRaises(ValueError):
            w.handoff("s", 2, 20)  # not greater than its left edge
        with self.assertRaises(ValueError):
            w.handoff("s", 2, 19)

    def test_handoff_respects_reported_watermark_of_generation(self):
        w = Windows(["s"], 10, pending_limit=8)
        w.handoff("s", 0, 10)
        w.advance("s", 15, generation=1)
        with self.assertRaises(ValueError):
            w.handoff("s", 1, 14)
        self.assertEqual(w.handoff("s", 1, 15), 2)

    def test_rejected_calls_do_not_mutate_state(self):
        w = Windows(["s"], 10, pending_limit=1)
        w.add("s", 5, "k", 1)
        with self.assertRaises(BufferFull):
            w.add("s", 6, "x", 1)
        w.advance("s", 5)
        with self.assertRaises(ValueError):
            w.advance("s", 4)
        self.assertEqual(w.advance("s", 10), (Window(0, 10, "k", 1, 1),))

    def test_validation_errors(self):
        with self.assertRaises(ValueError):
            Windows(["s"], 10, pending_limit=0)
        with self.assertRaises(ValueError):
            Windows(["s"], 10, pending_limit=65_537)
        with self.assertRaises(ValueError):
            Windows(["s"], 10, pending_limit=True)
        with self.assertRaises(ValueError):
            Windows(["s"], 10, pending_limit=1.5)
        with self.assertRaises(ValueError):
            Windows([f"s{i}" for i in range(33)], 10, pending_limit=4)

        w = Windows(["west", "east"], 10, pending_limit=4)
        with self.assertRaises(KeyError):
            w.add("nope", 0, "k", 1)
        with self.assertRaises(KeyError):
            w.advance("nope", 0)
        with self.assertRaises(KeyError):
            w.handoff("nope", 0, 1)
        for bad in (True, -1, 1.5, "0"):
            with self.assertRaises(ValueError):
                w.add("west", 0, "k", 1, generation=bad)
            with self.assertRaises(ValueError):
                w.advance("west", 0, generation=bad)
        for bad in (True, 1.5, "1"):
            with self.assertRaises(ValueError):
                w.add("west", bad, "k", 1)
            with self.assertRaises(ValueError):
                w.advance("west", bad)
            with self.assertRaises(ValueError):
                w.handoff("west", 0, bad)
        with self.assertRaises(ValueError):
            w.add("west", 0, "k", True)
        with self.assertRaises(ValueError):
            w.add("west", 0, "", 1)
        with self.assertRaises(InactiveGeneration):
            w.add("west", 0, "k", 1, generation=1)
        with self.assertRaises(InactiveGeneration):
            w.advance("west", 0, generation=1)
        with self.assertRaises(InactiveGeneration):
            w.handoff("west", 1, 5)


if __name__ == "__main__":
    unittest.main()
