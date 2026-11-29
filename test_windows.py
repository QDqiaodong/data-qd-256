import time
import tracemalloc
import unittest

from windows import (
    BufferFull,
    DeliveryBatch,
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


class DeliveryAcceptanceTest(unittest.TestCase):
    def test_batched_delivery_full_scenario(self):
        w = Windows(["west", "east"], 10, pending_limit=6, delivery_limit=2)

        # Six slots: [0,10) a from two west slots (2 and 5), b from one (11);
        # [10,20) c from two west slots (13 and 17); [20,30) d from one (19).
        w.add("west", 1, "a", 2)
        w.add("west", 2, "a", 5)
        w.add("west", 3, "b", 11)
        w.add("west", 13, "c", 13)
        w.add("west", 17, "c", 17)
        w.add("west", 20, "d", 19)
        self.assertEqual(w.advance("west", 20), ())
        self.assertEqual(w.advance("east", 10), ())

        # One row of a is claimable; claiming it releases both of its slots.
        first = w.poll(1)
        self.assertIsInstance(first, DeliveryBatch)
        self.assertEqual(first.receipt, 1)
        self.assertEqual(first.rows, (Window(0, 10, "a", 2, 7),))
        w.add("east", 11, "x", 1)
        w.add("east", 12, "y", 2)
        with self.assertRaises(BufferFull) as full:
            w.add("east", 28, "z", 3)      # rejected third new slot
        print(f"满载拒绝: {full.exception}")

        # Claiming b releases its slot, so the same third slot retries fine.
        second = w.poll(1)
        self.assertEqual(second.receipt, 2)
        self.assertEqual(second.rows, (Window(0, 10, "b", 1, 11),))
        w.add("east", 28, "z", 3)          # retry of the rejected slot
        self.assertEqual(w._ready_count, 0)

        # Both batches unconfirmed: east reaching 20 seals [10,20), but the
        # delivery budget is spent, so nothing is claimable and the watermark
        # pledge still takes effect.
        self.assertEqual(w.advance("east", 20), ())
        self.assertIsNone(w.poll(1))
        with self.assertRaises(LateEvent) as late:
            w.add("east", 19, "q", 1)
        print(f"迟到拒绝: {late.exception}")
        with self.assertRaises(BufferFull):
            w.add("east", 20, "q", 1)

        # Handoff at 25 revokes east's unsealed contribution at 28; a new
        # generation refills at 27 with other values, loading the buffer again.
        self.assertEqual(w.handoff("east", 0, 25), 1)
        # Revoking tick 28 frees one slot; the new generation refills it once.
        w.add("east", 27, "s", 9, generation=1)
        with self.assertRaises(BufferFull):
            w.add("east", 27, "t", 10, generation=1)
        self.assertEqual(w.advance("east", 27, generation=1), ())

        # Ack only the second batch: the first is still resendable verbatim and
        # its unclaimed slots keep the input buffer full.
        self.assertTrue(w.ack(second.receipt))
        self.assertEqual(w.retry(first.receipt), first)
        print(f"补发首批: {w.retry(first.receipt)}")
        with self.assertRaises(BufferFull):
            w.add("east", 20, "q", 1)

        # Next claim: one c row (count 2, total 30) fits the freed budget.
        # Handing it out releases both of c's slots, so tick 20 succeeds.
        third = w.poll(1)
        self.assertEqual(third.rows, (Window(10, 20, "c", 2, 30),))
        print(f"c 交付: {third.rows}")
        w.add("east", 20, "q", 1)
        self.assertFalse(w.ack(second.receipt))

        # Complete both sources to 30: gen 0 must reach its cut, then gen 1.
        self.assertEqual(w.advance("west", 30), ())
        self.assertEqual(w.advance("east", 25), ())
        self.assertEqual(w.advance("east", 30, generation=1), ())

        # Confirm the batches still in flight, then drain the rest in order.
        self.assertTrue(w.ack(first.receipt))
        self.assertTrue(w.ack(third.receipt))
        self.assertIsNone(w.retry(first.receipt))

        rest = []
        while True:
            batch = w.poll(2)
            if batch is None:
                break
            rest.extend(batch.rows)
            self.assertTrue(w.ack(batch.receipt))
        print(f"末窗交付: {rest}")
        self.assertEqual(rest, [
            Window(10, 20, "x", 1, 1),
            Window(10, 20, "y", 1, 2),
            Window(20, 30, "d", 1, 19),
            Window(20, 30, "q", 1, 1),
            Window(20, 30, "s", 1, 9),
        ])
        self.assertNotIn("z", [row.key for row in rest])
        self.assertNotIn(99, [row.total for row in rest])
        self.assertIsNone(w.poll(1))

    def test_poll_prefix_budget_and_out_of_order_ack(self):
        w = Windows(["s"], 10, pending_limit=20, delivery_limit=3)
        for key, tick in [("b", 1), ("a", 2), ("c", 12), ("a", 11)]:
            w.add("s", tick, key, 1)
        w.advance("s", 20)
        # Prefix order is (start, key); budget caps the batch at 3 rows.
        batch = w.poll(99)
        self.assertEqual(batch.receipt, 1)
        self.assertEqual([(r.start, r.key) for r in batch.rows],
                         [(0, "a"), (0, "b"), (10, "a")])
        self.assertIsNone(w.poll(1))          # budget fully spent
        # Retrying consumes no budget and keeps the same content.
        self.assertEqual(w.retry(1), batch)
        self.assertIsNone(w.poll(1))
        # Acknowledgements may arrive out of order.
        self.assertTrue(w.ack(1))
        self.assertFalse(w.ack(1))
        self.assertIsNone(w.retry(1))
        second = w.poll(1)
        self.assertEqual(second.receipt, 2)    # receipts still consecutive
        self.assertEqual(second.rows, (Window(10, 20, "c", 1, 1),))
        self.assertIsNone(w.poll(1))
        self.assertTrue(w.ack(2))
        # A rejected poll never consumes a receipt or changes capacity.
        with self.assertRaises(ValueError):
            w.poll(0)
        with self.assertRaises(KeyError):
            w.retry(99)
        self.assertIsNone(w.poll(1))

    def test_delivery_validation(self):
        with self.assertRaises(ValueError):
            Windows(["s"], 10, delivery_limit=1)
        with self.assertRaises(ValueError):
            Windows(["s"], 10, pending_limit=2, delivery_limit=0)
        with self.assertRaises(ValueError):
            Windows(["s"], 10, pending_limit=2, delivery_limit=True)
        for w in (Windows(["s"], 10), Windows(["s"], 10, pending_limit=2)):
            for call in (lambda: w.poll(1), lambda: w.retry(1), lambda: w.ack(1)):
                with self.assertRaises(ValueError):
                    call()
        d = Windows(["s"], 10, pending_limit=2, delivery_limit=2)
        for bad in (True, 0, -1, 65_537, 1.5, "1"):
            with self.assertRaises(ValueError):
                d.poll(bad)
        for bad in (True, 0, -1, 1.5, "1"):
            with self.assertRaises(ValueError):
                d.retry(bad)
            with self.assertRaises(ValueError):
                d.ack(bad)
        for never in (1, 2, 65_537):
            with self.assertRaises(KeyError):
                d.retry(never)
            with self.assertRaises(KeyError):
                d.ack(never)

    def test_large_key_batch_delivered_once_in_order(self):
        w = Windows(["s"], 10, pending_limit=32_768, delivery_limit=1)
        for i in range(32_767, -1, -1):
            w.add("s", i % 10, f"k{i:05d}", i)
        w.advance("s", 10)
        received = []
        start = time.perf_counter()
        while True:
            batch = w.poll(1)
            if batch is None:
                break
            received.extend(batch.rows)
            w.ack(batch.receipt)
        elapsed = time.perf_counter() - start
        self.assertLess(elapsed, 8.0)
        keys = [row.key for row in received]
        self.assertEqual(len(keys), 32_768)
        self.assertEqual(keys, sorted(keys))
        self.assertEqual(len(set(keys)), 32_768)
        print(f"32,768 行交付耗时 {elapsed:.3f}s")

    def test_long_lived_batch_history_stays_bounded(self):
        # One tiny operator: the first batch stays unconfirmed, while 40,000
        # single-row windows are advanced, claimed and acknowledged in turn.
        w = Windows(["s"], 1, pending_limit=2, delivery_limit=2)
        w.add("s", 0, "k", 1)
        w.advance("s", 1)
        first = w.poll(1)
        self.assertEqual(first, DeliveryBatch(1, (Window(0, 1, "k", 1, 1),)))

        tracemalloc.start()
        try:
            baseline = tracemalloc.get_traced_memory()[0]
            last = None
            for tick in range(1, 40_001):
                if last is not None:
                    self.assertTrue(w.ack(last.receipt))
                w.add("s", tick, "k", 1)
                w.advance("s", tick + 1)
                last = w.poll(1)
                self.assertIsNotNone(last)
            self.assertIsNone(w.poll(1))
            self.assertTrue(w.ack(last.receipt))
            current = tracemalloc.get_traced_memory()[0]
        finally:
            tracemalloc.stop()

        self.assertLess(current - baseline, 1024 * 1024)
        self.assertEqual(w.retry(first.receipt), first)   # first batch verbatim
        self.assertIsNone(w.retry(last.receipt))          # latest acked batch
        self.assertFalse(w.ack(last.receipt))
        self.assertTrue(w.ack(first.receipt))

if __name__ == "__main__":
    unittest.main()