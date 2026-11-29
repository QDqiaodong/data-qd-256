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
    SessionFull,
    SessionWindows,
    Window,
)


def finish_old(w, source, old_generation, cut, new_generation, mark):
    """Drive an old generation to its cut and the new one to ``mark``."""
    w.advance(source, cut, generation=old_generation)
    w.advance(source, mark, generation=new_generation)


class SessionConstructionTest(unittest.TestCase):
    def make(self, **overrides):
        args = dict(pending_limit=4, open_limit=2, delivery_limit=2)
        args.update(overrides)
        return SessionWindows(["west", "east"], 4, **args)

    def test_gap_validation(self):
        for bad in (True, False, 0, -1, 1_000_001, 1.5, "4"):
            with self.assertRaises(ValueError):
                SessionWindows(["s"], bad, pending_limit=1,
                               open_limit=1, delivery_limit=1)

    def test_limit_validation_rejects_bools(self):
        for name, valid in (("pending_limit", 4), ("open_limit", 2),
                            ("delivery_limit", 2)):
            for bad in (True, False, 0, -1, 65_537, 1.5, "1"):
                with self.assertRaises(ValueError):
                    self.make(**{name: bad})
            self.make(**{name: valid})

    def test_sources_validation(self):
        for names in ([], ["a", "a"], [""], [f"s{i}" for i in range(33)]):
            with self.assertRaises(ValueError):
                SessionWindows(names, 4, pending_limit=1,
                               open_limit=1, delivery_limit=1)

    def test_input_validation_matches_windows_conventions(self):
        w = self.make()
        for call in (lambda: w.add("nope", 0, "k", 1),
                     lambda: w.advance("nope", 0),
                     lambda: w.handoff("nope", 0, 1)):
            with self.assertRaises(KeyError):
                call()
        for bad in (True, -1, 1.5, "0"):
            with self.assertRaises(ValueError):
                w.add("west", 0, "k", 1, generation=bad)
            with self.assertRaises(ValueError):
                w.advance("west", 0, generation=bad)
        with self.assertRaises(InactiveGeneration):
            w.add("west", 0, "k", 1, generation=1)
        for bad in (True, 1.5, "1"):
            with self.assertRaises(ValueError):
                w.add("west", bad, "k", 1)
        with self.assertRaises(ValueError):
            w.add("west", 0, "k", True)
        with self.assertRaises(ValueError):
            w.add("west", 0, "", 1)

        w.advance("west", 5)
        w.add("west", 5, "k", 1)
        with self.assertRaises(LateEvent):
            w.add("west", 4, "k", 1)

    def test_generation_interval_and_handoff_rules(self):
        w = self.make()
        w.handoff("west", 0, 10)
        with self.assertRaises(OutsideGeneration):
            w.add("west", 10, "k", 1)
        with self.assertRaises(OutsideGeneration):
            w.add("west", 9, "k", 1, generation=1)
        w.advance("west", 10)
        with self.assertRaises(InactiveGeneration):
            w.add("west", 9, "k", 1)
        with self.assertRaises(InactiveGeneration):
            w.handoff("west", 5, 20)
        with self.assertRaises(InactiveGeneration):
            w.handoff("west", 0, 20)

    def test_delivery_validation(self):
        w = self.make()
        for bad in (True, 0, -1, 65_537, 1.5):
            with self.assertRaises(ValueError):
                w.poll(bad)
        for bad in (True, 0, -1, 1.5):
            with self.assertRaises(ValueError):
                w.retry(bad)
            with self.assertRaises(ValueError):
                w.ack(bad)
        for receipt in (1, 99):
            with self.assertRaises(KeyError):
                w.retry(receipt)
            with self.assertRaises(KeyError):
                w.ack(receipt)
        self.assertIsNone(w.poll(1))

    def test_handoff_limit(self):
        w = SessionWindows(["s"], 4, pending_limit=16,
                           open_limit=16, delivery_limit=4)
        for cut in range(10, 80, 10):
            self.assertEqual(w.handoff("s", cut // 10 - 1, cut), cut // 10)
        with self.assertRaises(HandoffLimit):
            w.handoff("s", 7, 80)


class SessionShapeTest(unittest.TestCase):
    def test_gap_partitions_ticks_into_sessions(self):
        w = SessionWindows(["s"], 4, pending_limit=16,
                           open_limit=8, delivery_limit=8)
        # Ticks 1 and 9 differ by 8 > gap: two sessions once sealed.
        w.add("s", 1, "k", 2)
        w.add("s", 9, "k", 3)
        self.assertEqual(w._open_count, 2)
        w.advance("s", 14)
        rows = _drain(w, 8)
        self.assertEqual(rows, [
            Window(1, 6, "k", 1, 2),
            Window(9, 14, "k", 1, 3),
        ])

    def test_out_of_order_event_bridges_two_sessions(self):
        w = SessionWindows(["s"], 4, pending_limit=16,
                           open_limit=8, delivery_limit=8)
        w.add("s", 1, "k", 2)
        w.add("s", 9, "k", 3)
        self.assertEqual(w._open_count, 2)
        w.add("s", 5, "k", 7)       # connects 1..5..9 transitively
        self.assertEqual(w._open_count, 1)
        w.advance("s", 14)
        self.assertEqual(_drain(w, 8), [Window(1, 14, "k", 3, 12)])

    def test_distinct_keys_count_as_independent_sessions(self):
        w = SessionWindows(["s"], 4, pending_limit=16,
                           open_limit=8, delivery_limit=8)
        w.add("s", 1, "a", 1)
        w.add("s", 1, "b", 1)
        self.assertEqual(w._open_count, 2)
        w.advance("s", 6)
        rows = _drain(w, 8)
        self.assertEqual(rows, [
            Window(1, 6, "a", 1, 1),
            Window(1, 6, "b", 1, 1),
        ])

    def test_slot_overlay_counts_exactly_without_new_sessions(self):
        w = SessionWindows(["a", "b"], 4, pending_limit=16,
                           open_limit=4, delivery_limit=4)
        w.add("a", 10, "k", 2)
        w.add("b", 10, "k", 3)        # different source, same tick
        w.add("a", 10, "k", 4)        # same slot again
        w.add("b", 12, "k", 5)
        self.assertEqual(w._open_count, 1)
        w.advance("a", 17)
        w.advance("b", 17)
        self.assertEqual(_drain(w, 4), [Window(10, 17, "k", 4, 14)])

    def test_watermark_line_event_still_extends_the_session(self):
        w = SessionWindows(["s"], 4, pending_limit=8,
                           open_limit=4, delivery_limit=4)
        w.add("s", 0, "k", 1)
        self.assertEqual(w.advance("s", 4), ())   # end is 5, still open
        self.assertEqual(w._ready_count, 0)
        w.add("s", 4, "k", 2)                     # diff == gap, joins
        w.advance("s", 9)
        self.assertEqual(_drain(w, 4), [Window(0, 9, "k", 2, 3)])

    def test_negative_ticks_extend_then_seal(self):
        w = SessionWindows(["s"], 4, pending_limit=8,
                           open_limit=4, delivery_limit=4)
        w.add("s", -1, "k", 5)
        w.advance("s", 3)
        self.assertIsNone(w.poll(1))
        w.add("s", 3, "k", 6)
        w.advance("s", 8)
        self.assertEqual(_drain(w, 4), [Window(-1, 8, "k", 2, 11)])

    def test_slow_source_holds_sealing(self):
        w = SessionWindows(["a", "b"], 4, pending_limit=8,
                           open_limit=4, delivery_limit=4)
        w.add("a", 0, "k", 1)
        w.advance("a", 100)
        self.assertIsNone(w.poll(1))
        w.add("b", 4, "k", 2)
        w.advance("b", 9)
        self.assertEqual(_drain(w, 4), [Window(0, 9, "k", 2, 3)])

    def test_gap_one_splits_on_a_two_tick_gap(self):
        w = SessionWindows(["s"], 1, pending_limit=8,
                           open_limit=4, delivery_limit=4)
        w.add("s", 0, "k", 1)
        w.add("s", 1, "k", 2)
        w.add("s", 3, "k", 4)
        w.advance("s", 5)
        self.assertEqual(_drain(w, 4), [
            Window(0, 3, "k", 2, 3),
            Window(3, 5, "k", 1, 4),
        ])

    def test_big_integers_and_negative_totals_stay_exact(self):
        big = 10 ** 30
        w = SessionWindows(["s"], 100, pending_limit=4,
                           open_limit=4, delivery_limit=4)
        w.add("s", big, "k", big)
        w.add("s", big + 50, "k", big)
        w.advance("s", big + 200)
        self.assertEqual(w.poll(4).rows,
                         (Window(big, big + 151, "k", 2, 2 * big),))

        w = SessionWindows(["s"], 4, pending_limit=4,
                           open_limit=4, delivery_limit=4)
        w.add("s", 0, "k", -100)
        w.add("s", 1, "k", 30)
        w.advance("s", 6)
        self.assertEqual(w.poll(4).rows, (Window(0, 6, "k", 2, -70),))

    def test_keys_without_events_never_emit(self):
        w = SessionWindows(["a", "b"], 4, pending_limit=4,
                           open_limit=4, delivery_limit=4)
        w.advance("a", 1000)
        w.advance("b", 1000)
        self.assertIsNone(w.poll(1))
        self.assertEqual(w._keys, {})
        self.assertIsNone(w._candidates)


class SessionCapacityTest(unittest.TestCase):
    def test_session_full_is_atomic_and_extending_stays_allowed(self):
        w = SessionWindows(["a", "b"], 4, pending_limit=8,
                           open_limit=1, delivery_limit=1)
        w.add("a", 0, "k", 1)
        with self.assertRaises(SessionFull):
            w.add("b", 100, "z", 1)
        self.assertNotIn("z", w._keys)
        self.assertEqual(len(w._slots), 1)
        self.assertEqual(w._open_count, 1)
        # Filling an existing session never raises SessionFull.
        w.add("b", 4, "k", 2)
        w.add("a", 0, "k", 9)
        self.assertEqual(w._open_count, 1)

    def test_buffer_full_is_atomic(self):
        w = SessionWindows(["a", "b"], 4, pending_limit=2,
                           open_limit=8, delivery_limit=1)
        w.add("a", 0, "k", 1)
        w.add("b", 1, "k", 2)
        with self.assertRaises(BufferFull):
            w.add("b", 50, "q", 1)
        self.assertNotIn("q", w._keys)
        self.assertEqual(len(w._slots), 2)
        # Existing slots keep accepting events.
        w.add("a", 0, "k", 3)

    def test_sealing_frees_open_budget_while_slots_still_pending(self):
        w = SessionWindows(["s"], 4, pending_limit=5,
                           open_limit=2, delivery_limit=1)
        w.add("s", -1, "k", 5)
        w.advance("s", 3)
        w.add("s", 3, "k", 6)
        w.advance("s", 8)                          # seals, row not claimed
        self.assertEqual(w._ready_count, 1)
        self.assertEqual(w._open_count, 0)
        w.add("s", 100, "z", 9)                    # new session fits
        self.assertEqual(w._open_count, 1)
        # The sealed row's two backing slots plus the new session's slot.
        self.assertEqual(len(w._slots), 3)

    def test_handoff_split_may_exceed_open_limit_then_blocks_growth(self):
        w = SessionWindows(["west", "east"], 4,
                           pending_limit=4, open_limit=1, delivery_limit=1)
        w.add("west", 1, "k", 2)
        w.add("east", 5, "k", 7)
        w.add("west", 9, "k", 3)
        w.advance("west", 20)
        w.advance("east", 5)
        new_generation = w.handoff("east", 0, 5)
        self.assertEqual(w._open_count, 2)         # over limit, allowed
        with self.assertRaises(SessionFull):
            w.add("east", 5, "y", 1, generation=new_generation)
        # Zero-delta input into an existing tick is still accepted.
        w.add("east", 9, "k", 4, generation=new_generation)


class SessionHandoffTest(unittest.TestCase):
    def test_revoking_sole_bridge_splits_then_rebridges(self):
        w = SessionWindows(["a", "b"], 4, pending_limit=16,
                           open_limit=4, delivery_limit=4)
        w.add("a", 0, "k", 1)
        w.add("a", 4, "k", 1)
        w.add("b", 8, "k", 1)
        new_generation = w.handoff("a", 0, 4)     # a's tick 4 revoked
        self.assertEqual(w._open_count, 2)
        w.add("a", 4, "k", 9, generation=new_generation)
        self.assertEqual(w._open_count, 1)
        finish_old(w, "a", 0, 4, new_generation, 13)
        w.advance("b", 13)
        self.assertEqual(_drain(w, 4), [Window(0, 13, "k", 3, 11)])

    def test_parallel_source_keeps_connection_after_revoke(self):
        w = SessionWindows(["a", "b"], 4, pending_limit=16,
                           open_limit=4, delivery_limit=4)
        w.add("a", 0, "k", 1)
        w.add("a", 4, "k", 2)
        w.add("b", 4, "k", 20)
        new_generation = w.handoff("a", 0, 4)
        self.assertEqual(w._open_count, 1)
        finish_old(w, "a", 0, 4, new_generation, 9)
        w.advance("b", 9)
        self.assertEqual(_drain(w, 4), [Window(0, 9, "k", 2, 21)])

    def test_revoke_removes_whole_session_and_open_accounting(self):
        w = SessionWindows(["a", "b"], 4, pending_limit=16,
                           open_limit=4, delivery_limit=4)
        w.add("a", 0, "k", 1)
        w.add("a", 100, "z", 1)
        self.assertEqual(w._open_count, 2)
        w.handoff("a", 0, 50)                      # z's sole tick revoked
        self.assertEqual(w._open_count, 1)
        self.assertNotIn("z", w._keys)
        self.assertIn("k", w._keys)

    def test_sealed_row_survives_later_handoff(self):
        w = SessionWindows(["s"], 4, pending_limit=8,
                           open_limit=4, delivery_limit=1)
        w.add("s", 0, "k", 1)
        w.advance("s", 5)
        first = w.poll(1)
        w.ack(first.receipt)
        w.add("s", 10, "k", 2)
        w.advance("s", 15)
        w.handoff("s", 0, 20)
        backing = ("s", 0, 10, "k")
        self.assertIn(backing, w._slots)          # still pending, unclaimed
        second = w.poll(1)
        self.assertEqual(second.rows, (Window(10, 15, "k", 1, 2),))
        self.assertNotIn(backing, w._slots)       # poll released it


class SessionDeliveryTest(unittest.TestCase):
    def test_prefix_budget_retry_and_out_of_order_ack(self):
        w = SessionWindows(["s"], 4, pending_limit=32,
                           open_limit=32, delivery_limit=3)
        for key, tick in [("b", 1), ("a", 2), ("c", 12), ("a", 11)]:
            w.add("s", tick, key, 1)
        w.advance("s", 20)
        first = w.poll(99)
        self.assertEqual(first.receipt, 1)
        self.assertEqual(len(first.rows), 3)
        self.assertIsNone(w.poll(1))
        self.assertEqual(w.retry(1), first)
        self.assertTrue(w.ack(1))
        self.assertFalse(w.ack(1))
        self.assertIsNone(w.retry(1))
        second = w.poll(1)
        self.assertEqual(second.receipt, 2)
        self.assertEqual(second.rows, (Window(12, 17, "c", 1, 1),))
        w.ack(2)
        self.assertIsNone(w.poll(1))

    def test_rows_ordered_by_end_start_key_across_batches(self):
        w = SessionWindows(["s"], 4, pending_limit=32,
                           open_limit=32, delivery_limit=1)
        w.add("s", 1, "b", 1)
        w.add("s", 1, "a", 1)
        w.add("s", 20, "a", 1)
        w.advance("s", 25)
        rows = _drain(w, 1)
        self.assertEqual([(r.end, r.start, r.key) for r in rows],
                         sorted((r.end, r.start, r.key) for r in rows))
        self.assertEqual([r.key for r in rows[:2]], ["a", "b"])

    def test_tied_end_breaks_on_start_then_key(self):
        w = SessionWindows(["s"], 4, pending_limit=16,
                           open_limit=16, delivery_limit=8)
        w.add("s", 10, "z", 1)
        w.add("s", 10, "a", 1)
        w.add("s", 0, "m", 1)
        w.add("s", 11, "n", 1)
        w.advance("s", 16)
        self.assertEqual(
            [(r.end, r.start, r.key) for r in _drain(w, 8)],
            [(5, 0, "m"), (15, 10, "a"), (15, 10, "z"), (16, 11, "n")])

    def test_advance_records_progress_while_delivery_blocked(self):
        w = SessionWindows(["s"], 4, pending_limit=8,
                           open_limit=4, delivery_limit=1)
        w.add("s", 0, "k", 1)
        w.advance("s", 5)
        first = w.poll(1)                         # budget now spent, unacked
        self.assertIsNotNone(first)
        self.assertIsNone(w.poll(1))
        # More progress still records and seals even though delivery is stuck.
        w.add("s", 10, "k", 2)
        self.assertEqual(w.advance("s", 15), ())
        self.assertEqual(w._ready_count, 1)
        with self.assertRaises(LateEvent):
            w.add("s", 14, "k", 1)
        w.ack(first.receipt)
        self.assertEqual(_drain(w, 1), [Window(10, 15, "k", 1, 2)])


class SessionAcceptanceTest(unittest.TestCase):
    def test_scenario_one_two_runs_and_negative_tick_budget(self):
        def run(third_tick):
            w = SessionWindows(["west", "east"], 4,
                               pending_limit=5, open_limit=2, delivery_limit=1)
            w.add("west", 1, "k", 2)
            w.add("west", 9, "k", 3)
            w.add("east", third_tick, "k", 7)
            try:
                w.add("east", 7, "y", 11)
                outcome = "accepted"
            except SessionFull:
                outcome = "full"
            w.advance("west", 20)
            w.advance("east", 20)
            first = w.poll(1)
            self.assertIsNone(w.poll(1))
            self.assertEqual(w.retry(first.receipt), first)
            w.ack(first.receipt)
            rows = list(first.rows) + _drain(w, 1)
            return outcome, rows

        outcome, rows = run(4)
        self.assertEqual(outcome, "full")
        self.assertEqual(rows, [
            Window(1, 9, "k", 2, 9),
            Window(9, 14, "k", 1, 3),
        ])
        outcome, rows = run(5)
        self.assertEqual(outcome, "accepted")
        self.assertEqual(rows, [
            Window(7, 12, "y", 1, 11),
            Window(1, 14, "k", 3, 12),
        ])

        w = SessionWindows(["s"], 4, pending_limit=5,
                           open_limit=2, delivery_limit=1)
        w.add("s", -1, "k", 5)
        w.advance("s", 3)
        w.add("s", 3, "k", 6)
        w.advance("s", 8)
        self.assertEqual(w._ready_count, 1)
        self.assertEqual(w._open_count, 0)
        w.add("s", 100, "z", 9)
        self.assertEqual(w._open_count, 1)

    def test_scenario_two_handoff_split_capacity_and_retry(self):
        w = SessionWindows(["west", "east"], 4,
                           pending_limit=4, open_limit=1, delivery_limit=1)
        w.add("west", 1, "k", 2)
        w.add("east", 5, "k", 7)
        w.add("west", 9, "k", 3)
        w.advance("west", 20)
        w.advance("east", 5)
        gen = w.handoff("east", 0, 5)
        self.assertEqual(w._open_count, 2)
        with self.assertRaises(SessionFull):
            w.add("east", 5, "y", 1, generation=gen)
        w.add("east", 9, "k", 4, generation=gen)
        self.assertEqual(w.advance("east", 5, generation=gen), ())
        self.assertIsNone(w.poll(1))
        self.assertEqual(w.advance("east", 6, generation=gen), ())

        w.add("east", 6, "k", 7, generation=gen)
        with self.assertRaises(BufferFull):
            w.add("east", 7, "k", 10, generation=gen)
        left = w.poll(1)
        self.assertEqual(left.rows, (Window(1, 6, "k", 1, 2),))
        w.add("east", 7, "k", 10, generation=gen)   # retries after poll

        self.assertEqual(w.advance("east", 13, generation=gen), ())
        self.assertTrue(w.ack(left.receipt))
        self.assertIsNone(w.poll(1))
        self.assertEqual(w.advance("east", 14, generation=gen), ())
        right = w.poll(1)
        self.assertEqual(right.rows, (Window(6, 14, "k", 4, 24),))

        # Variant: west also bridges at tick 5 and survives the handoff.
        w = SessionWindows(["west", "east"], 4,
                           pending_limit=4, open_limit=1, delivery_limit=1)
        w.add("west", 1, "k", 2)
        w.add("east", 5, "k", 7)
        w.add("west", 5, "k", 17)
        w.add("west", 9, "k", 3)
        w.advance("west", 20)
        w.advance("east", 5)
        gen = w.handoff("east", 0, 5)
        self.assertEqual(w._open_count, 1)
        self.assertEqual(sorted(w._slots), [
            ("west", 0, 1, "k"),
            ("west", 0, 5, "k"),
            ("west", 0, 9, "k"),
        ])
        w.advance("east", 14, generation=gen)
        # Handoff revoked only east's tick-5 slot (value 7); west's own
        # tick-5 value 17 keeps the bridge, so one session holds 2+17+3.
        self.assertEqual(w.poll(1).rows, (Window(1, 14, "k", 3, 22),))

    def test_scenario_three_twelve_thousand_bridges_stay_fast(self):
        w = SessionWindows(["west", "east"], 100_000,
                           pending_limit=32_770, open_limit=2, delivery_limit=10)
        for tick in range(16_384):
            w.add("west", tick, "k", 1)
        for tick in range(160_000, 160_000 + 16_384):
            w.add("west", tick, "k", 3)
        w.advance("west", 400_000)
        w.advance("east", 0)

        started = time.perf_counter()
        generation = 0
        for tick in range(60_000, 72_000):
            with self.assertRaises(SessionFull):
                w.add("east", tick, "z", 1, generation=generation)
            w.add("east", tick, "k", 5, generation=generation)
            new_generation = w.handoff("east", generation, tick)
            w.advance("east", tick, generation=generation)
            w.advance("east", tick, generation=new_generation)
            generation = new_generation
        elapsed = time.perf_counter() - started
        self.assertEqual(generation, 12_000)
        self.assertLess(elapsed, 8.0)
        print(f"12,000 次会话桥接/撤销耗时 {elapsed:.3f}s")

        self.assertEqual(len(w._slots), 32_768)
        self.assertEqual(w._open_count, 2)
        w.advance("east", 400_000, generation=generation)
        rows = _drain(w, 10)
        self.assertEqual([(r.start, r.end, r.key, r.count, r.total) for r in rows], [
            (0, 116384, "k", 16384, 16384),
            (160000, 276384, "k", 16384, 49152),
        ])


class SessionBoundedStorageTest(unittest.TestCase):
    def test_repeated_slot_appends_do_not_grow(self):
        w = SessionWindows(["s"], 4, pending_limit=2,
                           open_limit=2, delivery_limit=2)
        tracemalloc.start()
        try:
            baseline = tracemalloc.get_traced_memory()[0]
            for _ in range(100_000):
                w.add("s", 5, "k", 1)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertLess(peak - baseline, 200_000)

    def test_empty_advances_and_finished_sessions_leave_no_residue(self):
        w = SessionWindows(["s"], 4, pending_limit=4,
                           open_limit=4, delivery_limit=4)
        w.add("s", 0, "k", 1)
        w.advance("s", 5)
        batch = w.poll(4)
        w.ack(batch.receipt)
        tracemalloc.start()
        try:
            baseline = tracemalloc.get_traced_memory()[0]
            for tick in range(6, 20_006):
                w.advance("s", tick)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertLess(peak - baseline, 200_000)
        self.assertEqual(w._candidates, None)
        self.assertEqual(w._keys, {})
        self.assertEqual(w._slots, {})

    def test_long_add_seal_poll_ack_lifecycle_stays_bounded(self):
        w = SessionWindows(["s"], 4, pending_limit=4,
                           open_limit=4, delivery_limit=4)
        tracemalloc.start()
        try:
            baseline = tracemalloc.get_traced_memory()[0]
            for tick in range(0, 40_000, 10):
                w.add("s", tick, "k", 1)
                w.advance("s", tick + 5)
                batch = w.poll(4)
                if batch is not None:
                    w.ack(batch.receipt)
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertLess(peak - baseline, 300_000)
        self.assertEqual(w._keys, {})
        self.assertEqual(w._slots, {})
        self.assertEqual(w._batches, {})


def _drain(w, max_rows):
    rows = []
    while True:
        batch = w.poll(max_rows)
        if batch is None:
            return rows
        rows.extend(batch.rows)
        w.ack(batch.receipt)


if __name__ == "__main__":
    unittest.main()
