import time
import tracemalloc
import unittest

from windows import (
    BufferFull,
    LateEvent,
    LateRoute,
    RouteFull,
    RoutedSessionWindows,
    Window,
)


def make(**overrides):
    args = dict(
        initial_routes={"a": "amber", "b": "blue"},
        sinks=["amber", "blue"],
        pending_limit=5,
        open_limit=3,
        route_limit=2,
        delivery_limit=1,
    )
    args.update(overrides)
    return RoutedSessionWindows(["west", "east"], 4, **args)


class RoutedConstructionTest(unittest.TestCase):
    def test_sources_limits_and_sinks(self):
        for bad_sources in ([], ["a", "a"], [""], [f"s{i}" for i in range(33)]):
            with self.assertRaises(ValueError):
                RoutedSessionWindows(
                    bad_sources, 4, initial_routes={"k": "x"}, sinks=["x"],
                    pending_limit=1, open_limit=1, route_limit=1, delivery_limit=1)
        for bad in (True, 0, 1_000_001, 1.5, "4"):
            with self.assertRaises(ValueError):
                RoutedSessionWindows(
                    ["s"], bad, initial_routes={"k": "x"}, sinks=["x"],
                    pending_limit=1, open_limit=1, route_limit=1, delivery_limit=1)
        for name in ("pending_limit", "open_limit", "route_limit", "delivery_limit"):
            for bad in (True, False, 0, -1, 65_537, 1.5, "1"):
                with self.assertRaises(ValueError):
                    make(**{name: bad})
            make(**{name: 1 if name == "route_limit" else 1})

    def test_sink_validation(self):
        for bad_sinks in ([], [""], ["x", "x"], [f"s{i}" for i in range(9)],
                          ["x", None]):
            with self.assertRaises(ValueError):
                RoutedSessionWindows(
                    ["s"], 4, initial_routes={"k": "x"}, sinks=bad_sinks,
                    pending_limit=1, open_limit=1, route_limit=1, delivery_limit=1)

    def test_initial_route_validation(self):
        for bad in ({}, {f"k{i}": "x" for i in range(65)},
                    {"": "x"}, {1: "x"}, {"k": "nope"}, {"k": 3}):
            with self.assertRaises(ValueError):
                RoutedSessionWindows(
                    ["s"], 4, initial_routes=bad, sinks=["x"],
                    pending_limit=1, open_limit=1, route_limit=1, delivery_limit=1)

    def test_unconfigured_key_rejected_after_validation(self):
        w = make()
        with self.assertRaises(KeyError):
            w.add("west", 0, "zzz", 1)
        w.advance("west", 5)
        with self.assertRaises(LateEvent):
            w.add("west", 4, "zzz", 1)      # late check precedes KeyError
        with self.assertRaises(KeyError):
            w.add("west", 5, "zzz", 1)      # only then the route lookup
        with self.assertRaises(KeyError):
            w.set_route("zzz", 1, "amber")
        with self.assertRaises(KeyError):
            w.advance_route("zzz", 1)
        with self.assertRaises(KeyError):
            w.compact_routes("zzz")

    def test_route_validation(self):
        w = make()
        for bad in (True, 1.5, "1", None):
            with self.assertRaises(ValueError):
                w.set_route("a", bad, "amber")
            with self.assertRaises(ValueError):
                w.advance_route("a", bad)
        for sink in ("nope", 4, None, ""):
            with self.assertRaises(KeyError):
                w.set_route("a", 1, sink)
        w.advance_route("a", 10)
        with self.assertRaises(ValueError):
            w.advance_route("a", 9)
        with self.assertRaises(LateRoute):
            w.set_route("a", 9, "blue")
        self.assertIsNone(w.set_route("a", 10, "blue"))
        for bad in (True, 0, 65_537, 1.5):
            with self.assertRaises(ValueError):
                w.poll("amber", bad)
        for bad in (True, 0, -1, 1.5, "1"):
            with self.assertRaises(ValueError):
                w.retry("amber", bad)
            with self.assertRaises(ValueError):
                w.ack("amber", bad)
        for receipt in (1, 99):
            with self.assertRaises(KeyError):
                w.retry("amber", receipt)
            with self.assertRaises(KeyError):
                w.ack("amber", receipt)
        with self.assertRaises(KeyError):
            w.poll("nope", 1)
        with self.assertRaises(KeyError):
            w.retry("nope", 1)
        with self.assertRaises(KeyError):
            w.ack("nope", 1)
        self.assertIsNone(w.poll("amber", 1))
        # Receipts live independently under each sink.
        self.assertEqual(w._sinks["amber"].issued, 0)
        self.assertEqual(w._sinks["blue"].issued, 0)

    def test_route_full_replacement_does_not_consume_budget(self):
        w = make()
        w.set_route("a", 2, "blue")
        w.set_route("a", 4, "amber")
        with self.assertRaises(RouteFull):
            w.set_route("a", 8, "amber")
        w.set_route("a", 2, "amber")        # same effective time, no new slot
        self.assertEqual(w._expl, 2)
        with self.assertRaises(RouteFull):
            w.set_route("a", 8, "blue")


class RoutedAcceptanceOneTest(unittest.TestCase):
    def test_full_scenario(self):
        w = make()
        # a on west (1,2), east (2,5), east (6,7), west (10,11); b on west 10.
        w.add("west", 1, "a", 2)
        w.add("east", 2, "a", 5)
        w.add("east", 6, "a", 7)
        w.add("west", 10, "a", 11)
        w.add("west", 10, "b", 13)

        w.set_route("a", 2, "blue")
        w.set_route("a", 4, "blue")
        with self.assertRaises(RouteFull):
            w.set_route("a", 8, "amber")

        w.advance("west", 5)
        w.advance("east", 5)
        w.advance_route("a", 5)

        self.assertEqual(w.compact_routes("a"), (2, 4))
        # The same configuration that was refused now fits: retry succeeds.
        w.set_route("a", 8, "amber")
        self.assertEqual(w._expl, 1)
        w.set_route("a", 8, "amber")       # replacing it stays free too
        self.assertEqual(w._expl, 1)
        # Nothing deliverable yet and no slot freed by route compaction.
        self.assertIsNone(w.poll("amber", 1))
        self.assertIsNone(w.poll("blue", 1))
        self.assertEqual(len(w._slots), 5)
        with self.assertRaises(BufferFull):
            w.add("west", 6, "b", 1)

        # east generation 0 hands off at 6 and revokes its tick-6 value 7.
        new_gen = w.handoff("east", 0, 6)
        self.assertEqual(new_gen, 1)
        w.add("east", 6, "a", 17, generation=1)
        self.assertEqual(len(w._slots), 5)

        w.advance("west", 15)
        w.advance("east", 15, generation=1)
        # Old east generation has only reached 5, not its cut at 6: no seal.
        self.assertIsNone(w.poll("amber", 1))
        self.assertIsNone(w.poll("blue", 1))

        w.advance("east", 6)                # old generation catches up
        w.advance_route("a", 10)
        w.advance_route("b", 11)

        blue_first = w.poll("blue", 1)
        self.assertIsNotNone(blue_first)
        self.assertEqual(blue_first.receipt, 1)
        self.assertEqual(blue_first.rows, (Window(10, 15, "b", 1, 13),))
        self.assertIsNone(w.poll("amber", 1))     # a's watermark is only 10

        w.advance_route("a", 11)
        amber_first = w.poll("amber", 1)
        self.assertIsNotNone(amber_first)
        self.assertEqual(amber_first.receipt, 1)
        self.assertEqual(amber_first.rows, (Window(1, 15, "a", 2, 13),))
        # blue still owes its unacked b row, so it cannot take a's row yet.
        self.assertIsNone(w.poll("blue", 1))

        # Claiming amber's a row released exactly its two input slots.
        self.assertEqual(len(w._slots), 2)
        self.assertTrue(w.ack("blue", blue_first.receipt))
        self.assertEqual(len(w._slots), 2)        # ack never frees input slots

        blue_second = w.poll("blue", 1)
        self.assertIsNotNone(blue_second)
        self.assertEqual(blue_second.receipt, 2)
        self.assertEqual(blue_second.rows, (Window(1, 15, "a", 2, 22),))
        self.assertEqual(len(w._slots), 0)

        # Retries and acknowledgements stay per-sink and independent.
        self.assertEqual(w.retry("amber", amber_first.receipt), amber_first)
        self.assertEqual(w.retry("blue", blue_second.receipt), blue_second)
        self.assertTrue(w.ack("amber", amber_first.receipt))
        self.assertFalse(w.ack("amber", amber_first.receipt))
        self.assertIsNone(w.retry("amber", amber_first.receipt))
        self.assertTrue(w.ack("blue", blue_second.receipt))
        self.assertIsNone(w.poll("amber", 1))
        self.assertIsNone(w.poll("blue", 1))

    def test_compaction_preserves_route_when_session_shape_changes(self):
        # A wide gap keeps one session open across the compaction boundary.
        w = RoutedSessionWindows(
            ["west"], 10, initial_routes={"a": "amber"}, sinks=["amber", "blue"],
            pending_limit=8, open_limit=4, route_limit=8, delivery_limit=4)
        w.add("west", 1, "a", 2)
        w.add("west", 9, "a", 5)
        w.set_route("a", 5, "blue")
        w.advance_route("a", 6)
        w.advance("west", 6)
        self.assertEqual(w.compact_routes("a"), (5,))   # tick 1 frozen amber
        w.add("west", 6, "a", 7)                        # extends the open session
        w.advance_route("a", 10)
        w.advance("west", 21)                           # seals [1,21)
        amber = w.poll("amber", 4)
        blue = w.poll("blue", 4)
        self.assertEqual(amber.rows, (Window(1, 20, "a", 1, 2),))
        self.assertEqual(blue.rows, (Window(1, 20, "a", 2, 12),))

    def test_compaction_keeps_routes_after_handoff_split(self):
        w = RoutedSessionWindows(
            ["a", "b"], 4, initial_routes={"k": "amber"}, sinks=["amber", "blue"],
            pending_limit=16, open_limit=8, route_limit=8, delivery_limit=8)
        w.add("a", 0, "k", 1)
        w.add("a", 4, "k", 1)
        w.add("b", 8, "k", 1)
        w.set_route("k", 2, "blue")
        w.advance_route("k", 3)
        w.advance("a", 3)
        w.advance("b", 3)
        self.assertEqual(w.compact_routes("k"), (2,))    # boundary 3
        # Tick 4 (blue) was frozen; revoking it briefly splits the session but
        # the refill at 4 re-bridges it. Tick 0 stays amber, 4 and 8 stay blue.
        new_generation = w.handoff("a", 0, 4)
        w.add("a", 4, "k", 9, generation=new_generation)
        w.advance("a", 4)
        w.advance("a", 13, generation=new_generation)
        w.advance("b", 13)
        w.advance_route("k", 13)
        amber = w.poll("amber", 8)
        blue = w.poll("blue", 8)
        self.assertEqual(amber.rows, (Window(0, 13, "k", 1, 1),))
        self.assertEqual(blue.rows, (Window(0, 13, "k", 2, 10),))

    def test_repeated_compaction_stays_bounded(self):
        w = RoutedSessionWindows(
            ["west"], 1, initial_routes={"a": "amber"}, sinks=["amber", "blue"],
            pending_limit=4, open_limit=4, route_limit=65_536, delivery_limit=1)
        w.add("west", 0, "a", 1)
        w.advance("west", 1)
        tracemalloc.start()
        try:
            baseline = tracemalloc.get_traced_memory()[0]
            for tick in range(1, 20_000):
                w.set_route("a", tick, "blue" if tick % 2 else "amber")
                w.advance("west", tick + 1)
                w.advance_route("a", tick + 1)
                self.assertEqual(w.compact_routes("a"), (tick,))
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        self.assertLess(peak - baseline, 300_000)


class RoutedAcceptanceTwoTest(unittest.TestCase):
    def test_long_session_ten_thousand_route_changes(self):
        w = RoutedSessionWindows(
            ["west", "east"], 1, initial_routes={"a": "amber"},
            sinks=["amber", "blue"], pending_limit=32_768, open_limit=4,
            route_limit=1, delivery_limit=32_769)
        for tick in range(32_768):
            w.add("west", tick, "a", 1)
        w.advance("west", 32_769)
        w.advance("east", 0)
        w.advance_route("a", 0)

        started = time.perf_counter()
        for t in range(10_000):
            w.set_route("a", t, "amber")
            w.set_route("a", t, "amber" if t % 2 == 0 else "blue")
            w.advance("east", t + 1)
            w.advance_route("a", t + 1)
            self.assertEqual(w.compact_routes("a"), (t,))
        elapsed = time.perf_counter() - started
        self.assertLess(elapsed, 8.0)
        print(f"10,000 次配置/推进/回收耗时 {elapsed:.3f}s")

        w.advance_route("a", 32_768)
        w.advance("east", 32_769)
        amber = w.poll("amber", 65_536)
        self.assertEqual(amber.rows, (Window(0, 32_769, "a", 5_000, 5_000),))
        # poll is strictly per sink: blue was never claimable from amber's call.
        blue = w.poll("blue", 65_536)
        self.assertEqual(blue.rows, (Window(0, 32_769, "a", 27_768, 27_768),))


if __name__ == "__main__":
    unittest.main()


class RoutedOrderingAndQuotaTest(unittest.TestCase):
    def test_earlier_session_eligible_later_can_follow_claimed_rows(self):
        w = RoutedSessionWindows(
            ["s"], 4, initial_routes={"a": "amber", "b": "amber"},
            sinks=["amber"], pending_limit=16, open_limit=8,
            route_limit=8, delivery_limit=8)
        w.add("s", 1, "a", 1)         # session [1,6)
        w.add("s", 20, "b", 2)        # session [20,25)
        w.advance_route("b", 21)
        w.advance("s", 26)            # both sealed by source, b eligible
        first = w.poll("amber", 8)
        self.assertEqual(first.rows, (Window(20, 25, "b", 1, 2),))
        w.ack("amber", first.receipt)
        # a becomes eligible later and may follow the already-claimed row.
        w.advance_route("a", 6)
        self.assertEqual(w.poll("amber", 8).rows, (Window(1, 6, "a", 1, 1),))

    def test_two_sinks_share_one_global_session(self):
        w = RoutedSessionWindows(
            ["s"], 4, initial_routes={"a": "amber"},
            sinks=["amber", "blue"], pending_limit=16, open_limit=8,
            route_limit=8, delivery_limit=8)
        w.add("s", 1, "a", 1)
        w.add("s", 4, "a", 2)         # gap fits: same live session
        w.set_route("a", 4, "blue")
        w.advance_route("a", 5)
        w.advance("s", 9)
        amber = w.poll("amber", 8)
        blue = w.poll("blue", 8)
        self.assertEqual(amber.rows, (Window(1, 9, "a", 1, 1),))
        self.assertEqual(blue.rows, (Window(1, 9, "a", 1, 2),))
        self.assertEqual(amber.rows[0].start, blue.rows[0].start)
        self.assertEqual(amber.rows[0].end, blue.rows[0].end)

    def test_poll_only_releases_claimed_sinks_slots(self):
        w = RoutedSessionWindows(
            ["s"], 4, initial_routes={"a": "amber"},
            sinks=["amber", "blue"], pending_limit=8, open_limit=8,
            route_limit=8, delivery_limit=8)
        w.add("s", 1, "a", 1)         # amber
        w.add("s", 4, "a", 2)         # blue (same session)
        w.set_route("a", 4, "blue")
        w.advance_route("a", 5)
        w.advance("s", 9)
        self.assertEqual(len(w._slots), 2)
        amber = w.poll("amber", 8)
        self.assertEqual(amber.rows, (Window(1, 9, "a", 1, 1),))
        self.assertEqual(len(w._slots), 1)      # blue's tick-4 slot still holds
        blue = w.poll("blue", 8)
        self.assertEqual(blue.rows, (Window(1, 9, "a", 1, 2),))
        self.assertEqual(len(w._slots), 0)
