import unittest

from windows import LateEvent, Window, Windows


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
