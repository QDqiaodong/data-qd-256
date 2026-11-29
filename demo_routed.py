"""Minimal RoutedSessionWindows example.

Two callers keep going even when the route budget is exhausted or one sink
falls behind: the publisher retries the same change after compacting, and the
collector keeps advancing watermarks (which never blocks on delivery).
"""

from windows import RouteFull, RoutedSessionWindows


def main():
    w = RoutedSessionWindows(
        ["west", "east"], 4,
        initial_routes={"a": "amber", "b": "blue"},
        sinks=["amber", "blue"],
        pending_limit=5, open_limit=3, route_limit=2, delivery_limit=1)

    # A single logical activity for "a" spans both sources (ticks 1..11) and
    # "b" is another activity.
    w.add("west", 1, "a", 2)
    w.add("east", 2, "a", 5)
    w.add("east", 6, "a", 7)
    w.add("west", 10, "a", 11)
    w.add("west", 10, "b", 13)

    # Reassign "a" at ticks 2 and 4 to blue: that spends the whole route budget.
    w.set_route("a", 2, "blue")
    w.set_route("a", 4, "blue")
    try:
        w.set_route("a", 8, "amber")
    except RouteFull as error:
        print(f"配置额度已满 -> {error}")

    # Both sources report progress and "a" promises its config is settled to 5.
    w.advance("west", 5)
    w.advance("east", 5)
    w.advance_route("a", 5)

    # The publisher reclaims the two changes below min(progress, config) = 5,
    # which returns the route budget, and then retries the refused change.
    reclaimed = w.compact_routes("a")
    print(f"回收的配置时刻 {reclaimed}")
    w.set_route("a", 8, "amber")
    print("额度回收后同一配置重试成功")

    # The activity is still open: handoff east at 6 revokes the tick-6 value 7,
    # and the new generation refills it with 17, reconnecting the activity.
    generation = w.handoff("east", 0, 6)
    w.add("east", 6, "a", 17, generation=generation)

    # Reaching 15 is not enough while east's old generation is still short of
    # its cut at 6; once it catches up the session seals but still waits for
    # the per-key config watermark to pass its last tick.
    w.advance("west", 15)
    w.advance("east", 15, generation=generation)
    print("旧代次未到切点，暂不可领取")
    w.advance("east", 6)

    w.advance_route("a", 10)
    w.advance_route("b", 11)
    # b's activity is ready first; "a" must wait until its config passes 11.
    batch = w.poll("blue", 1)
    print(f"blue 先领到 {batch.rows}")
    w.ack("blue", batch.receipt)
    w.advance_route("a", 11)
    batch = w.poll("amber", 1)
    print(f"amber 领到 {batch.rows}")
    w.ack("amber", batch.receipt)

    # A sink that fell behind is simply polled later with its own receipts; a
    # full route budget never blocks fact ingestion or progress reporting.
    batch = w.poll("blue", 1)
    print(f"blue 再领到 {batch.rows}")
    w.ack("blue", batch.receipt)
    print("两端会话内容与配置回收如上，且输入槽已随领取归还")


if __name__ == "__main__":
    main()
