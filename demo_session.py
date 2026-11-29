"""Minimal SessionWindows example: handling SessionFull and BufferFull."""

from windows import BufferFull, SessionFull, SessionWindows


def main():
    w = SessionWindows(["west", "east"], 4,
                       pending_limit=6, open_limit=2, delivery_limit=1)
    # Ticks 1 and 9 differ by 8 > gap 4, so k already has two open sessions.
    w.add("west", 1, "k", 2)
    w.add("west", 9, "k", 3)

    # y would open a brand-new third session beyond the open_limit.
    try:
        w.add("east", 7, "y", 11)
    except SessionFull as error:
        print(f"开放会话已满 -> {error}")

    # Fill every input slot with events inside the two existing sessions,
    # which neither bridges them nor opens another session.
    w.add("west", 2, "k", 1)
    w.add("west", 3, "k", 1)
    w.add("west", 10, "k", 1)
    w.add("west", 11, "k", 1)

    # A distinct (source, generation, tick, key) now has no pending slot.
    try:
        w.add("east", 16, "q", 1)
    except BufferFull as error:
        print(f"输入槽已满 -> {error}")

    # Advance both sources to 16: both k sessions (ends 6 and 16) seal even
    # though delivery may be blocked; advance still records the pledge.
    w.advance("west", 16)
    w.advance("east", 16)
    while True:
        batch = w.poll(1)
        if batch is None:
            break
        for row in batch.rows:
            print(f"领取 {row}")
        w.ack(batch.receipt)         # poll freed the slots; ack frees budget

    # The backing slots are released, so the rejected input retries.  Tick 16
    # equals the current watermark and is therefore still accepted.
    w.add("east", 16, "q", 1)
    print("槽位释放后被拒输入重试成功")


if __name__ == "__main__":
    main()
