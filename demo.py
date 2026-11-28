from windows import LateEvent, Window, Windows


def main():
    windows = Windows(["west", "east"], 10)
    windows.add("west", 8, "jobs", 5)
    assert windows.advance("west", 20) == ()
    print("west 已到 20，east 尚未确认，窗口仍未发布")
    windows.add("east", 2, "jobs", 7)
    result = windows.advance("east", 10)
    assert result == (Window(0, 10, "jobs", 2, 12),)
    print(f"east 到 10 → {result[0]}")
    try:
        windows.add("east", 9, "jobs", 1)
    except LateEvent as error:
        print(f"迟到事件拒绝 → {error}")
    else:
        raise AssertionError("late event accepted")


if __name__ == "__main__":
    main()
