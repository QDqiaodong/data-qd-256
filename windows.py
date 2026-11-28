"""Multi-source tumbling windows driven by event-time completeness."""

from dataclasses import dataclass


class LateEvent(ValueError):
    pass


@dataclass(frozen=True)
class Window:
    start: int
    end: int
    key: str
    count: int
    total: int


class Windows:
    def __init__(self, sources, width):
        names = tuple(sources)
        if (not names or any(not isinstance(name, str) or not name for name in names)
                or len(set(names)) != len(names)):
            raise ValueError("sources must have unique nonempty names")
        if type(width) is not int or width <= 0:
            raise ValueError("width must be positive integer ticks")
        self.width = width
        self._marks = dict.fromkeys(names)
        self._pending = {}

    def add(self, source, tick, key, value):
        mark = self._marks[source]
        if type(tick) is not int or type(value) is not int or not isinstance(key, str) or not key:
            raise ValueError("expected integer tick and value and a nonempty key")
        if mark is not None and tick < mark:
            raise LateEvent(f"{source}: event {tick} precedes watermark {mark}")
        start = tick // self.width * self.width
        count, total = self._pending.get((start, key), (0, 0))
        self._pending[start, key] = (count + 1, total + value)

    def advance(self, source, watermark):
        previous = self._marks[source]
        if type(watermark) is not int or (previous is not None and watermark < previous):
            raise ValueError("watermarks must be nondecreasing integer ticks")
        self._marks[source] = watermark
        if None in self._marks.values():
            return ()
        frontier = min(self._marks.values())
        ready = sorted((start, key) for start, key in self._pending if start + self.width <= frontier)
        return tuple(Window(start, start + self.width, key, *self._pending.pop((start, key)))
                     for start, key in ready)
