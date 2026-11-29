"""Multi-source tumbling windows driven by event-time completeness."""

import heapq
from dataclasses import dataclass


class LateEvent(ValueError):
    """An event precedes the watermark promised by its generation."""


class BufferFull(Exception):
    """No spare slot for a new (source, generation, tick, key)."""


class HandoffLimit(Exception):
    """A source already keeps the maximum number of unconfirmed intervals."""


class InactiveGeneration(Exception):
    """The requested generation does not exist or has already ended."""


class OutsideGeneration(Exception):
    """An event falls outside the interval owned by its generation."""


@dataclass(frozen=True)
class Window:
    start: int
    end: int
    key: str
    count: int
    total: int


@dataclass(frozen=True)
class DeliveryBatch:
    """An immutable, receipt-stamped group of sealed rows handed downstream."""

    receipt: int
    rows: tuple


class _Generation:
    __slots__ = ("number", "left", "right", "watermark", "ended", "slots")

    def __init__(self, number, left, right, watermark):
        self.number = number
        self.left = left
        self.right = right
        self.watermark = watermark
        self.ended = False
        # Slots received while this was the latest generation.  Kept only so a
        # handoff can revoke the events at or after its cut; discarded then.
        self.slots = set()


class _Source:
    __slots__ = ("generations", "intervals", "latest", "progress")

    def __init__(self):
        generation = _Generation(0, None, None, None)
        self.generations = {0: generation}
        self.intervals = [generation]  # unconfirmed intervals, oldest first
        self.latest = 0
        self.progress = None


class Windows:
    def __init__(self, sources, width, *, pending_limit=None, delivery_limit=None):
        names = tuple(sources)
        if (not names or any(not isinstance(name, str) or not name for name in names)
                or len(set(names)) != len(names)):
            raise ValueError("sources must have unique nonempty names")
        if type(width) is not int or width <= 0:
            raise ValueError("width must be positive integer ticks")
        self.width = width

        if pending_limit is None:
            if delivery_limit is not None:
                raise ValueError("delivery_limit requires a valid pending_limit")
            # Original mode: one implicit generation per source, no handoff.
            self._handoff = False
            self._delivery = False
            self._marks = dict.fromkeys(names)
            self._pending = {}
            return

        if type(pending_limit) is not int or not 1 <= pending_limit <= 65536:
            raise ValueError("pending_limit must be an integer from 1 to 65536")
        if delivery_limit is not None and (
                type(delivery_limit) is not int or not 1 <= delivery_limit <= 65536):
            raise ValueError("delivery_limit must be an integer from 1 to 65536")
        if len(names) > 32:
            raise ValueError("at most 32 sources are supported in handoff mode")

        self._handoff = True
        self._pending_limit = pending_limit
        self._sources = {name: _Source() for name in names}
        self._slots = {}          # slot -> [count, total]
        self._windows = {}        # window start -> {key: [count, total]}
        self._window_slots = {}   # window start -> set of slots
        self._heap = []           # window starts that have pending data
        self._frontier = None

        self._delivery = delivery_limit is not None
        if not self._delivery:
            return
        self._delivery_limit = delivery_limit
        # Sealed rows are retained until polled.  Entries keep their keys in
        # sorted order and the input slots backing every key so poll can release
        # exactly the capacity the handed-out rows occupy.
        self._ready = {}           # start -> [sorted keys, index, keymap, slotmap]
        self._ready_heap = []      # window starts with sealed, unclaimed rows
        self._ready_count = 0      # sealed, unclaimed rows in total
        self._batches = {}         # receipt -> unacknowledged DeliveryBatch
        self._issued = 0           # highest receipt ever issued
        self._unacked_rows = 0     # rows held by unacknowledged batches

    # ------------------------------------------------------------------
    # Public API

    def add(self, source, tick, key, value, *, generation=0):
        if not self._handoff:
            mark = self._marks[source]
            self._check_generation(generation)
            if generation != 0:
                raise InactiveGeneration(f"{source}: generation {generation} is not active")
            if type(tick) is not int or type(value) is not int or not isinstance(key, str) or not key:
                raise ValueError("expected integer tick and value and a nonempty key")
            if mark is not None and tick < mark:
                raise LateEvent(f"{source}: event {tick} precedes watermark {mark}")
            start = tick // self.width * self.width
            count, total = self._pending.get((start, key), (0, 0))
            self._pending[start, key] = (count + 1, total + value)
            return

        src = self._sources[source]
        self._check_generation(generation)
        gen = src.generations.get(generation)
        if gen is None or gen.ended:
            raise InactiveGeneration(f"{source}: generation {generation} is not active")
        if type(tick) is not int or type(value) is not int or not isinstance(key, str) or not key:
            raise ValueError("expected integer tick and value and a nonempty key")
        if gen.left is not None and tick < gen.left:
            raise OutsideGeneration(
                f"{source}: generation {generation} starts at {gen.left}, got {tick}")
        if gen.right is not None and tick >= gen.right:
            raise OutsideGeneration(
                f"{source}: generation {generation} ends at {gen.right}, got {tick}")
        if gen.watermark is not None and tick < gen.watermark:
            raise LateEvent(
                f"{source}: generation {generation} event {tick} precedes "
                f"watermark {gen.watermark}")

        slot = (source, generation, tick, key)
        entry = self._slots.get(slot)
        start = tick // self.width * self.width
        if entry is not None:
            entry[0] += 1
            entry[1] += value
            aggregate = self._windows[start][key]
            aggregate[0] += 1
            aggregate[1] += value
            return

        if len(self._slots) >= self._pending_limit:
            raise BufferFull(
                f"pending limit {self._pending_limit} reached; existing slots still accept events")

        self._slots[slot] = [1, value]
        if gen.slots is not None:
            gen.slots.add(slot)
        keymap = self._windows.get(start)
        if keymap is None:
            keymap = {}
            self._windows[start] = keymap
            self._window_slots[start] = set()
            heapq.heappush(self._heap, start)
        aggregate = keymap.get(key)
        if aggregate is None:
            keymap[key] = [1, value]
        else:
            aggregate[0] += 1
            aggregate[1] += value
        self._window_slots[start].add(slot)

    def advance(self, source, watermark, *, generation=0):
        if not self._handoff:
            previous = self._marks[source]
            self._check_generation(generation)
            if generation != 0:
                raise InactiveGeneration(f"{source}: generation {generation} is not active")
            if type(watermark) is not int or (previous is not None and watermark < previous):
                raise ValueError("watermarks must be nondecreasing integer ticks")
            self._marks[source] = watermark
            if None in self._marks.values():
                return ()
            frontier = min(self._marks.values())
            ready = sorted((start, key) for start, key in self._pending
                           if start + self.width <= frontier)
            return tuple(Window(start, start + self.width, key, *self._pending.pop((start, key)))
                         for start, key in ready)

        src = self._sources[source]
        self._check_generation(generation)
        gen = src.generations.get(generation)
        if gen is None or gen.ended:
            raise InactiveGeneration(f"{source}: generation {generation} is not active")
        if type(watermark) is not int:
            raise ValueError("watermarks must be nondecreasing integer ticks")
        if gen.left is not None and watermark < gen.left:
            raise ValueError(
                f"{source}: generation {generation} watermark {watermark} is below its start {gen.left}")
        if gen.watermark is not None and watermark < gen.watermark:
            raise ValueError("watermarks must be nondecreasing integer ticks")
        gen.watermark = watermark
        if gen.right is not None and watermark >= gen.right:
            gen.ended = True
        self._recompute(src)
        self._frontier = self._compute_frontier()
        if self._delivery:
            self._seal()
            return ()
        return self._deliver()

    def handoff(self, source, generation, cut):
        if not self._handoff:
            raise ValueError("handoff requires pending_limit")
        src = self._sources[source]
        self._check_generation(generation)
        if type(cut) is not int:
            raise ValueError("cut must be an integer event time")
        gen = src.generations.get(generation)
        if gen is None or gen.ended:
            raise InactiveGeneration(f"{source}: generation {generation} is not active")
        if generation != src.latest:
            raise ValueError("handoff must target the latest generation")
        if gen.left is not None and cut <= gen.left:
            raise ValueError(
                f"{source}: cut {cut} must be greater than generation start {gen.left}")
        if gen.watermark is not None and cut < gen.watermark:
            raise ValueError(
                f"{source}: cut {cut} precedes generation watermark {gen.watermark}")
        if len(src.intervals) >= 8:
            raise HandoffLimit(
                f"{source}: {len(src.intervals)} unconfirmed intervals already retained")

        gen.right = cut
        if gen.watermark is not None and gen.watermark >= cut:
            gen.ended = True
        self._revoke(gen, cut)

        number = generation + 1
        successor = _Generation(number, cut, None, None)
        src.generations[number] = successor
        src.intervals.append(successor)
        src.latest = number
        self._recompute(src)
        self._frontier = self._compute_frontier()
        if self._delivery:
            self._seal()
        # Handoff itself never returns windows; the next advance does.
        return number

    def poll(self, max_rows):
        if not getattr(self, "_delivery", False):
            raise ValueError("poll requires delivery_limit")
        if type(max_rows) is not int or not 1 <= max_rows <= 65536:
            raise ValueError("max_rows must be an integer from 1 to 65536")
        available = self._delivery_limit - self._unacked_rows
        take = min(max_rows, available, self._ready_count)
        if take <= 0:
            return None

        rows = []
        for _ in range(take):
            start = self._ready_heap[0]
            entry = self._ready[start]
            keys, index, keymap, slotmap = entry
            key = keys[index]
            count, total = keymap[key]
            rows.append(Window(start, start + self.width, key, count, total))
            entry[1] = index + 1
            self._ready_count -= 1
            del keymap[key]
            self._release_slots(slotmap.pop(key, ()))
            if index + 1 == len(keys):
                del self._ready[start]
                heapq.heappop(self._ready_heap)

        self._issued += 1
        receipt = self._issued
        batch = DeliveryBatch(receipt, tuple(rows))
        self._batches[receipt] = batch
        self._unacked_rows += take
        return batch

    def retry(self, receipt):
        if not getattr(self, "_delivery", False):
            raise ValueError("retry requires delivery_limit")
        if type(receipt) is not int or receipt <= 0:
            raise ValueError("receipt must be a positive integer")
        if receipt > self._issued:
            raise KeyError(receipt)
        return self._batches.get(receipt)

    def ack(self, receipt):
        if not getattr(self, "_delivery", False):
            raise ValueError("ack requires delivery_limit")
        if type(receipt) is not int or receipt <= 0:
            raise ValueError("receipt must be a positive integer")
        if receipt > self._issued:
            raise KeyError(receipt)
        batch = self._batches.pop(receipt, None)
        if batch is None:
            return False
        self._unacked_rows -= len(batch.rows)
        return True

    # ------------------------------------------------------------------
    # Internals

    @staticmethod
    def _check_generation(generation):
        if type(generation) is not int or generation < 0:
            raise ValueError("generation must be a nonnegative integer")

    def _recompute(self, src):
        """Recompute contiguous completed progress for one source."""
        progress = None
        for gen in src.intervals:
            if gen.left is None:
                # Generation 0 owns everything below its right end.  Until it
                # reports, the source has no usable watermark at all.
                if gen.watermark is None:
                    progress = None
                    break
                progress = gen.watermark
            else:
                if progress is None:
                    progress = gen.left
                proof = gen.left if gen.watermark is None else gen.watermark
                if proof < gen.left:
                    proof = gen.left
                progress = proof
            if gen.right is not None:
                if progress >= gen.right:
                    # The interval is complete, but its watermark proves
                    # nothing about the following interval.
                    progress = gen.right
                    continue
                break
            break

        src.progress = progress
        if progress is not None:
            intervals = src.intervals
            while intervals:
                first = intervals[0]
                if first.right is None or first.right > progress:
                    break
                intervals.pop(0)
                if src.generations.get(first.number) is first:
                    del src.generations[first.number]
        return progress

    def _compute_frontier(self):
        frontier = None
        for src in self._sources.values():
            progress = src.progress
            if progress is None:
                return None
            if frontier is None or progress < frontier:
                frontier = progress
        return frontier

    def _revoke(self, gen, cut):
        """Drop the handed-off generation's events at or after cut."""
        slots = gen.slots
        if not slots:
            gen.slots = None
            return
        for slot in slots:
            if slot[2] < cut:
                continue
            entry = self._slots.pop(slot, None)
            if entry is None:
                continue
            start = slot[2] // self.width * self.width
            keymap = self._windows.get(start)
            if keymap is not None:
                aggregate = keymap.get(slot[3])
                if aggregate is not None:
                    aggregate[0] -= entry[0]
                    aggregate[1] -= entry[1]
                    if aggregate[0] == 0:
                        del keymap[slot[3]]
                        if not keymap:
                            del self._windows[start]
            window_slots = self._window_slots.get(start)
            if window_slots is not None:
                window_slots.discard(slot)
                if not window_slots and start not in self._windows:
                    del self._window_slots[start]
        gen.slots = None

    def _seal(self):
        """Move every window the frontier has closed into the ready queue.

        Sealed rows keep their backing input slots until ``poll`` hands them
        out, so an unclaimed row still consumes ``pending_limit`` capacity.
        """
        frontier = self._frontier
        if frontier is None:
            return
        heap = self._heap
        while heap:
            start = heap[0]
            if start not in self._windows:
                heapq.heappop(heap)
                continue
            if start + self.width > frontier:
                break
            heapq.heappop(heap)
            keymap = self._windows.pop(start)
            slotmap = {}
            for slot in self._window_slots.pop(start, ()):
                slotmap.setdefault(slot[3], set()).add(slot)
                gen = self._sources[slot[0]].generations.get(slot[1])
                if gen is not None and gen.slots is not None:
                    gen.slots.discard(slot)
            keys = sorted(keymap)
            self._ready[start] = [keys, 0, keymap, slotmap]
            heapq.heappush(self._ready_heap, start)
            self._ready_count += len(keys)

    def _release_slots(self, slots):
        for slot in slots:
            if self._slots.pop(slot, None) is None:
                continue
            gen = self._sources[slot[0]].generations.get(slot[1])
            if gen is not None and gen.slots is not None:
                gen.slots.discard(slot)

    def _deliver(self):
        frontier = self._frontier
        if frontier is None:
            return ()
        delivered = []
        heap = self._heap
        while heap:
            start = heap[0]
            if start not in self._windows:
                heapq.heappop(heap)
                continue
            if start + self.width > frontier:
                break
            heapq.heappop(heap)
            keymap = self._windows.pop(start)
            for key in sorted(keymap):
                count, total = keymap[key]
                delivered.append(Window(start, start + self.width, key, count, total))
            for slot in self._window_slots.pop(start):
                self._slots.pop(slot, None)
                gen = self._sources[slot[0]].generations.get(slot[1])
                if gen is not None and gen.slots is not None:
                    gen.slots.discard(slot)
        return tuple(delivered)
