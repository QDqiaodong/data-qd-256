"""Multi-source tumbling and activity-gap session windows driven by event time."""

import heapq
import random
from collections.abc import Mapping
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


class SessionFull(Exception):
    """A new session would exceed the operator's open-session budget."""


class LateRoute(ValueError):
    """A route change precedes the key's route watermark promise."""


class RouteFull(Exception):
    """No spare slot for a new explicit route change."""


def _recompute_progress(src):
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


def _frontier_of(sources):
    frontier = None
    for src in sources.values():
        progress = src.progress
        if progress is None:
            return None
        if frontier is None or progress < frontier:
            frontier = progress
    return frontier


class _Treap:
    """Randomized BST keyed by integer ticks.

    Split/merge based; every mutation is O(depth) with logarithmic expected
    depth, so bridging two long sessions never scans either of them.
    """

    __slots__ = ("key", "left", "right", "priority",
                 "count", "total", "acount", "atotal", "payload", "route")

    def __init__(self, key, rng, payload=None):
        self.key = key
        self.left = None
        self.right = None
        self.priority = rng.getrandbits(64)
        self.count = 0
        self.total = 0
        self.acount = 0
        self.atotal = 0
        self.payload = payload
        # Only tick nodes use this: a sink frozen by route compaction, or
        # ``None`` while the tick's route is still decided dynamically.
        self.route = None

    def _pull(self):
        self.acount = self.count
        self.atotal = self.total
        if self.left is not None:
            self.acount += self.left.acount
            self.atotal += self.left.atotal
        if self.right is not None:
            self.acount += self.right.acount
            self.atotal += self.right.atotal

    @staticmethod
    def split(root, key):
        """Split into (<= key, > key)."""
        if root is None:
            return None, None
        if root.key <= key:
            left, right = _Treap.split(root.right, key)
            root.right = left
            root._pull()
            return root, right
        left, right = _Treap.split(root.left, key)
        root.left = right
        root._pull()
        return left, root

    @staticmethod
    def merge(left, right):
        if left is None:
            return right
        if right is None:
            return left
        if left.priority > right.priority:
            left.right = _Treap.merge(left.right, right)
            left._pull()
            return left
        right.left = _Treap.merge(left, right.left)
        right._pull()
        return right

    @staticmethod
    def minimum(root):
        if root is None:
            return None
        while root.left is not None:
            root = root.left
        return root

    @staticmethod
    def find(root, key):
        while root is not None:
            if key == root.key:
                return root
            root = root.left if key < root.key else root.right
        return None

    @staticmethod
    def insert(root, node):
        left, right = _Treap.split(root, node.key)
        # node.key is absent; the > key half cannot hold an equal key.
        return _Treap.merge(_Treap.merge(left, node), right)

    @staticmethod
    def erase(root, key):
        if root is None:
            return None
        if key == root.key:
            return _Treap.merge(root.left, root.right)
        if key < root.key:
            root.left = _Treap.erase(root.left, key)
        else:
            root.right = _Treap.erase(root.right, key)
        root._pull()
        return root

    @staticmethod
    def floor(root, key):
        """Greatest node whose key <= key, or None."""
        best = None
        while root is not None:
            if root.key <= key:
                best = root
                root = root.right
            else:
                root = root.left
        return best

    @staticmethod
    def ceiling(root, key):
        """Smallest node whose key >= key, or None."""
        best = None
        while root is not None:
            if root.key >= key:
                best = root
                root = root.left
            else:
                root = root.right
        return best

    @staticmethod
    def prefix(root, key):
        """Aggregate (count, total) over all nodes with tick <= key."""
        count = total = 0
        while root is not None:
            if key < root.key:
                root = root.left
            elif key == root.key:
                count += root.count
                total += root.total
                if root.left is not None:
                    count += root.left.acount
                    total += root.left.atotal
                return count, total
            else:
                if root.left is not None:
                    count += root.left.acount
                    total += root.left.atotal
                count += root.count
                total += root.total
                root = root.right
        return count, total

    @staticmethod
    def range_sum(root, lo, hi):
        """Aggregate over nodes with lo <= tick <= hi (both inclusive)."""
        count_hi, total_hi = _Treap.prefix(root, hi)
        count_lo, total_lo = _Treap.prefix(root, lo - 1)
        return count_hi - count_lo, total_hi - total_lo

    @staticmethod
    def walk_in_range(root, lo, hi):
        """Yield nodes with lo <= key <= hi in ascending order (iterative)."""
        stack = []
        node = root
        while stack or node is not None:
            if node is not None:
                if node.key < lo:
                    node = node.right
                else:
                    stack.append(node)
                    node = node.left
            else:
                node = stack.pop()
                if node.key > hi:
                    return
                yield node
                node = node.right

    @staticmethod
    def walk_from(root, lo, hi):
        """Yield nodes with key <= hi in ascending order, optionally >= lo."""
        stack = []
        node = root
        while stack or node is not None:
            if node is not None:
                if lo is not None and node.key < lo:
                    node = node.right
                else:
                    stack.append(node)
                    node = node.left
            else:
                node = stack.pop()
                if node.key > hi:
                    return
                yield node
                node = node.right

    @staticmethod
    def bump_path(root, key, delta_count, delta_total):
        """Adjust subtree aggregates along the search path to key."""
        node = root
        while node is not None:
            node.acount += delta_count
            node.atotal += delta_total
            if key == node.key:
                return
            node = node.left if key < node.key else node.right


class _Session:
    """A live (unsealed) session of one key."""

    __slots__ = ("start", "end", "count", "total", "cand")

    def __init__(self, start, end, count, total):
        self.start = start
        self.end = end
        self.count = count
        self.total = total
        # Key of this session's node in the global sealing-candidate treap.
        self.cand = None


class _KeyState:
    __slots__ = ("ticks", "sessions")

    def __init__(self):
        # Tick treap: node key = tick, node count/total aggregate that tick,
        # payload = set of backing slots.
        self.ticks = None
        # Session treap: node key = session start, payload = _Session.
        self.sessions = None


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
        return _recompute_progress(src)

    def _compute_frontier(self):
        return _frontier_of(self._sources)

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


class _ReadyRow:
    """A sealed, not yet claimed output row plus its backing input slots."""

    __slots__ = ("order", "window", "slots")

    def __init__(self, window, slots):
        self.order = (window.end, window.start, window.key)
        self.window = window
        self.slots = tuple(slots)

    def __lt__(self, other):
        return self.order < other.order


class SessionWindows:
    """Session windows keyed by inactivity gaps rather than fixed widths.

    For every key, distinct event ticks belong to one session while adjacent
    ticks differ by at most ``gap`` (the relation is transitive, so out-of
    order events can bridge two sessions).  A session ends at its last tick
    plus ``gap + 1`` and is sealed once every source's continuous progress
    reaches that end.  Sealed rows never reopen: any later accepted event is
    at or past the global frontier and therefore starts a new session.
    """

    def __init__(self, sources, gap, *, pending_limit, open_limit, delivery_limit):
        names = tuple(sources)
        if (not names or any(not isinstance(name, str) or not name for name in names)
                or len(set(names)) != len(names)):
            raise ValueError("sources must have unique nonempty names")
        if type(gap) is not int or not 1 <= gap <= 1_000_000:
            raise ValueError("gap must be an integer from 1 to 1000000")
        if type(pending_limit) is not int or not 1 <= pending_limit <= 65_536:
            raise ValueError("pending_limit must be an integer from 1 to 65536")
        if type(open_limit) is not int or not 1 <= open_limit <= 65_536:
            raise ValueError("open_limit must be an integer from 1 to 65536")
        if type(delivery_limit) is not int or not 1 <= delivery_limit <= 65_536:
            raise ValueError("delivery_limit must be an integer from 1 to 65536")
        if len(names) > 32:
            raise ValueError("at most 32 sources are supported")

        self.gap = gap
        self._pending_limit = pending_limit
        self._open_limit = open_limit
        self._delivery_limit = delivery_limit
        self._sources = {name: _Source() for name in names}
        self._rng = random.Random(0x5E5510)

        self._slots = {}            # slot -> [count, total]
        self._keys = {}             # key -> _KeyState
        self._open_count = 0        # live (unsealed) sessions across all keys
        # Candidate treap keyed by (end, seq), one node per live session, so
        # killed sessions are removed explicitly instead of lingering until
        # the frontier catches up.  payload = (key, _Session).
        self._candidates = None
        self._candidate_seq = 0

        self._ready_heap = []       # _ReadyRow ordered by (end, start, key)
        self._ready_count = 0       # sealed, unclaimed rows in total
        self._batches = {}          # receipt -> unacknowledged DeliveryBatch
        self._issued = 0            # highest receipt ever issued
        self._unacked_rows = 0      # rows held by unacknowledged batches
        self._frontier = None

    # ------------------------------------------------------------------
    # Public API

    def add(self, source, tick, key, value, *, generation=0):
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
        if entry is not None:
            # An existing slot stays an exact overlay: no session structure,
            # slot count or open-session count changes.
            entry[0] += 1
            entry[1] += value
            state = self._keys[key]
            tick_node = _Treap.find(state.ticks, tick)
            tick_node.count += 1
            tick_node.total += value
            _Treap.bump_path(state.ticks, tick, 1, value)
            _Treap.floor(state.sessions, tick).payload.count += 1
            _Treap.floor(state.sessions, tick).payload.total += value
            return

        if len(self._slots) >= self._pending_limit:
            raise BufferFull(
                f"pending limit {self._pending_limit} reached; existing slots still accept events")

        key_existed = key in self._keys
        state = self._keys.get(key)
        if state is None:
            state = _KeyState()
            touched = 0
        elif _Treap.find(state.ticks, tick) is not None:
            # The tick already exists: another slot merely overlays it, so no
            # session structure changes and no open session is added.
            touched = 1
        else:
            touched_sessions = set()
            left = _Treap.floor(state.ticks, tick - 1)
            if left is not None and tick - left.key <= self.gap:
                touched_sessions.add(_Treap.floor(state.sessions, left.key).payload)
            right = _Treap.ceiling(state.ticks, tick + 1)
            if right is not None and right.key - tick <= self.gap:
                touched_sessions.add(_Treap.floor(state.sessions, right.key).payload)
            touched = len(touched_sessions)

        # A brand new tick creates one session minus every session it joins.
        # While a handoff has left the count temporarily over the limit, only
        # inputs that would increase it further are rejected; zero-delta fills
        # and extensions stay allowed.
        open_delta = 1 - touched
        if open_delta > 0 and self._open_count + open_delta > self._open_limit:
            if not key_existed:
                self._keys.pop(key, None)
            raise SessionFull(
                f"open limit {self._open_limit} reached; filling, extending or "
                f"joining existing sessions stays allowed")

        self._slots[slot] = [1, value]
        if gen.slots is not None:
            gen.slots.add(slot)

        tick_node = _Treap.find(state.ticks, tick)
        if tick_node is not None:
            # Another (source, generation) already owns this exact tick: the
            # new slot overlays it without adding a distinct tick, so the
            # session structure stays untouched.
            tick_node.payload.add(slot)
            tick_node.count += 1
            tick_node.total += value
            _Treap.bump_path(state.ticks, tick, 1, value)
            session = _Treap.floor(state.sessions, tick).payload
            session.count += 1
            session.total += value
            if not key_existed:
                self._keys[key] = state
            return

        if not key_existed:
            self._keys[key] = state
        tick_node = _Treap(tick, self._rng)
        tick_node.count = tick_node.acount = 1
        tick_node.total = tick_node.atotal = value
        tick_node.payload = {slot}
        state.ticks = _Treap.insert(state.ticks, tick_node)

        left = _Treap.floor(state.ticks, tick - 1)
        right = _Treap.ceiling(state.ticks, tick + 1)
        joins_left = left is not None and tick - left.key <= self.gap
        joins_right = right is not None and right.key - tick <= self.gap
        left_session = _Treap.floor(state.sessions, left.key).payload \
            if joins_left else None
        right_session = _Treap.floor(state.sessions, right.key).payload \
            if joins_right else None

        if not joins_left and not joins_right:
            session = _Session(tick, tick + self.gap + 1, 1, value)
            self._open_count += 1
            self._add_candidate(key, session)
            state.sessions = _Treap.insert(
                state.sessions, self._session_node(session.start, session))
            return

        if joins_left and joins_right and left_session is not right_session:
            # One new tick bridges two previously separate sessions.
            state.sessions = _Treap.erase(state.sessions, left_session.start)
            state.sessions = _Treap.erase(state.sessions, right_session.start)
            self._remove_candidate(left_session)
            self._remove_candidate(right_session)
            merged = _Session(left_session.start, right_session.end,
                              left_session.count + right_session.count + 1,
                              left_session.total + right_session.total + value)
            self._open_count -= 1
            self._add_candidate(key, merged)
            state.sessions = _Treap.insert(
                state.sessions, self._session_node(merged.start, merged))
            return

        # The tick attaches to a single existing session.
        session = left_session if joins_left else right_session
        new_start = session.start if joins_left else tick
        new_end = max(session.end, tick + self.gap + 1)
        if new_start == session.start and new_end == session.end:
            session.count += 1
            session.total += value
            return
        state.sessions = _Treap.erase(state.sessions, session.start)
        self._remove_candidate(session)
        extended = _Session(new_start, new_end,
                            session.count + 1, session.total + value)
        self._add_candidate(key, extended)
        state.sessions = _Treap.insert(
            state.sessions, self._session_node(extended.start, extended))

    def advance(self, source, watermark, *, generation=0):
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
        _recompute_progress(src)
        self._frontier = _frontier_of(self._sources)
        self._seal()
        return ()

    def handoff(self, source, generation, cut):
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
        _recompute_progress(src)
        self._frontier = _frontier_of(self._sources)
        self._seal()
        return number

    def poll(self, max_rows):
        if type(max_rows) is not int or not 1 <= max_rows <= 65_536:
            raise ValueError("max_rows must be an integer from 1 to 65536")
        available = self._delivery_limit - self._unacked_rows
        take = min(max_rows, available, self._ready_count)
        if take <= 0:
            return None

        rows = []
        for _ in range(take):
            ready = heapq.heappop(self._ready_heap)
            self._ready_count -= 1
            rows.append(ready.window)
            for slot in ready.slots:
                if self._slots.pop(slot, None) is None:
                    continue
                owner = self._sources[slot[0]].generations.get(slot[1])
                if owner is not None and owner.slots is not None:
                    owner.slots.discard(slot)

        self._issued += 1
        receipt = self._issued
        batch = DeliveryBatch(receipt, tuple(rows))
        self._batches[receipt] = batch
        self._unacked_rows += take
        return batch

    def retry(self, receipt):
        if type(receipt) is not int or receipt <= 0:
            raise ValueError("receipt must be a positive integer")
        if receipt > self._issued:
            raise KeyError(receipt)
        return self._batches.get(receipt)

    def ack(self, receipt):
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

    def _session_node(self, start, session):
        node = _Treap(start, self._rng)
        node.payload = session
        return node

    def _add_candidate(self, key, session):
        self._candidate_seq += 1
        cand = (session.end, self._candidate_seq)
        session.cand = cand
        node = _Treap(cand, self._rng, (key, session))
        self._candidates = _Treap.insert(self._candidates, node)

    def _remove_candidate(self, session):
        cand = session.cand
        if cand is not None:
            self._candidates = _Treap.erase(self._candidates, cand)
            session.cand = None

    def _replace_session(self, state, key, old, new):
        """Swap one live session object for another with changed bounds."""
        state.sessions = _Treap.erase(state.sessions, old.start)
        self._remove_candidate(old)
        self._add_candidate(key, new)
        state.sessions = _Treap.insert(
            state.sessions, self._session_node(new.start, new))

    def _revoke(self, gen, cut):
        """Drop the handed-off generation's events at or after cut."""
        slots = gen.slots
        if not slots:
            gen.slots = None
            return
        for slot in list(slots):
            if slot[2] < cut:
                continue
            entry = self._slots.pop(slot, None)
            if entry is None:
                continue
            _, _, tick, key = slot
            state = self._keys[key]
            tick_node = _Treap.find(state.ticks, tick)
            tick_node.payload.discard(slot)
            tick_node.count -= entry[0]
            tick_node.total -= entry[1]
            _Treap.bump_path(state.ticks, tick, -entry[0], -entry[1])
            if not tick_node.payload:
                state.ticks = _Treap.erase(state.ticks, tick)
                # Repair rebuilds every affected session aggregate from the
                # treap, so it already reflects this removal.
                self._repair_after_drop(key, state, tick)
            else:
                # Another (source, generation) still owns the tick: the
                # session structure is unchanged but its aggregate shrinks.
                session = _Treap.floor(state.sessions, tick).payload
                session.count -= entry[0]
                session.total -= entry[1]
        gen.slots = None

    def _repair_after_drop(self, key, state, tick):
        """Rebuild the local sessions of ``key`` after removing ``tick``."""
        old = _Treap.floor(state.sessions, tick).payload
        prev = _Treap.floor(state.ticks, tick - 1)
        nxt = _Treap.ceiling(state.ticks, tick + 1)
        in_prev = prev is not None and prev.key >= old.start
        in_next = nxt is not None and nxt.key < old.end

        if not in_prev and not in_next:
            # The removed tick carried the whole session.
            state.sessions = _Treap.erase(state.sessions, old.start)
            self._remove_candidate(old)
            self._open_count -= 1
            if state.ticks is None:
                del self._keys[key]
            return

        old_last = old.end - self.gap - 1
        if in_prev and in_next and nxt.key - prev.key <= self.gap:
            # One session survives; only the bounds at the removed end move.
            new_start = old.start
            new_last = old_last if tick != old_last else prev.key
            if new_start == old.start and new_last == old_last:
                old.count, old.total = _Treap.range_sum(
                    state.ticks, new_start, new_last)
                return
            count, total = _Treap.range_sum(state.ticks, new_start, new_last)
            self._replace_session(
                state, key, old,
                _Session(new_start, new_last + self.gap + 1, count, total))
            return

        if in_prev and in_next:
            # The removed tick was the sole bridge: split into two sessions.
            state.sessions = _Treap.erase(state.sessions, old.start)
            self._remove_candidate(old)
            self._open_count += 1
            lc, lt = _Treap.range_sum(state.ticks, old.start, prev.key)
            left_session = _Session(old.start, prev.key + self.gap + 1, lc, lt)
            self._add_candidate(key, left_session)
            state.sessions = _Treap.insert(
                state.sessions, self._session_node(left_session.start, left_session))
            rc, rt = _Treap.range_sum(state.ticks, nxt.key, old_last)
            right_session = _Session(nxt.key, old.end, rc, rt)
            self._add_candidate(key, right_session)
            state.sessions = _Treap.insert(
                state.sessions, self._session_node(right_session.start, right_session))
            return

        # Only one side survives: the session shrinks at one end.
        if in_prev:
            new_start, new_last = old.start, prev.key
        else:
            new_start, new_last = nxt.key, old_last
        count, total = _Treap.range_sum(state.ticks, new_start, new_last)
        self._replace_session(
            state, key, old,
            _Session(new_start, new_last + self.gap + 1, count, total))

    def _seal(self):
        """Move every session the frontier has closed into the ready queue.

        Sealed rows keep their backing input slots until ``poll`` hands them
        out, so an unclaimed row still consumes ``pending_limit`` capacity.
        """
        frontier = self._frontier
        if frontier is None:
            return
        candidates = self._candidates
        while candidates is not None:
            node = _Treap.minimum(candidates)   # smallest (end, seq)
            end, _seq = node.key
            if end > frontier:
                break
            key, session = node.payload
            self._candidates = candidates = _Treap.erase(candidates, node.key)
            session.cand = None
            state = self._keys.get(key)
            if state is None:
                continue
            owner_node = _Treap.find(state.sessions, session.start)
            if owner_node is None or owner_node.payload is not session:
                continue
            # This live session really closes now.
            state.sessions = _Treap.erase(state.sessions, session.start)
            self._open_count -= 1
            last = end - self.gap - 1
            backing = set()
            for tick_node in _Treap.walk_in_range(state.ticks, session.start, last):
                backing.update(tick_node.payload)
            state.ticks = self._erase_range(state.ticks, session.start, last)
            if state.ticks is None:
                del self._keys[key]
            for slot in backing:
                owner = self._sources[slot[0]].generations.get(slot[1])
                if owner is not None and owner.slots is not None:
                    owner.slots.discard(slot)
            window = Window(session.start, end, key, session.count, session.total)
            heapq.heappush(self._ready_heap, _ReadyRow(window, backing))
            self._ready_count += 1

    def _erase_range(self, root, lo, hi):
        left, rest = _Treap.split(root, lo - 1)
        _middle, right = _Treap.split(rest, hi)
        # The detached treap is garbage collected together with its payload
        # sets; the slots themselves survive in the ready row.
        return _Treap.merge(left, right)


class _RoutedSession:
    """A live (unsealed) session of one key under per-event-time routing."""

    __slots__ = ("start", "end", "cand")

    def __init__(self, start, end):
        self.start = start
        self.end = end
        # Key of this session's node in the global sealing-candidate treap.
        self.cand = None


class _RouteState:
    """Per-key routing configuration: explicit changes, baseline and promise."""

    __slots__ = ("initial", "changes", "watermark", "baseline", "frozen_upto")

    def __init__(self, initial):
        self.initial = initial
        # _Treap keyed by effective event time; payload is the sink name.
        self.changes = None
        self.watermark = None
        # Sink of the most recently reclaimed change (or the initial sink).
        # It answers "what route applies before every surviving change?".
        self.baseline = initial
        # Ticks below this boundary have their route materialised on the tick
        # nodes, so future compaction never needs to look at them again.
        self.frozen_upto = None

    def sink_at(self, tick):
        node = _Treap.floor(self.changes, tick)
        return self.baseline if node is None else node.payload


class _RoutedKeyState:
    __slots__ = ("ticks", "sessions")

    def __init__(self):
        # Tick treap: node key = tick, count/total aggregate that tick,
        # payload = set of backing slots, route = frozen sink or None.
        self.ticks = None
        # Session treap: node key = session start, payload = _RoutedSession.
        self.sessions = None


class _SealedSession:
    """A sealed session whose route watermark has not caught up yet.

    Its ticks are detached from the key landing so neither later compaction nor
    future events can change the result; only ``end`` and ``last`` are needed
    for ordering and eligibility.
    """

    __slots__ = ("key", "start", "end", "last", "ticks")

    def __init__(self, key, start, end, last, ticks):
        self.key = key
        self.start = start
        self.end = end
        self.last = last
        self.ticks = ticks


class _SinkState:
    """Per-sink delivery bookkeeping: budget and consecutive receipts."""

    __slots__ = ("issued", "batches", "unacked")

    def __init__(self):
        self.issued = 0
        self.batches = {}
        self.unacked = 0


class RoutedSessionWindows:
    """Session windows whose records are delivered to per-event-time sinks.

    Event ingestion, slot identity, generation intervals, handoff revocation
    and open-session admission follow :class:`SessionWindows` exactly.  On top
    of that, every key carries a separately published route configuration:
    ``set_route`` records a sink from a given effective event time on, and
    ``compact_routes`` reclaims changes that can no longer affect anything.

    A sealed session only becomes deliverable once its key's route watermark is
    strictly greater than the session's last event tick.  It then contributes
    one row per sink that received events, each row sharing the global session
    bounds but counting only that sink's share.  ``poll`` / ``retry`` / ``ack``
    take a sink name because budgets and receipt numbers are per sink.
    """

    def __init__(self, sources, gap, *, initial_routes, sinks,
                 pending_limit, open_limit, route_limit, delivery_limit):
        names = tuple(sources)
        if (not names or any(not isinstance(name, str) or not name for name in names)
                or len(set(names)) != len(names)):
            raise ValueError("sources must have unique nonempty names")
        if type(gap) is not int or not 1 <= gap <= 1_000_000:
            raise ValueError("gap must be an integer from 1 to 1000000")
        if type(pending_limit) is not int or not 1 <= pending_limit <= 65_536:
            raise ValueError("pending_limit must be an integer from 1 to 65536")
        if type(open_limit) is not int or not 1 <= open_limit <= 65_536:
            raise ValueError("open_limit must be an integer from 1 to 65536")
        if type(route_limit) is not int or not 1 <= route_limit <= 65_536:
            raise ValueError("route_limit must be an integer from 1 to 65536")
        if type(delivery_limit) is not int or not 1 <= delivery_limit <= 65_536:
            raise ValueError("delivery_limit must be an integer from 1 to 65536")
        if len(names) > 32:
            raise ValueError("at most 32 sources are supported")

        sink_names = tuple(sinks)
        if (not 1 <= len(sink_names) <= 8
                or any(not isinstance(sink, str) or not sink for sink in sink_names)
                or len(set(sink_names)) != len(sink_names)):
            raise ValueError("sinks must be 1 to 8 unique nonempty names")
        self._sink_names = sink_names
        self._sink_set = frozenset(sink_names)
        self._sinks = {sink: _SinkState() for sink in sink_names}

        if not isinstance(initial_routes, Mapping):
            raise ValueError("initial_routes must be a mapping")
        if not 1 <= len(initial_routes) <= 64:
            raise ValueError("initial_routes must hold 1 to 64 keys")
        routes = {}
        for key, sink in initial_routes.items():
            if not isinstance(key, str) or not key:
                raise ValueError("route keys must be nonempty strings")
            if not isinstance(sink, str) or sink not in self._sink_set:
                raise ValueError("every initial route must name a configured sink")
            routes[key] = sink
        self._routes = {key: _RouteState(sink) for key, sink in routes.items()}
        self._expl = 0              # explicit route changes across all keys

        self.gap = gap
        self._pending_limit = pending_limit
        self._open_limit = open_limit
        self._route_limit = route_limit
        self._delivery_limit = delivery_limit
        self._sources = {name: _Source() for name in names}
        self._rng = random.Random(0x5E5510)

        self._slots = {}            # slot -> [count, total]
        self._keys = {}             # key -> _RoutedKeyState
        self._open_count = 0        # live (unsealed) sessions across all keys
        self._candidates = None     # (end, seq) -> (key, _RoutedSession)
        self._candidate_seq = 0

        self._sealed = {}           # key -> heap of (last, seq, _SealedSession)
        self._sealed_seq = 0
        # Deliverable rows per sink, each held as a treap keyed by
        # (end, start, key); a sink only ever sees rows routed to it.
        self._ready = {sink: None for sink in sink_names}
        self._ready_count = {sink: 0 for sink in sink_names}
        self._frontier = None

    # ------------------------------------------------------------------
    # Public API

    def add(self, source, tick, key, value, *, generation=0):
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
        if key not in self._routes:
            raise KeyError(key)

        slot = (source, generation, tick, key)
        entry = self._slots.get(slot)
        if entry is not None:
            entry[0] += 1
            entry[1] += value
            state = self._keys[key]
            tick_node = _Treap.find(state.ticks, tick)
            tick_node.count += 1
            tick_node.total += value
            _Treap.bump_path(state.ticks, tick, 1, value)
            return

        if len(self._slots) >= self._pending_limit:
            raise BufferFull(
                f"pending limit {self._pending_limit} reached; existing slots still accept events")

        key_existed = key in self._keys
        state = self._keys.get(key)
        if state is None:
            state = _RoutedKeyState()
            touched = 0
        elif _Treap.find(state.ticks, tick) is not None:
            touched = 1
        else:
            touched_sessions = set()
            left = _Treap.floor(state.ticks, tick - 1)
            if left is not None and tick - left.key <= self.gap:
                touched_sessions.add(_Treap.floor(state.sessions, left.key).payload)
            right = _Treap.ceiling(state.ticks, tick + 1)
            if right is not None and right.key - tick <= self.gap:
                touched_sessions.add(_Treap.floor(state.sessions, right.key).payload)
            touched = len(touched_sessions)

        open_delta = 1 - touched
        if open_delta > 0 and self._open_count + open_delta > self._open_limit:
            raise SessionFull(
                f"open limit {self._open_limit} reached; filling, extending or "
                f"joining existing sessions stays allowed")

        self._slots[slot] = [1, value]
        if gen.slots is not None:
            gen.slots.add(slot)

        tick_node = _Treap.find(state.ticks, tick)
        if tick_node is not None:
            # Another (source, generation) already owns this exact tick: the
            # new slot overlays it without adding a distinct tick.
            tick_node.payload.add(slot)
            tick_node.count += 1
            tick_node.total += value
            _Treap.bump_path(state.ticks, tick, 1, value)
            if not key_existed:
                self._keys[key] = state
            return

        if not key_existed:
            self._keys[key] = state
        tick_node = _Treap(tick, self._rng)
        tick_node.count = tick_node.acount = 1
        tick_node.total = tick_node.atotal = value
        tick_node.payload = {slot}
        route_state = self._routes[key]
        if (route_state.frozen_upto is not None
                and tick < route_state.frozen_upto):
            tick_node.route = route_state.sink_at(tick)
        state.ticks = _Treap.insert(state.ticks, tick_node)

        left = _Treap.floor(state.ticks, tick - 1)
        right = _Treap.ceiling(state.ticks, tick + 1)
        joins_left = left is not None and tick - left.key <= self.gap
        joins_right = right is not None and right.key - tick <= self.gap

        if not joins_left and not joins_right:
            session = _RoutedSession(tick, tick + self.gap + 1)
            self._open_count += 1
            self._add_candidate(key, session)
            state.sessions = _Treap.insert(
                state.sessions, self._session_node(session.start, session))
            return

        left_session = (_Treap.floor(state.sessions, left.key).payload
                        if joins_left else None)
        right_session = (_Treap.floor(state.sessions, right.key).payload
                         if joins_right else None)
        if joins_left and joins_right and left_session is not right_session:
            state.sessions = _Treap.erase(state.sessions, left_session.start)
            state.sessions = _Treap.erase(state.sessions, right_session.start)
            self._remove_candidate(left_session)
            self._remove_candidate(right_session)
            merged = _RoutedSession(left_session.start, right_session.end)
            self._open_count -= 1
            self._add_candidate(key, merged)
            state.sessions = _Treap.insert(
                state.sessions, self._session_node(merged.start, merged))
            return

        session = left_session if joins_left else right_session
        new_start = session.start if joins_left else tick
        new_end = max(session.end, tick + self.gap + 1)
        if new_start == session.start and new_end == session.end:
            return
        state.sessions = _Treap.erase(state.sessions, session.start)
        self._remove_candidate(session)
        extended = _RoutedSession(new_start, new_end)
        self._add_candidate(key, extended)
        state.sessions = _Treap.insert(
            state.sessions, self._session_node(extended.start, extended))

    def advance(self, source, watermark, *, generation=0):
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
        _recompute_progress(src)
        self._frontier = _frontier_of(self._sources)
        self._seal()
        self._update_eligibility()
        return ()

    def handoff(self, source, generation, cut):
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
        _recompute_progress(src)
        self._frontier = _frontier_of(self._sources)
        self._seal()
        self._update_eligibility()
        return number

    def set_route(self, key, effective, sink):
        state = self._routes[key]
        if type(effective) is not int:
            raise ValueError("effective must be an integer event time")
        self._check_sink(sink)
        if state.watermark is not None and effective < state.watermark:
            raise LateRoute(
                f"{key}: route change {effective} precedes watermark {state.watermark}")
        existing = _Treap.find(state.changes, effective)
        if existing is None and self._expl >= self._route_limit:
            raise RouteFull(
                f"route limit {self._route_limit} reached; replacing an existing "
                f"effective time stays allowed")
        if existing is None:
            node = _Treap(effective, self._rng, sink)
            state.changes = _Treap.insert(state.changes, node)
            self._expl += 1
        else:
            existing.payload = sink
        return None

    def advance_route(self, key, watermark):
        state = self._routes[key]
        if type(watermark) is not int:
            raise ValueError("watermarks must be nondecreasing integer ticks")
        if state.watermark is not None and watermark < state.watermark:
            raise ValueError("watermarks must be nondecreasing integer ticks")
        state.watermark = watermark
        self._update_eligibility()
        return None

    def compact_routes(self, key):
        state = self._routes[key]
        frontier = self._frontier
        if frontier is None or state.watermark is None:
            return ()
        boundary = frontier if frontier < state.watermark else state.watermark
        # Learn the exact sink of every tick that is about to lose its
        # explicit change *before* the change is removed.  This runs at most
        # once per tick, so repeated compaction never rescans a prefix.
        old_upto = state.frozen_upto
        if old_upto is None or boundary > old_upto:
            self._freeze_routes(key, state, old_upto, boundary)
            state.frozen_upto = boundary
        reclaimed = []
        while True:
            node = _Treap.minimum(state.changes)
            if node is None or node.key >= boundary:
                break
            reclaimed.append(node.key)
            state.baseline = node.payload
            state.changes = _Treap.erase(state.changes, node.key)
            self._expl -= 1
        return tuple(reclaimed)

    def poll(self, sink, max_rows):
        self._check_sink(sink)
        if type(max_rows) is not int or not 1 <= max_rows <= 65_536:
            raise ValueError("max_rows must be an integer from 1 to 65536")
        state = self._sinks[sink]
        available = self._delivery_limit - state.unacked
        take = min(max_rows, available, self._ready_count[sink])
        if take <= 0:
            return None

        rows = []
        for _ in range(take):
            node = _Treap.minimum(self._ready[sink])
            self._ready[sink] = _Treap.erase(self._ready[sink], node.key)
            self._ready_count[sink] -= 1
            rows.append(node.payload[0])
            for slot in node.payload[1]:
                if self._slots.pop(slot, None) is None:
                    continue
                owner = self._sources[slot[0]].generations.get(slot[1])
                if owner is not None and owner.slots is not None:
                    owner.slots.discard(slot)

        state.issued += 1
        receipt = state.issued
        batch = DeliveryBatch(receipt, tuple(rows))
        state.batches[receipt] = batch
        state.unacked += take
        return batch

    def retry(self, sink, receipt):
        self._check_sink(sink)
        if type(receipt) is not int or receipt <= 0:
            raise ValueError("receipt must be a positive integer")
        state = self._sinks[sink]
        if receipt > state.issued:
            raise KeyError(receipt)
        return state.batches.get(receipt)

    def ack(self, sink, receipt):
        self._check_sink(sink)
        if type(receipt) is not int or receipt <= 0:
            raise ValueError("receipt must be a positive integer")
        state = self._sinks[sink]
        if receipt > state.issued:
            raise KeyError(receipt)
        batch = state.batches.pop(receipt, None)
        if batch is None:
            return False
        state.unacked -= len(batch.rows)
        return True

    # ------------------------------------------------------------------
    # Internals

    @staticmethod
    def _check_generation(generation):
        if type(generation) is not int or generation < 0:
            raise ValueError("generation must be a nonnegative integer")

    def _check_sink(self, sink):
        if not isinstance(sink, str) or sink not in self._sink_set:
            raise KeyError(sink)

    def _session_node(self, start, session):
        node = _Treap(start, self._rng)
        node.payload = session
        return node

    def _add_candidate(self, key, session):
        self._candidate_seq += 1
        cand = (session.end, self._candidate_seq)
        session.cand = cand
        node = _Treap(cand, self._rng, (key, session))
        self._candidates = _Treap.insert(self._candidates, node)

    def _remove_candidate(self, session):
        cand = session.cand
        if cand is not None:
            self._candidates = _Treap.erase(self._candidates, cand)
            session.cand = None

    def _replace_session(self, state, key, old, new):
        state.sessions = _Treap.erase(state.sessions, old.start)
        self._remove_candidate(old)
        self._add_candidate(key, new)
        state.sessions = _Treap.insert(
            state.sessions, self._session_node(new.start, new))

    # -- handoff revocation -------------------------------------------------

    def _revoke(self, gen, cut):
        slots = gen.slots
        if not slots:
            gen.slots = None
            return
        for slot in list(slots):
            if slot[2] < cut:
                continue
            entry = self._slots.pop(slot, None)
            if entry is None:
                continue
            _, _, tick, key = slot
            state = self._keys[key]
            tick_node = _Treap.find(state.ticks, tick)
            tick_node.payload.discard(slot)
            tick_node.count -= entry[0]
            tick_node.total -= entry[1]
            _Treap.bump_path(state.ticks, tick, -entry[0], -entry[1])
            if not tick_node.payload:
                state.ticks = _Treap.erase(state.ticks, tick)
                self._repair_after_drop(key, state, tick)
        gen.slots = None

    def _repair_after_drop(self, key, state, tick):
        old = _Treap.floor(state.sessions, tick).payload
        prev = _Treap.floor(state.ticks, tick - 1)
        nxt = _Treap.ceiling(state.ticks, tick + 1)
        in_prev = prev is not None and prev.key >= old.start
        in_next = nxt is not None and nxt.key < old.end

        if not in_prev and not in_next:
            state.sessions = _Treap.erase(state.sessions, old.start)
            self._remove_candidate(old)
            self._open_count -= 1
            if state.ticks is None:
                del self._keys[key]
            return

        if in_prev and in_next and nxt.key - prev.key <= self.gap:
            # The removed tick was interior: the same session survives and its
            # bounds cannot move (both neighbours sit strictly inside them).
            return

        if in_prev and in_next:
            state.sessions = _Treap.erase(state.sessions, old.start)
            self._remove_candidate(old)
            self._open_count += 1
            left_session = _RoutedSession(old.start, prev.key + self.gap + 1)
            self._add_candidate(key, left_session)
            state.sessions = _Treap.insert(
                state.sessions, self._session_node(left_session.start, left_session))
            right_session = _RoutedSession(nxt.key, old.end)
            self._add_candidate(key, right_session)
            state.sessions = _Treap.insert(
                state.sessions, self._session_node(right_session.start, right_session))
            return

        if in_prev:
            new_start, new_end = old.start, prev.key + self.gap + 1
        else:
            new_start, new_end = nxt.key, old.end
        if new_start == old.start and new_end == old.end:
            return
        self._replace_session(state, key, old, _RoutedSession(new_start, new_end))

    # -- sealing and eligibility -------------------------------------------

    def _seal(self):
        frontier = self._frontier
        if frontier is None:
            return
        candidates = self._candidates
        while candidates is not None:
            node = _Treap.minimum(candidates)
            end, _seq = node.key
            if end > frontier:
                break
            key, session = node.payload
            self._candidates = candidates = _Treap.erase(candidates, node.key)
            session.cand = None
            state = self._keys.get(key)
            if state is None:
                continue
            owner_node = _Treap.find(state.sessions, session.start)
            if owner_node is None or owner_node.payload is not session:
                continue
            state.sessions = _Treap.erase(state.sessions, session.start)
            self._open_count -= 1
            last = end - self.gap - 1
            left, rest = _Treap.split(state.ticks, session.start - 1)
            middle, right = _Treap.split(rest, last)
            backing = set()
            for tick_node in self._iter(middle):
                backing.update(tick_node.payload)
            if left is None and right is None:
                del self._keys[key]
            else:
                state.ticks = _Treap.merge(left, right)
            for slot in backing:
                owner = self._sources[slot[0]].generations.get(slot[1])
                if owner is not None and owner.slots is not None:
                    owner.slots.discard(slot)
            self._sealed_seq += 1
            record = _SealedSession(key, session.start, end, last, middle)
            heapq.heappush(self._sealed.setdefault(key, []),
                           (last, self._sealed_seq, record))

    @staticmethod
    def _iter(root):
        stack = []
        node = root
        while stack or node is not None:
            if node is not None:
                stack.append(node)
                node = node.left
            else:
                node = stack.pop()
                yield node
                node = node.right

    def _settle_key(self, key):
        """Make every route-eligible sealed session of ``key`` claimable."""
        state = self._routes[key]
        if state.watermark is None:
            return
        heap = self._sealed.get(key)
        if not heap:
            return
        while heap and heap[0][0] < state.watermark:
            _last, _seq, record = heapq.heappop(heap)
            self._make_ready(record, state)
        if not heap:
            del self._sealed[key]

    def _update_eligibility(self):
        # Only an advanced route watermark can make a session eligible, and a
        # key's heap is sorted by its last tick, so each key settles in O(1)
        # amortised work (plus whatever rows actually become deliverable).
        for key in list(self._sealed):
            self._settle_key(key)

    def _make_ready(self, record, route_state=None):
        if route_state is None:
            route_state = self._routes[record.key]
        fresh = route_state.frozen_upto is not None
        groups = {}
        for tick_node in self._iter(record.ticks):
            sink = tick_node.route
            if sink is None:
                sink = route_state.sink_at(tick_node.key)
                if fresh:
                    tick_node.route = sink
            group = groups.get(sink)
            if group is None:
                # Copy the payload set: later ticks merge into this group, and
                # they must not mutate the first tick node's own slot set.
                groups[sink] = [tick_node.count, tick_node.total,
                                set(tick_node.payload)]
            else:
                group[0] += tick_node.count
                group[1] += tick_node.total
                group[2].update(tick_node.payload)
        for sink, (count, total, slots) in groups.items():
            window = Window(record.start, record.end, record.key, count, total)
            order = (record.end, record.start, record.key)
            node = _Treap(order, self._rng, (window, slots))
            self._ready[sink] = _Treap.insert(self._ready[sink], node)
            self._ready_count[sink] += 1

    def _freeze_routes(self, key, state, old_upto, new_upto):
        """Materialise routes for ticks in ``[old_upto, new_upto)``.

        Future compaction removes every explicit change below ``new_upto``;
        freezing the affected ticks first means the destination stays exact and
        each tick is visited at most once in its lifetime.
        """
        key_state = self._keys.get(key)
        if key_state is not None:
            if old_upto is None:
                iterator = self._iter(key_state.ticks)
            else:
                iterator = _Treap.walk_in_range(key_state.ticks, old_upto,
                                                new_upto - 1)
            for tick_node in iterator:
                if tick_node.key >= new_upto:
                    break
                if tick_node.route is None:
                    tick_node.route = state.sink_at(tick_node.key)

        # Sessions already sealed but still waiting for the watermark own
        # detached tick treaps; freeze those too while their changes survive.
        heap = self._sealed.get(key)
        if heap:
            for _last, _seq, record in heap:
                if record.ticks is None:
                    continue
                if old_upto is None:
                    iterator = self._iter(record.ticks)
                else:
                    iterator = _Treap.walk_in_range(record.ticks, old_upto,
                                                    new_upto - 1)
                for tick_node in iterator:
                    if tick_node.key >= new_upto:
                        break
                    if tick_node.route is None:
                        tick_node.route = state.sink_at(tick_node.key)

