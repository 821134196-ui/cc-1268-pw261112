"""Deterministic discrete-event engine and metric collection.

Everything runs on virtual time, so experiments are reproducible and fast.
The simulator is single threaded: callbacks never run concurrently, which makes
the ordering guarantees of the broker (see :mod:`muxrelay.broker`) easy to
reason about while still modelling an arbitrary number of concurrent in-flight
persist/dispatch operations.
"""

from __future__ import annotations

import heapq
import random
from dataclasses import dataclass, field
from typing import Callable, List, Optional


@dataclass(order=True)
class _TimedCallback:
    deadline: float
    seq: int
    callback: Callable[[], None] = field(compare=False)
    cancelled: bool = field(default=False, compare=False)


class EventLoop:
    """Minimal heap-based event loop with cancellable timers."""

    def __init__(self, seed: int = 0) -> None:
        self.rng = random.Random(seed)
        self.now: float = 0.0
        self._heap: List[_TimedCallback] = []
        self._seq = 0
        self._streams: dict[str, random.Random] = {}
        self._root_seed = seed

    def stream(self, name: str) -> random.Random:
        """Deterministic, independent RNG stream for one component.

        Components sharing the loop's root RNG would perturb each other's
        draws (e.g. a scheduler topology change altering WAL failure rolls).
        Named streams keep ingress randomness identical across compared runs.
        """
        if name not in self._streams:
            self._streams[name] = random.Random(
                random.Random(f"{self._root_seed}:{name}").randrange(1 << 31)
            )
        return self._streams[name]

    def schedule(self, delay: float, callback: Callable[[], None]) -> _TimedCallback:
        if delay < 0:
            delay = 0.0
        item = _TimedCallback(self.now + delay, self._seq, callback)
        self._seq += 1
        heapq.heappush(self._heap, item)
        return item

    def schedule_at(self, when: float, callback: Callable[[], None]) -> _TimedCallback:
        return self.schedule(max(0.0, when - self.now), callback)

    def cancel(self, item: Optional[_TimedCallback]) -> None:
        if item is not None:
            item.cancelled = True

    def run_until_idle(self, max_events: int = 2_000_000) -> int:
        return self.run_until(None, max_events)

    def run_until(self, deadline: float | None, max_events: int = 2_000_000) -> int:
        """Process callbacks up to a virtual-time deadline (or until idle)."""
        processed = 0
        while self._heap:
            if deadline is not None and self._heap[0].deadline > deadline:
                break
            item = heapq.heappop(self._heap)
            if item.cancelled:
                continue
            self.now = item.deadline
            item.callback()
            processed += 1
            if processed >= max_events:
                raise RuntimeError("event budget exhausted; possible livelock")
        return processed


def percentile(samples: List[float], p: float) -> float:
    """Linear-interpolation percentile (same convention as numpy's default)."""
    if not samples:
        return 0.0
    ordered = sorted(samples)
    if len(ordered) == 1:
        return ordered[0]
    rank = (p / 100.0) * (len(ordered) - 1)
    low = int(rank)
    high = min(low + 1, len(ordered) - 1)
    frac = rank - low
    return ordered[low] * (1 - frac) + ordered[high] * frac


class Metrics:
    """Flat metric bag shared by every component of one simulation run."""

    def __init__(self) -> None:
        # ingress / dedup
        self.delivered = {"A": 0, "B": 0}          # arrivals handed to the broker
        self.duplicates = {"A": 0, "B": 0}         # re-deliveries of known ids
        self.ingress_rejects = 0
        # persistence
        self.persisted = {"A": 0, "B": 0}
        self.wal_retries = 0
        # acknowledgements (driven strictly by persistence)
        self.acked = {"A": 0, "B": 0}
        self.stale_acks = 0
        # dispatch
        self.dispatched = 0
        self.dispatch_failures = 0
        self.dlq = 0
        self.retry_success = 0
        # latency samples
        self.ack_lag = {"A": [], "B": []}          # first ingress -> ack, ms
        self.queue_wait = []                        # persisted -> first dispatch
        self.end_to_end = []                        # first ingress -> success
        self.retry_delay = []
        # utilization / fairness
        self.busy_area = 0.0
        self.stranded_area = 0.0                    # work present but no usable slot
        self.stranded_by_source = {"A": 0.0, "B": 0.0}
        # liveness of the hand-off invariant
        self.ack_without_persist = 0
        self.invariant_violations: List[str] = []

    def violation(self, description: str) -> None:
        self.invariant_violations.append(description)
        self.ack_without_persist += 1
