"""Merged dispatch scheduler with per-tenant fairness and bounded retry.

Two pool topologies are implemented behind one interface so the experiment can
compare them under identical workloads:

* ``shared``   -- one worker budget for both sources; any idle slot can serve
                  any (source, tenant) queue.
* ``isolated`` -- one worker budget *per source*; source A can never borrow a
                  slot owned by B and vice versa.

Both topologies give every tenant its own FIFO and a per-tenant in-flight cap,
so a slow or failing tenant can only consume its own quota.  Failed entries are
parked with capped exponential backoff (and parked entries hold no slot), which
guarantees that one tenant's poison message cannot pin another tenant's send
slot indefinitely.  Entries past the retry cap move to a DLQ rather than
looping forever.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Deque, Dict, List, Optional, Tuple

from .engine import EventLoop, Metrics

QueueKey = Tuple[str, str]  # (source, tenant)


@dataclass
class Entry:
    src: str
    seq: int
    tenant: str
    first_arrival: float
    durable_at: float
    enqueued_at: float
    attempts: int = 0
    parked_until: float = 0.0

    @property
    def key(self) -> tuple[str, int]:
        return (self.src, self.seq)


@dataclass
class SchedulerConfig:
    topology: str                      # "shared" | "isolated"
    total_workers: int
    tenant_quota: int                  # max in-flight per (source, tenant)
    base_backoff: float = 2.0
    max_backoff: float = 60.0
    max_attempts: int = 8
    service_time_fn: Optional[Callable[[Entry, object], float]] = None
    failure_fn: Optional[Callable[[Entry, object], str]] = None
    pulse_interval: float = 1.0        # stranded-capacity sampling interval


class Scheduler:
    def __init__(
        self,
        loop: EventLoop,
        metrics: Metrics,
        config: SchedulerConfig,
    ) -> None:
        assert config.topology in ("shared", "isolated")
        self.loop = loop
        self.metrics = metrics
        self.cfg = config

        self._queues: Dict[QueueKey, Deque[Entry]] = {}
        self._rr_cursor = 0
        # in-flight counts
        self._tenant_inflight: Dict[QueueKey, int] = {}
        self._pool_inflight: Dict[str, int] = {}
        if config.topology == "shared":
            self._pool_capacity = {"shared": config.total_workers}
        else:
            half = config.total_workers // 2
            rest = config.total_workers - half
            self._pool_capacity = {"A": half, "B": rest}

        self._stopped = False
        self._rng = loop.stream("scheduler")
        loop.schedule(config.pulse_interval, self._pulse)

    # ------------------------------------------------------------------ input
    def submit(self, entry: Entry) -> None:
        """Hand a persisted entry over for dispatch."""
        key = (entry.src, entry.tenant)
        self._queues.setdefault(key, deque()).append(entry)
        self._kick()

    @property
    def queued(self) -> int:
        return sum(len(q) for q in self._queues.values())

    @property
    def inflight(self) -> int:
        return sum(self._pool_inflight.values())

    def stop(self) -> None:
        self._stopped = True

    # --------------------------------------------------------------- fairness
    def _pulse(self) -> None:
        """Sample stranded work: entries waiting while their pool is saturated."""
        if self._stopped:
            return
        for (src, tenant), q in self._queues.items():
            waiting = sum(1 for e in q if e.parked_until <= self.loop.now)
            if waiting and self._pool_full(src):
                self.metrics.stranded_area += self.cfg.pulse_interval
                self.metrics.stranded_by_source[src] += self.cfg.pulse_interval
                break
        self.loop.schedule(self.cfg.pulse_interval, self._pulse)

    def _pool(self, src: str) -> str:
        return "shared" if self.cfg.topology == "shared" else src

    def _pool_full(self, src: str) -> bool:
        pool = self._pool(src)
        return self._pool_inflight.get(pool, 0) >= self._pool_capacity[pool]

    def _kick(self) -> None:
        if self._stopped:
            return
        progress = True
        while progress:
            progress = False
            active = sorted(k for k, q in self._queues.items() if q)
            if not active:
                return
            for i in range(len(active)):
                key = active[(self._rr_cursor + i) % len(active)]
                q = self._queues.get(key)
                if not q:
                    continue
                src, tenant = key
                # Find the first entry not parked in backoff, without
                # reordering the FIFO.
                idx = -1
                for j, e in enumerate(q):
                    if e.parked_until <= self.loop.now:
                        idx = j
                        break
                if idx < 0:
                    continue
                pool = self._pool(src)
                if self._pool_inflight.get(pool, 0) >= self._pool_capacity[pool]:
                    continue
                if self._tenant_inflight.get(key, 0) >= self.cfg.tenant_quota:
                    continue
                entry = q[idx]
                del q[idx]
                if not q:
                    del self._queues[key]
                self._rr_cursor = (self._rr_cursor + 1) % max(1, len(active))
                self._admit(entry, key, pool)
                progress = True

    def _admit(self, entry: Entry, key: QueueKey, pool: str) -> None:
        entry.attempts += 1
        self._tenant_inflight[key] = self._tenant_inflight.get(key, 0) + 1
        self._pool_inflight[pool] = self._pool_inflight.get(pool, 0) + 1
        self.metrics.dispatched += 1
        self.metrics.queue_wait.append(self.loop.now - entry.enqueued_at)

        service = max(0.1, self.cfg.service_time_fn(entry, self._rng))
        self.metrics.busy_area += service
        verdict = self.cfg.failure_fn(entry, self._rng)
        self.loop.schedule(service, lambda: self._complete(entry, key, pool, verdict))

    def _complete(
        self, entry: Entry, key: QueueKey, pool: str, verdict: str
    ) -> None:
        self._tenant_inflight[key] -= 1
        self._pool_inflight[pool] -= 1

        if verdict == "ok" or (verdict == "transient" and entry.attempts >= self.cfg.max_attempts):
            if verdict == "ok":
                if entry.attempts > 1:
                    self.metrics.retry_success += 1
                self.metrics.end_to_end.append(
                    self.loop.now - entry.first_arrival
                )
            else:
                self._to_dlq(entry)
        elif verdict == "permanent":
            self._to_dlq(entry)
        else:
            # transient failure: park with capped exponential backoff.  The
            # slot is already released, so other tenants keep flowing.
            self.metrics.dispatch_failures += 1
            backoff = min(
                self.cfg.max_backoff,
                self.cfg.base_backoff * 2 ** (entry.attempts - 1),
            )
            backoff *= 0.5 + self._rng.random()  # jitter avoids retries syncing
            self.metrics.retry_delay.append(backoff)
            entry.parked_until = self.loop.now + backoff
            self.loop.schedule(backoff, lambda: self._wake(entry))
        self._kick()

    def _wake(self, entry: Entry) -> None:
        if self._stopped:
            return
        entry.parked_until = 0.0
        self.submit(entry)

    def _to_dlq(self, entry: Entry) -> None:
        self.metrics.dlq += 1
        self.metrics.dispatch_failures += 1

    # --------------------------------------------------------------- shutdown
    def drain(self, deadline: float) -> bool:
        """Report whether everything has drained by the deadline.

        The harness owns the event loop; callbacks scheduled during backoff
        keep the loop alive until the queues empty naturally.
        """
        return not self.queued and not self.inflight and self.loop.now < deadline
