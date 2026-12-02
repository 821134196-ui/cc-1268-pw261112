"""Durable hand-off layer (write-ahead log).

This is the boundary at which the broker takes ownership of a message.  An
upstream acknowledgement is legal *only* for messages whose `append` callback
has fired.  The WAL models:

* bounded, variable write latency (one virtual "fsync" per append);
* transient write failures that are transparently retried with backoff, so a
  flaky disk stalls acknowledgement instead of losing data;
* a durability watermark query used by the broker to advance source cursors.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Optional

from .engine import EventLoop, Metrics


@dataclass
class WAL:
    loop: EventLoop
    metrics: Metrics
    mean_latency: float = 1.0
    transient_fail_prob: float = 0.0
    backoff: float = 2.0
    max_attempts: int = 20

    def __post_init__(self) -> None:
        self._rng = self.loop.stream("wal")

    def append(
        self,
        key: tuple[str, int],
        on_durable: Callable[[], None],
        attempt: int = 1,
    ) -> None:
        """Persist one entry; `on_durable` fires exactly once, eventually.

        Transient failures retry with capped backoff *indefinitely*: a
        durability failure may stall acknowledgement (that is the required
        safety trade-off) but must never silently drop an entry.  The attempt
        cap only bounds the backoff growth, not the number of tries.
        """
        latency = max(0.1, self._rng.expovariate(1.0 / self.mean_latency))

        def _done() -> None:
            if self.transient_fail_prob and self._rng.random() < self.transient_fail_prob:
                self.metrics.wal_retries += 1
                backoff = min(
                    self.backoff * self.max_attempts,
                    self.backoff * attempt,
                )
                self.loop.schedule(
                    backoff,
                    lambda: self.append(key, on_durable, attempt + 1),
                )
                return
            on_durable()

        self.loop.schedule(latency, _done)
