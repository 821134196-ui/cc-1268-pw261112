"""Two upstream sources with deliberately different acknowledgement contracts.

Source A -- :class:`AtLeastOnceSource`
    Individual acks, at-least-once delivery.  The source owns a timeout for
    every un-acked message and re-pushes it when the timeout fires or when the
    ack itself is lost on the wire.  The broker therefore *must* be idempotent
    and acking a redelivery twice must not corrupt the watermark.

Source B -- :class:`BatchSource`
    Batch (cursor) acknowledgements with a strict no-skipping contract.  An ack
    only advances a contiguous prefix: entries the broker has not durably
    stored cannot be jumped over, and after a re-delivery every entry past the
    watermark is replayed in its original order.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Deque, Dict, List, Optional

from .engine import EventLoop, Metrics


@dataclass
class Message:
    src: str                 # "A" or "B"
    seq: int                 # source-local monotonic id
    tenant: str
    first_arrival: float     # virtual time of the *first* delivery (for lag stats)
    arrived_at: float        # virtual time of the current delivery attempt
    source_attempts: int = 1
    batch_id: Optional[int] = None

    @property
    def key(self) -> tuple[str, int]:
        return (self.src, self.seq)


@dataclass
class AtLeastOnceSource:
    """At-least-once source with per-message timeouts and lossy acks."""

    loop: EventLoop
    metrics: Metrics
    ack_timeout: float = 25.0
    ack_loss_prob: float = 0.0
    _broker: Optional[Callable] = None
    _timers: Dict[tuple[str, int], object] = field(default_factory=dict)
    _acked: set = field(default_factory=set)
    _rng: object = field(default=None, repr=False)

    def bind(self, broker_ingest: Callable[[Message], None]) -> None:
        self._broker = broker_ingest
        if self._rng is None:
            self._rng = self.loop.stream("source_a")

    def push(self, msg: Message) -> None:
        """First or repeated delivery of one message.

        Duplicate accounting happens at the broker's dedup point, not here, so
        a redelivery is counted exactly once regardless of path.
        """
        self.metrics.delivered["A"] += 1
        assert self._broker is not None
        self._broker(msg)
        if msg.key not in self._acked:
            self._rearm(msg)

    def _rearm(self, msg: Message) -> None:
        self.loop.cancel(self._timers.get(msg.key))
        self._timers[msg.key] = self.loop.schedule(
            self.ack_timeout, lambda: self._timeout(msg)
        )

    def _timeout(self, msg: Message) -> None:
        if msg.key in self._acked:
            return
        redelivery = Message(
            src=msg.src,
            seq=msg.seq,
            tenant=msg.tenant,
            first_arrival=msg.first_arrival,
            arrived_at=self.loop.now,
            source_attempts=msg.source_attempts + 1,
        )
        self.push(redelivery)

    def ack(self, msg: Message) -> None:
        """Ack one message; may be lost on the wire."""
        if msg.key in self._acked:
            # Duplicate ack for an idempotent re-push: harmless, must not
            # double-count progress.
            self.metrics.stale_acks += 1
            return
        if self.ack_loss_prob and self._rng.random() < self.ack_loss_prob:
            # Ack lost: the timeout still fires and triggers redelivery.
            return
        self._acked.add(msg.key)
        self.loop.cancel(self._timers.pop(msg.key, None))
        self.metrics.acked["A"] += 1
        self.metrics.ack_lag["A"].append(self.loop.now - msg.first_arrival)


@dataclass
class BatchSource:
    """Batch/cursor source that can only ack a contiguous prefix (no skipping)."""

    loop: EventLoop
    metrics: Metrics
    _broker: Optional[Callable] = None
    _watermark: int = -1                 # last acked seq
    _inflight: Deque[int] = field(default_factory=deque)   # batch ids, in order
    _batches: Dict[int, List[Message]] = field(default_factory=dict)
    _arrival: Dict[int, float] = field(default_factory=dict)
    _next_batch: int = 0
    _next_replay_id: int = -1

    def bind(self, broker_ingest: Callable[[List[Message]], None]) -> None:
        self._broker = broker_ingest

    @property
    def watermark(self) -> int:
        return self._watermark

    def deliver(self, msgs: List[Message]) -> int:
        """Deliver one ordered batch; returns its batch id."""
        return self._admit(msgs)

    def _admit(self, msgs: List[Message], batch_id: Optional[int] = None) -> int:
        if batch_id is None:
            batch_id = self._next_batch
            self._next_batch += 1
        for m in msgs:
            m.batch_id = batch_id
            if m.seq not in self._arrival:
                self._arrival[m.seq] = m.first_arrival
            self.metrics.delivered["B"] += 1
        self._batches[batch_id] = msgs
        self._inflight.append(batch_id)
        assert self._broker is not None
        self._broker(msgs)
        return batch_id

    def ack_prefix(self, batch_id: int) -> bool:
        """Ack a batch.  Accepted only if it is the oldest inflight batch."""
        if not self._inflight or self._inflight[0] != batch_id:
            self.metrics.stale_acks += 1
            return False
        self._inflight.popleft()
        msgs = self._batches.pop(batch_id)
        for m in msgs:
            assert m.seq == self._watermark + 1, "batch entries must be contiguous"
            self._watermark = m.seq
            self.metrics.acked["B"] += 1
            self.metrics.ack_lag["B"].append(
                self.loop.now - self._arrival.get(m.seq, m.first_arrival)
            )
        return True

    def restart(self) -> None:
        """Simulate a source reconnect: replay everything past the watermark.

        Entries are replayed as one ordered batch, so a slow entry simply keeps
        the whole replayed prefix unacknowledgeable -- skipping is impossible.
        """
        replay: List[Message] = []
        seen_batches = list(self._batches.values())
        for batch in seen_batches:
            for m in batch:
                if m.seq > self._watermark:
                    replay.append(
                        Message(
                            src="B",
                            seq=m.seq,
                            tenant=m.tenant,
                            first_arrival=self._arrival[m.seq],
                            arrived_at=self.loop.now,
                            source_attempts=m.source_attempts + 1,
                        )
                    )
        # Inflight batches are superseded by one replay batch.  The replay
        # reuses a *negative* batch id (normal ids are non-negative) so it can
        # never collide with a batch that lands after the reconnect, and it is
        # consumed in order at the head of the inflight queue.
        stale = set(self._batches.keys())
        self._inflight.clear()
        self._batches.clear()
        if replay:
            # order must be preserved and de-duplicated by seq
            replay.sort(key=lambda m: m.seq)
            deduped = {m.seq: m for m in replay}
            replay = [deduped[s] for s in sorted(deduped)]
            replay_id = self._next_replay_id
            self._next_replay_id -= 1
            self._admit(replay, batch_id=replay_id)
        return stale
