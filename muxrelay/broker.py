"""Ingress broker: dedup, durable hand-off, source-specific acknowledgement.

The broker enforces the central safety rule of the system:

    no upstream acknowledgement may cross a message that has not been
    durably handed off.

Concretely:

* Source A (at-least-once) -- every message is acked individually and only
  inside its WAL completion callback.  Redeliveries are deduplicated by
  (source, seq), so a duplicate push can never produce a second ack path and
  the source's lost-ack / timeout mechanism stays idempotent.

* Source B (batch, no skipping) -- batches are acked strictly in delivery
  order, and a batch is only acked once *every* entry it contains is durable.
  Because completion order inside a WAL is arbitrary, the broker additionally
  gates batch acks behind the oldest inflight batch: a fast later batch cannot
  jump over a slow earlier one.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Set

from .engine import EventLoop, Metrics
from .scheduler import Entry, Scheduler
from .sources import AtLeastOnceSource, BatchSource, Message
from .wal import WAL


@dataclass
class Broker:
    loop: EventLoop
    metrics: Metrics
    wal: WAL
    scheduler: Scheduler
    source_a: AtLeastOnceSource
    source_b: BatchSource
    ingress_limit: int = 10_000_000

    _known: Set[tuple[str, int]] = field(default_factory=set)
    _durable: Set[tuple[str, int]] = field(default_factory=set)
    # Authoritative index: one non-durable B seq waits on exactly one batch.
    # Pending sets are derived lazily from this map, avoiding the divergence
    # that arises when several per-batch sets are mutated independently.
    _b_wait_batch: Dict[int, int] = field(default_factory=dict)
    # B entries with a WAL append currently in flight (exactly one per key)
    _b_wal_inflight: Set[int] = field(default_factory=set)
    # seq -> epoch of the latest accepted append; stale callbacks are dropped
    _b_epoch: Dict[int, int] = field(default_factory=dict)
    # seq -> latest Message object carrying its current batch id
    _b_latest_msg: Dict[int, Message] = field(default_factory=dict)
    # for invariant inspection
    _submitted: Set[tuple[str, int]] = field(default_factory=set)

    def _pending_of(self, batch_id: int) -> Set[int]:
        """Materialise the pending set of a batch from the authoritative index."""
        return {s for s, bid in self._b_wait_batch.items() if bid == batch_id}

    def __post_init__(self) -> None:
        self.source_a.bind(self.ingest_a)
        self.source_b.bind(self.ingest_b)

    # ---------------------------------------------------------------- ingress
    def ingest_a(self, msg: Message) -> None:
        if len(self._known) >= self.ingress_limit:
            self.metrics.ingress_rejects += 1
            return
        if msg.key in self._known:
            self.metrics.duplicates["A"] += 1
            # The original in-flight path still owns the ack; the redelivery
            # is safely absorbed without creating a second WAL write.
            return
        self._known.add(msg.key)
        self.wal.append(msg.key, lambda: self._durable_a(msg))

    def _start_b_append(self, msg: Message) -> None:
        """Start exactly one active WAL append for a non-durable B entry."""
        if msg.seq in self._b_wal_inflight:
            return
        epoch = self._b_epoch.get(msg.seq, 0) + 1
        self._b_epoch[msg.seq] = epoch
        self._b_wal_inflight.add(msg.seq)
        self.wal.append(
            msg.key,
            lambda m=msg, e=epoch: self._durable_b(m, e),
        )

    def ingest_b(self, msgs: List[Message]) -> None:
        batch_id = msgs[0].batch_id
        for msg in msgs:
            if len(self._known) >= self.ingress_limit:
                self.metrics.ingress_rejects += 1
                continue
            if msg.key in self._known:
                self.metrics.duplicates["B"] += 1
            else:
                self._known.add(msg.key)

            # Freshest view of the entry; the durability callback resolves the
            # batch through _b_wait_batch, not through this object's id.
            self._b_latest_msg[msg.seq] = msg

            if msg.seq in self._durable:
                # Already handed off: it cannot hold any batch open.
                self._b_wait_batch.pop(msg.seq, None)
                continue
            # A replay must never strand work: every non-durable entry has a
            # live durability path and waits on exactly one (the newest) batch.
            self._b_wait_batch[msg.seq] = batch_id
            self._start_b_append(msg)
        self._advance_b_batches()

    def on_b_restart(self, stale_batch_ids: Set[int]) -> None:
        """Bookkeeping for batches superseded by a B-source replay.

        The replay batch is admitted through :meth:`ingest_b` first, so every
        non-durable stale entry has already been re-pointed at the replay batch
        via ``_b_wait_batch``; stale ids simply no longer appear in the index.
        """
        stale = set(stale_batch_ids)
        for seq, bid in list(self._b_wait_batch.items()):
            if bid in stale:
                # Defensive: should have been re-pointed during replay ingest.
                self.metrics.violation(
                    f"B: seq {seq} left waiting on stale batch {bid}"
                )
                self._b_wait_batch.pop(seq, None)

    # ------------------------------------------------------------- durability
    def _durable_a(self, msg: Message) -> None:
        assert msg.key not in self._durable, "WAL callback must fire once"
        self._durable.add(msg.key)
        self.metrics.persisted["A"] += 1
        # Safety gate: ack strictly after the durable hand-off.
        self.source_a.ack(msg)
        self._dispatch(msg)

    def _durable_b(self, msg: Message, epoch: int) -> None:
        # A newer append superseded this one (entry replayed while the older
        # append was retrying through WAL failures).  Release this generation's
        # in-flight claim; the newer generation owns the entry now.
        if epoch != self._b_epoch.get(msg.seq):
            self._b_wal_inflight.discard(msg.seq)
            return
        self._b_wal_inflight.discard(msg.seq)
        if msg.key in self._durable:
            # An earlier generation already completed the hand-off; make sure
            # no replay re-registered the entry on a waiting batch in between.
            self._b_wait_batch.pop(msg.seq, None)
            return
        self._durable.add(msg.key)
        self.metrics.persisted["B"] += 1

        # Single authoritative index: the entry stops waiting on its batch.
        self._b_wait_batch.pop(msg.seq, None)
        self._advance_b_batches()
        self._dispatch(self._b_latest_msg.get(msg.seq, msg))

    def _advance_b_batches(self) -> None:
        """Ack B batches in order, each only when all its entries are durable."""
        for batch_id in list(self.source_b._inflight):
            if self._pending_of(batch_id):
                # No skipping: a later fully-durable batch must wait here.
                break
            for m in self.source_b._batches[batch_id]:
                assert m.key in self._durable, "no-skip requires every entry durable"
            accepted = self.source_b.ack_prefix(batch_id)
            assert accepted, "batch ordering drifted"

    # ---------------------------------------------------------------- dispatch
    def _dispatch(self, msg: Message) -> None:
        if msg.key in self._submitted:
            return
        self._submitted.add(msg.key)
        entry = Entry(
            src=msg.src,
            seq=msg.seq,
            tenant=msg.tenant,
            first_arrival=msg.first_arrival,
            durable_at=self.loop.now,
            enqueued_at=self.loop.now,
        )
        self.scheduler.submit(entry)

    # ------------------------------------------------------------- validation
    def check_invariants(self) -> List[str]:
        """Verify the safety properties after a run; returns violation strings."""
        violations: List[str] = []

        # 1. Every ack is backed by a durable entry (no ack can outrun the WAL).
        durable_a = {s for (src, s) in self._durable if src == "A"}
        if len(durable_a) < self.metrics.acked["A"]:
            violations.append("A: acked count exceeds durable count")
        durable_b = {s for (src, s) in self._durable if src == "B"}
        if len(durable_b) < self.metrics.acked["B"]:
            violations.append("B: acked count exceeds durable count")

        # 2. B's watermark never passes a non-durable, non-contiguous entry.
        wm = self.source_b.watermark
        if wm >= 0:
            for seq in range(wm + 1):
                if ("B", seq) not in self._durable:
                    violations.append(f"B: watermark {wm} crosses non-durable seq {seq}")
                    break

        # 3. Everything submitted for dispatch was durable first.
        if not self._submitted.issubset(self._durable):
            violations.append("scheduler received entries before durability")

        # 4. Every inflight B batch still has entries waiting on durability,
        #    and every waiting entry belongs to an inflight batch (no orphans).
        inflight_ids = set(self.source_b._inflight)
        for batch_id in inflight_ids:
            if not self._pending_of(batch_id):
                violations.append(f"B: inflight batch {batch_id} has no pending work")
        for seq, batch_id in self._b_wait_batch.items():
            if batch_id not in inflight_ids:
                violations.append(
                    f"B: seq {seq} waits on non-inflight batch {batch_id}"
                )
            if ("B", seq) in self._durable:
                violations.append(f"B: durable seq {seq} still marked waiting")

        # 5. WAL in-flight set has no completed entries left behind.
        for seq in self._b_wal_inflight:
            if ("B", seq) in self._durable:
                violations.append(f"B: durable seq {seq} still flagged WAL-inflight")

        return violations
