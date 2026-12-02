"""Semantic invariants of the ingress/dispatch proxy.

These tests are deliberately adversarial -- they target the exact promises in
the problem statement rather than happy-path throughput:

1. source A redelivery (at-least-once) is deduplicated and never double-acked;
2. source B batch acks cannot skip a non-durable entry;
3. no ack crosses the durable hand-off boundary;
4. a slow/failing tenant cannot pin other tenants' send slots;
5. B-source reconnect replay preserves the no-skip watermark;
6. isolated pools strand capacity that shared pools can reclaim.
"""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from muxrelay.broker import Broker
from muxrelay.engine import EventLoop, Metrics
from muxrelay.scheduler import Entry, Scheduler, SchedulerConfig
from muxrelay.sources import AtLeastOnceSource, BatchSource, Message
from muxrelay.wal import WAL


def make_pipeline(topology="shared", workers=4, quota=1, ack_timeout=50.0):
    loop = EventLoop(seed=1)
    metrics = Metrics()

    def svc(entry, rng):
        return 10.0 if entry.tenant == "slow" else 1.0

    def fail(entry, rng):
        return "transient" if entry.tenant == "poison" else "ok"

    cfg = SchedulerConfig(
        topology=topology,
        total_workers=workers,
        tenant_quota=quota,
        service_time_fn=svc,
        failure_fn=fail,
        base_backoff=1.0,
        max_backoff=4.0,
        max_attempts=3,
    )
    scheduler = Scheduler(loop, metrics, cfg)
    wal = WAL(loop, metrics, mean_latency=1.0)
    src_a = AtLeastOnceSource(loop, metrics, ack_timeout=ack_timeout)
    src_b = BatchSource(loop, metrics)
    broker = Broker(loop, metrics, wal, scheduler, src_a, src_b)
    return loop, metrics, broker, scheduler, src_a, src_b, wal


HORIZON = 500.0


def drive(loop, scheduler, horizon=HORIZON):
    """Run for a bounded window relative to the current virtual time.

    The scheduler's self-perpetuating pulse timer makes run_until_idle unsafe;
    windows are relative so successive drive() calls keep making progress.
    """
    scheduler._stopped = False
    deadline = loop.now + horizon
    loop.schedule_at(deadline, scheduler.stop)
    loop.schedule_at(loop.now + 0.001, scheduler._kick)
    loop.run_until(deadline)


class SourceASemantics(unittest.TestCase):
    def test_redelivery_is_deduped_and_acked_once(self):
        loop, m, broker, scheduler, a, b, wal = make_pipeline(ack_timeout=5.0)
        m1 = Message("A", 0, "t0", 0.0, 0.0)
        loop.schedule_at(0.0, lambda: a.push(m1))
        drive(loop, scheduler)

        # Ack happened exactly once, after durability.
        self.assertEqual(m.acked["A"], 1)
        self.assertEqual(m.persisted["A"], 1)
        self.assertIn(("A", 0), broker._durable)

        # Simulate a lost ack + timeout: the source redelivers the same id.
        before = m.acked["A"]
        redelivery = Message("A", 0, "t0", 0.0, loop.now, source_attempts=2)
        a.push(redelivery)
        drive(loop, scheduler)
        self.assertEqual(m.duplicates["A"], 1)
        self.assertEqual(m.acked["A"], before)       # no second ack
        self.assertEqual(m.persisted["A"], 1)        # no second WAL write
        self.assertEqual(broker.check_invariants(), [])

    def test_ack_waits_for_wal_completion(self):
        loop, m, broker, scheduler, a, b, wal = make_pipeline()
        # WAL latency means the ack cannot be recorded at ingress time.
        pushed = []
        orig_ack = a.ack
        def guarded_ack(msg):
            self.assertIn(msg.key, broker._durable)
            pushed.append(loop.now)
            return orig_ack(msg)
        a.ack = guarded_ack
        for i in range(10):
            loop.schedule_at(float(i), lambda i=i: a.push(Message("A", i, "t0", float(i), float(i))))
        drive(loop, scheduler)
        self.assertEqual(len(pushed), 10)
        self.assertTrue(all(t > 0 for t in pushed))


class SourceBSemantics(unittest.TestCase):
    def test_batch_ack_requires_full_contiguous_durability(self):
        loop, m, broker, scheduler, a, b, wal = make_pipeline()
        msgs = [Message("B", i, "t0", 0.0, 0.0) for i in range(4)]
        b.deliver(msgs)
        # Nothing acked immediately: fsyncs are pending.
        self.assertEqual(b.watermark, -1)
        drive(loop, scheduler)
        self.assertEqual(b.watermark, 3)
        self.assertEqual(m.acked["B"], 4)
        self.assertEqual(broker.check_invariants(), [])

    def test_out_of_order_wal_completion_cannot_skip(self):
        loop, m, broker, scheduler, a, b, wal = make_pipeline()
        # Manually drive WAL appends: make seq 0 persist very late.
        gate = {"blocked": True}
        orig_append = wal.append
        delayed = []

        def slow_append(key, on_durable, attempt=1):
            if key == ("B", 0):
                delayed.append(on_durable)
                return
            return orig_append(key, on_durable, attempt)

        wal.append = slow_append
        msgs = [Message("B", i, "t0", 0.0, 0.0) for i in range(3)]
        b.deliver(msgs)
        drive(loop, scheduler)
        # seq 1,2 durable but the whole batch is held behind seq 0.
        self.assertIn(("B", 1), broker._durable)
        self.assertIn(("B", 2), broker._durable)
        self.assertNotIn(("B", 0), broker._durable)
        self.assertEqual(b.watermark, -1)

        # Unblock seq 0: the batch acks as one unit, in order.
        wal.append = orig_append
        for cb in delayed:
            cb()
        drive(loop, scheduler)
        self.assertEqual(b.watermark, 2)
        self.assertEqual(broker.check_invariants(), [])

    def test_reconnect_replay_keeps_watermark_and_dedups(self):
        loop, m, broker, scheduler, a, b, wal = make_pipeline(ack_timeout=1000.0)
        first = [Message("B", i, "t0", 0.0, 0.0) for i in range(3)]
        b.deliver(first)
        drive(loop, scheduler)
        self.assertEqual(b.watermark, 2)

        second = [Message("B", i, "t1", 10.0, 10.0) for i in range(3, 6)]
        b.deliver(second)
        # Reconnect before the second batch fully lands.
        loop.advance_test = None
        stale = b.restart()
        broker.on_b_restart(stale)
        drive(loop, scheduler)
        # Replay reuses the same seq ids; watermark stays put until they persist.
        self.assertEqual(m.duplicates["B"], 3)
        self.assertEqual(b.watermark, 5)
        self.assertEqual(m.persisted["B"], 6)
        self.assertEqual(broker.check_invariants(), [])


class TenantFairness(unittest.TestCase):
    def test_failing_tenant_releases_slot_for_others(self):
        loop, m, broker, scheduler, a, b, wal = make_pipeline(
            topology="shared", workers=2, quota=2
        )
        # Two poison entries fill both slots initially, then healthy traffic.
        loop.schedule_at(0.0, lambda: a.push(Message("A", 0, "poison", 0.0, 0.0)))
        loop.schedule_at(0.0, lambda: a.push(Message("A", 1, "poison", 0.0, 0.0)))
        for i in range(2, 8):
            loop.schedule_at(1.0 + i, lambda i=i: a.push(
                Message("A", i, "good", float(i), float(i))))
        drive(loop, scheduler)

        # Poison entries exhausted retries and went to DLQ; all six healthy
        # messages reached end-to-end success.
        self.assertEqual(m.dlq, 2)
        self.assertGreaterEqual(len(m.end_to_end), 6)
        self.assertEqual(broker.check_invariants(), [])

    def test_slow_tenant_cannot_monopolize_quota(self):
        loop, m, broker, scheduler, a, b, wal = make_pipeline(
            topology="shared", workers=4, quota=1
        )
        # A long backlog for the slow tenant plus interleaved fast traffic.
        for i in range(8):
            loop.schedule_at(0.0, lambda i=i: a.push(
                Message("A", i, "slow", 0.0, 0.0)))
        for i in range(8, 16):
            loop.schedule_at(0.5, lambda i=i: a.push(
                Message("A", i, "fast", 0.5, 0.5)))
        drive(loop, scheduler)
        # Fast tenants finished well before the slow backlog drained.
        fast_e2e = sorted(m.end_to_end)[:8]
        self.assertTrue(fast_e2e and fast_e2e[-1] < 60.0)
        self.assertEqual(broker.check_invariants(), [])


class TopologyComparison(unittest.TestCase):
    def test_isolated_strands_when_shared_reclaims(self):
        # Source A alone is overloaded; B stays idle. An isolated B pool must
        # sit unused while the shared pool lends its slots to A.
        from muxrelay.workload import Scenario, generate_workload
        from muxrelay.simulation import run_simulation

        scn = Scenario(
            name="one_sided",
            duration=200.0,
            rate_a=3.0,
            rate_b=0.2,
            tenants=["t0", "t1"],
            tenant_weights=[0.8, 0.2],
            b_batch_size=2,
            b_batch_interval=10.0,
        )
        events = generate_workload(scn, 7)
        iso = run_simulation(scn, "isolated", seed=7, total_workers=4,
                             tenant_quota=2, events=events)
        sh = run_simulation(scn, "shared", seed=7, total_workers=4,
                            tenant_quota=2, events=events)
        self.assertEqual(iso.violations, [])
        self.assertEqual(sh.violations, [])
        # Shared pool delivers at least as much and queues no worse.
        self.assertGreaterEqual(
            sh.metrics.dispatched, iso.metrics.dispatched
        )
        self.assertLess(
            sh.summary["queuewait_p95"], iso.summary["queuewait_p95"]
        )
        self.assertGreater(iso.metrics.stranded_area, 0.0)

    def test_poison_entries_do_not_hold_send_slots_under_load(self):
        # Liveness under sustained failure: every entry must eventually reach
        # success or DLQ; parked (backing-off) entries hold zero worker slots.
        from muxrelay.workload import Scenario, generate_workload
        from muxrelay.simulation import run_simulation

        scn = Scenario(
            name="poison_liveness",
            duration=300.0,
            rate_a=2.0,
            rate_b=1.5,
            tenants=["t0", "t1", "t2"],
            tenant_weights=[0.5, 0.3, 0.2],
            b_batch_size=4,
            b_batch_interval=4.0,
            slow_tenants=frozenset({"t2"}),
            slow_factor=4.0,
            fail_prob=0.35,
            permanent_prob=0.03,
        )
        events = generate_workload(scn, 11)
        res = run_simulation(
            scn, "shared", seed=11, total_workers=6, tenant_quota=2,
            events=events, drain_horizon=3000.0,
        )
        m = res.metrics
        self.assertEqual(res.violations, [])
        self.assertTrue(res.drained, "retry backlog must drain eventually")
        # Every unique message ends in exactly one terminal state: success or DLQ.
        total_messages = m.persisted["A"] + m.persisted["B"]
        self.assertEqual(len(m.end_to_end) + m.dlq, total_messages)
        # A substantial healthy majority succeeds despite the poison rate.
        self.assertGreater(len(m.end_to_end), m.dlq * 3)


if __name__ == "__main__":
    unittest.main(verbosity=2)
