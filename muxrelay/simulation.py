"""End-to-end simulation assembly and report helpers."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional

from .broker import Broker
from .engine import EventLoop, Metrics, percentile
from .scheduler import Scheduler, SchedulerConfig
from .sources import AtLeastOnceSource, BatchSource, Message
from .wal import WAL
from .workload import Event, Scenario, failure_for, service_time_for


@dataclass
class RunResult:
    scenario: str
    topology: str
    metrics: Metrics
    b_watermark: int
    drained: bool
    violations: List[str] = field(default_factory=list)
    summary: Dict[str, float] = field(default_factory=dict)


def run_simulation(
    scn: Scenario,
    topology: str,
    *,
    seed: int = 42,
    total_workers: int = 8,
    tenant_quota: int = 2,
    wal_latency: float = 1.0,
    ack_timeout_a: float = 25.0,
    drain_horizon: float = 2500.0,
    events: Optional[List[Event]] = None,
) -> RunResult:
    loop = EventLoop(seed)
    metrics = Metrics()

    wal = WAL(
        loop,
        metrics,
        mean_latency=wal_latency,
        transient_fail_prob=scn.wal_fail_prob,
    )
    cfg = SchedulerConfig(
        topology=topology,
        total_workers=total_workers,
        tenant_quota=tenant_quota,
        service_time_fn=lambda e, r: service_time_for(scn, e, r),
        failure_fn=lambda e, r: failure_for(scn, e, r),
    )
    scheduler = Scheduler(loop, metrics, cfg)
    source_a = AtLeastOnceSource(loop, metrics, ack_timeout=ack_timeout_a)
    source_b = BatchSource(loop, metrics)
    broker = Broker(loop, metrics, wal, scheduler, source_a, source_b)

    if events is None:
        from .workload import generate_workload

        events = generate_workload(scn, seed)

    # Pending B ingress events are collected per batch boundary; each batch
    # fires once at the delivery time of its last entry, modelling one poll()
    # call that returns the whole ordered batch.
    b_groups: Dict[float, List[Message]] = {}

    for ev in events:
        if ev.kind == "restart_b":
            loop.schedule_at(ev.time, lambda: _restart_b())
            continue
        if ev.src == "A":
            msg = Message(
                src="A",
                seq=ev.seq,
                tenant=ev.tenant,
                first_arrival=ev.time,
                arrived_at=ev.time,
            )
            loop.schedule_at(ev.time, lambda m=msg: source_a.push(m))
        else:
            msg = Message(
                src="B",
                seq=ev.seq,
                tenant=ev.tenant,
                first_arrival=ev.time,
                arrived_at=ev.time,
            )
            boundary = round(ev.time - (ev.time % scn.b_batch_interval))
            b_groups.setdefault(boundary, []).append(msg)

    for boundary, msgs in sorted(b_groups.items()):
        msgs.sort(key=lambda m: m.seq)
        fire_at = max(m.first_arrival for m in msgs) + 0.01
        loop.schedule_at(
            fire_at,
            lambda batch=msgs: source_b.deliver(batch),
        )

    def _restart_b() -> None:
        stale = source_b.restart()
        broker.on_b_restart(stale)

    loop.schedule_at(scn.duration + drain_horizon, scheduler.stop)
    loop.run_until_idle()

    violations = broker.check_invariants() + metrics.invariant_violations
    drained = scheduler.queued == 0 and scheduler.inflight == 0
    result = RunResult(
        scenario=scn.name,
        topology=topology,
        metrics=metrics,
        b_watermark=source_b.watermark,
        drained=drained,
        violations=violations,
    )
    result.summary = summarize(result, scn)
    return result


def summarize(res: RunResult, scn: Scenario) -> Dict[str, float]:
    m = res.metrics
    s: Dict[str, float] = {
        "delivered_A": m.delivered["A"],
        "delivered_B": m.delivered["B"],
        "duplicates_A": m.duplicates["A"],
        "duplicates_B": m.duplicates["B"],
        "persisted_A": m.persisted["A"],
        "persisted_B": m.persisted["B"],
        "acked_A": m.acked["A"],
        "acked_B": m.acked["B"],
        "dispatched": m.dispatched,
        "failures": m.dispatch_failures,
        "retry_success": m.retry_success,
        "dlq": m.dlq,
        "wal_retries": m.wal_retries,
        "stale_acks": m.stale_acks,
        "acklag_A_p50": percentile(m.ack_lag["A"], 50),
        "acklag_A_p95": percentile(m.ack_lag["A"], 95),
        "acklag_A_p99": percentile(m.ack_lag["A"], 99),
        "acklag_A_max": max(m.ack_lag["A"], default=0.0),
        "acklag_A_mean": (sum(m.ack_lag["A"]) / len(m.ack_lag["A"]))
        if m.ack_lag["A"] else 0.0,
        "acklag_B_p50": percentile(m.ack_lag["B"], 50),
        "acklag_B_p95": percentile(m.ack_lag["B"], 95),
        "acklag_B_p99": percentile(m.ack_lag["B"], 99),
        "acklag_B_max": max(m.ack_lag["B"], default=0.0),
        "acklag_B_mean": (sum(m.ack_lag["B"]) / len(m.ack_lag["B"]))
        if m.ack_lag["B"] else 0.0,
        "queuewait_p95": percentile(m.queue_wait, 95),
        "e2e_p95": percentile(m.end_to_end, 95),
        "e2e_max": max(m.end_to_end, default=0.0),
        "stranded_area": m.stranded_area,
        "stranded_A": m.stranded_by_source["A"],
        "stranded_B": m.stranded_by_source["B"],
        "drained": 1 if res.drained else 0,
        "b_watermark": res.b_watermark,
    }
    return s
