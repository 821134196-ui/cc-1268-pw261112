"""Deterministic workload generation.

Both topologies in an experiment are driven by the *same* pre-generated event
list and the same RNG seed, so any difference in acknowledgement lag is caused
by the pool topology, never by workload variance.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional

from .engine import EventLoop
from .sources import Message


@dataclass
class Event:
    time: float
    src: str
    seq: int
    tenant: str
    kind: str = "ingress"          # "ingress" | "restart_b"


@dataclass
class Scenario:
    name: str
    duration: float
    rate_a: float                   # messages per virtual ms
    rate_b: float
    tenants: List[str]
    tenant_weights: List[float]
    b_batch_size: int
    b_batch_interval: float
    slow_tenants: frozenset = frozenset()
    slow_factor: float = 6.0
    fail_prob: float = 0.0          # transient failure per attempt
    permanent_prob: float = 0.0
    wal_fail_prob: float = 0.0
    restarts_b: tuple = ()          # virtual times of B-source reconnects
    restart_a_times: tuple = ()     # (start, stop) windows: A timeouts shortened


def generate_workload(scn: Scenario, rng_seed: int) -> List[Event]:
    import random as _random

    rng = _random.Random(rng_seed)
    events: List[Event] = []

    # Source A: independent Poisson arrivals with dense seq space.
    t = 0.0
    seq_a = 0
    if scn.rate_a > 0:
        mean_gap = 1.0 / scn.rate_a
        while t < scn.duration:
            t += rng.expovariate(1.0 / mean_gap)
            if t >= scn.duration:
                break
            tenant = rng.choices(scn.tenants, weights=scn.tenant_weights, k=1)[0]
            events.append(Event(t, "A", seq_a, tenant))
            seq_a += 1

    # Source B: batches produced on a fixed clock, each filling to batch size
    # with sub-ms jitter inside the interval.
    seq_b = 0
    if scn.rate_b > 0 and scn.b_batch_size > 0:
        batches = int(scn.duration // scn.b_batch_interval)
        for bi in range(batches):
            base = (bi + 1) * scn.b_batch_interval
            for j in range(scn.b_batch_size):
                tenant = rng.choices(
                    scn.tenants, weights=scn.tenant_weights, k=1
                )[0]
                jitter = rng.random() * 0.5
                events.append(
                    Event(base + jitter, "B", seq_b, tenant)
                )
                seq_b += 1

    for when in scn.restarts_b:
        events.append(Event(when, "B", -1, "", kind="restart_b"))

    events.sort(key=lambda e: (e.time, 0 if e.kind == "ingress" else 1))
    return events


def service_time_for(scn: Scenario, entry, rng) -> float:
    base = max(0.2, rng.expovariate(1.0 / 1.0))
    if entry.tenant in scn.slow_tenants:
        base *= scn.slow_factor
    return base


def failure_for(scn: Scenario, entry, rng) -> str:
    if rng.random() < scn.permanent_prob:
        return "permanent"
    if rng.random() < scn.fail_prob:
        return "transient"
    return "ok"
