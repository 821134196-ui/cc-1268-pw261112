"""Run the full topology comparison experiment matrix and emit reports.

Usage:
    python3 -m experiments.run_experiments            # writes results/
    python3 -m experiments.run_experiments --quick    # smaller, faster matrix
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
from pathlib import Path
from typing import Dict, List

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from muxrelay.simulation import RunResult, run_simulation
from muxrelay.workload import Scenario, generate_workload

TENANTS = ["t0", "t1", "t2", "t3", "t4"]
WEIGHTS = [0.30, 0.25, 0.20, 0.15, 0.10]

# Columns worth showing side by side; the CSV keeps everything.
COMPARE_COLS = [
    "acked_A",
    "acked_B",
    "acklag_A_mean",
    "acklag_A_p95",
    "acklag_A_p99",
    "acklag_B_mean",
    "acklag_B_p95",
    "acklag_B_p99",
    "queuewait_p95",
    "e2e_p95",
    "stranded_area",
    "stranded_A",
    "stranded_B",
    "dlq",
    "drained",
]


def build_scenarios(quick: bool) -> List[Scenario]:
    if quick:
        duration = 300.0
        slow = frozenset({"t3", "t4"})
        return [
            Scenario("steady", duration, 0.9, 0.9, TENANTS, WEIGHTS, 5, 5.0),
            Scenario(
                "slow_tenant_failures",
                duration,
                0.9,
                0.9,
                TENANTS,
                WEIGHTS,
                5,
                5.0,
                slow_tenants=slow,
                slow_factor=6.0,
                fail_prob=0.25,
                permanent_prob=0.02,
            ),
        ]

    duration = 800.0
    slow = frozenset({"t3", "t4"})
    return [
        Scenario(
            "steady_balanced",
            duration,
            rate_a=0.9,
            rate_b=0.9,
            tenants=TENANTS,
            tenant_weights=WEIGHTS,
            b_batch_size=5,
            b_batch_interval=5.0,
        ),
        Scenario(
            "skewed_slow_tenants",
            duration,
            rate_a=0.9,
            rate_b=0.9,
            tenants=TENANTS,
            tenant_weights=WEIGHTS,
            b_batch_size=5,
            b_batch_interval=5.0,
            slow_tenants=slow,
            slow_factor=6.0,
        ),
        Scenario(
            "failures_and_retries",
            duration,
            rate_a=0.9,
            rate_b=0.9,
            tenants=TENANTS,
            tenant_weights=WEIGHTS,
            b_batch_size=5,
            b_batch_interval=5.0,
            slow_tenants=slow,
            slow_factor=4.0,
            fail_prob=0.30,
            permanent_prob=0.02,
        ),
        Scenario(
            "wal_flap_and_b_reconnect",
            duration,
            rate_a=0.9,
            rate_b=0.9,
            tenants=TENANTS,
            tenant_weights=WEIGHTS,
            b_batch_size=5,
            b_batch_interval=5.0,
            wal_fail_prob=0.25,
            restarts_b=(180.0, 420.0, 650.0),
        ),
        Scenario(
            "bursts",
            duration,
            rate_a=2.2,
            rate_b=1.8,
            tenants=TENANTS,
            tenant_weights=WEIGHTS,
            b_batch_size=8,
            b_batch_interval=4.0,
            slow_tenants=slow,
            slow_factor=5.0,
            fail_prob=0.15,
        ),
        Scenario(
            # The decisive topology test: A is heavily overloaded while B is
            # nearly idle. Isolated pools leave B's workers stranded; a shared
            # pool lends them to A.  Acknowledgement lag for A is where the
            # two designs must diverge most sharply.
            "asymmetric_overload",
            duration,
            rate_a=2.6,
            rate_b=0.15,
            tenants=TENANTS,
            tenant_weights=WEIGHTS,
            b_batch_size=3,
            b_batch_interval=12.0,
            slow_tenants=slow,
            slow_factor=5.0,
            fail_prob=0.10,
        ),
        Scenario(
            # Mirror image: B overloaded, A idle.  Same lending argument in
            # the other direction, exercising batch-ack head-of-line blocking.
            "asymmetric_overload_reverse",
            duration,
            rate_a=0.15,
            rate_b=2.4,
            tenants=TENANTS,
            tenant_weights=WEIGHTS,
            b_batch_size=8,
            b_batch_interval=3.0,
            slow_tenants=slow,
            slow_factor=5.0,
            fail_prob=0.10,
        ),
    ]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--quick", action="store_true")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--out", default=str(Path(__file__).resolve().parents[1] / "results"))
    args = parser.parse_args()

    scenarios = build_scenarios(args.quick)
    out_dir = Path(args.out)
    out_dir.mkdir(parents=True, exist_ok=True)

    results: List[RunResult] = []
    for scn in scenarios:
        # One pre-generated event list is handed to BOTH topologies.
        events = generate_workload(scn, args.seed)
        for topology in ("isolated", "shared"):
            res = run_simulation(
                scn,
                topology,
                seed=args.seed,
                total_workers=args.workers,
                events=events,
            )
            results.append(res)
            status = "OK" if not res.violations and res.drained else "ISSUE"
            print(
                f"[{status}] {scn.name:<26} {topology:<8} "
                f"acked A={res.metrics.acked['A']:>5} B={res.metrics.acked['B']:>5} "
                f"dlq={res.metrics.dlq:>3} violations={len(res.violations)}"
            )
            for v in res.violations[:5]:
                print(f"    !! {v}")

    all_keys = sorted({k for r in results for k in r.summary})
    csv_path = out_dir / "experiment_results.csv"
    with csv_path.open("w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["scenario", "topology"] + all_keys)
        for r in results:
            writer.writerow([r.scenario, r.topology] + [r.summary.get(k, "") for k in all_keys])

    md_path = out_dir / "comparison.md"
    _write_markdown(md_path, results)
    print(f"\nwrote {csv_path}\nwrote {md_path}")

    bad = [r for r in results if r.violations]
    return 1 if bad else 0


def _write_markdown(path: Path, results: List[RunResult]) -> None:
    by_name: Dict[str, Dict[str, RunResult]] = {}
    for r in results:
        by_name.setdefault(r.scenario, {})[r.topology] = r

    def fmt(v: float) -> str:
        if isinstance(v, int) or float(v).is_integer():
            return str(int(v))
        return f"{v:.2f}"

    lines = [
        "# Acknowledgement-lag comparison: per-source isolated vs shared buffer",
        "",
        "All numbers are virtual-time measurements; both topologies consume the",
        "identical pre-generated workload and RNG seed. Lag units match the",
        "workload clock (1 unit ~= 1 ms of broker time).",
        "",
    ]
    for name, pair in by_name.items():
        iso, sh = pair["isolated"], pair["shared"]
        lines.append(f"## {name}")
        lines.append("")
        lines.append("| metric | isolated A/B | shared A/B | Δ shared−isolated |")
        lines.append("|---|---|---|---|")
        for col in COMPARE_COLS:
            a, b = iso.summary[col], sh.summary[col]
            delta = b - a
            arrow = ""
            if col.startswith("acklag") or col in ("queuewait_p95", "e2e_p95", "stranded_area"):
                arrow = " 🟢" if delta < -1e-9 else (" 🔴" if delta > 1e-9 else " =")
            lines.append(
                f"| {col} | {fmt(a)} | {fmt(b)} | {fmt(delta)}{arrow} |"
            )
        lines.append("")
        lines.append(
            f"_duplicates A/B: {iso.metrics.duplicates['A']}/{iso.metrics.duplicates['B']} "
            f"(isolated), {sh.metrics.duplicates['A']}/{sh.metrics.duplicates['B']} (shared); "
            f"WAL retries: {iso.metrics.wal_retries} vs {sh.metrics.wal_retries}; "
            f"retry-success: {iso.metrics.retry_success} vs {sh.metrics.retry_success}_"
        )
        lines.append("")
    path.write_text("\n".join(lines))


if __name__ == "__main__":
    raise SystemExit(main())
