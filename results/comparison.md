# Acknowledgement-lag comparison: per-source isolated vs shared buffer

All numbers are virtual-time measurements; both topologies consume the
identical pre-generated workload and RNG seed. Lag units match the
workload clock (1 unit ~= 1 ms of broker time).

## steady_balanced

| metric | isolated A/B | shared A/B | Δ shared−isolated |
|---|---|---|---|
| acked_A | 697 | 697 | 0 |
| acked_B | 800 | 800 | 0 |
| acklag_A_mean | 1.06 | 1.06 | 0 = |
| acklag_A_p95 | 3.11 | 3.11 | 0 = |
| acklag_A_p99 | 4.19 | 4.19 | 0 = |
| acklag_B_mean | 2.54 | 2.54 | 0 = |
| acklag_B_p95 | 4.79 | 4.79 | 0 = |
| acklag_B_p99 | 6.48 | 6.48 | 0 = |
| queuewait_p95 | 0 | 0 | 0 = |
| e2e_p95 | 4.88 | 4.88 | 0 = |
| stranded_area | 5 | 0 | -5 🟢 |
| stranded_A | 2 | 0 | -2 |
| stranded_B | 3 | 0 | -3 |
| dlq | 0 | 0 | 0 |
| drained | 1 | 1 | 0 |

_duplicates A/B: 0/0 (isolated), 0/0 (shared); WAL retries: 0 vs 0; retry-success: 0 vs 0_

## skewed_slow_tenants

| metric | isolated A/B | shared A/B | Δ shared−isolated |
|---|---|---|---|
| acked_A | 697 | 697 | 0 |
| acked_B | 800 | 800 | 0 |
| acklag_A_mean | 1.06 | 1.06 | 0 = |
| acklag_A_p95 | 3.11 | 3.11 | 0 = |
| acklag_A_p99 | 4.19 | 4.19 | 0 = |
| acklag_B_mean | 2.54 | 2.54 | 0 = |
| acklag_B_p95 | 4.79 | 4.79 | 0 = |
| acklag_B_p99 | 6.48 | 6.48 | 0 = |
| queuewait_p95 | 2.20 | 1.04 | -1.16 🟢 |
| e2e_p95 | 12.66 | 12.85 | 0.19 🔴 |
| stranded_area | 167 | 22 | -145 🟢 |
| stranded_A | 70 | 11 | -59 |
| stranded_B | 97 | 11 | -86 |
| dlq | 0 | 0 | 0 |
| drained | 1 | 1 | 0 |

_duplicates A/B: 0/0 (isolated), 0/0 (shared); WAL retries: 0 vs 0; retry-success: 0 vs 0_

## failures_and_retries

| metric | isolated A/B | shared A/B | Δ shared−isolated |
|---|---|---|---|
| acked_A | 697 | 697 | 0 |
| acked_B | 800 | 800 | 0 |
| acklag_A_mean | 1.06 | 1.06 | 0 = |
| acklag_A_p95 | 3.11 | 3.11 | 0 = |
| acklag_A_p99 | 4.19 | 4.19 | 0 = |
| acklag_B_mean | 2.54 | 2.54 | 0 = |
| acklag_B_p95 | 4.79 | 4.79 | 0 = |
| acklag_B_p99 | 6.48 | 6.48 | 0 = |
| queuewait_p95 | 10.88 | 9.73 | -1.15 🟢 |
| e2e_p95 | 16.15 | 14.70 | -1.45 🟢 |
| stranded_area | 177 | 39 | -138 🟢 |
| stranded_A | 65 | 18 | -47 |
| stranded_B | 112 | 21 | -91 |
| dlq | 35 | 42 | 7 |
| drained | 1 | 1 | 0 |

_duplicates A/B: 0/0 (isolated), 0/0 (shared); WAL retries: 0 vs 0; retry-success: 410 vs 404_

## wal_flap_and_b_reconnect

| metric | isolated A/B | shared A/B | Δ shared−isolated |
|---|---|---|---|
| acked_A | 697 | 697 | 0 |
| acked_B | 800 | 800 | 0 |
| acklag_A_mean | 2.13 | 2.13 | 0 = |
| acklag_A_p95 | 7.73 | 7.73 | 0 = |
| acklag_A_p99 | 13.93 | 13.93 | 0 = |
| acklag_B_mean | 6.44 | 6.44 | 0 = |
| acklag_B_p95 | 13.27 | 13.27 | 0 = |
| acklag_B_p99 | 22.56 | 22.56 | 0 = |
| queuewait_p95 | 0 | 0 | 0 = |
| e2e_p95 | 8.85 | 8.85 | 0 = |
| stranded_area | 8 | 0 | -8 🟢 |
| stranded_A | 5 | 0 | -5 |
| stranded_B | 3 | 0 | -3 |
| dlq | 0 | 0 | 0 |
| drained | 1 | 1 | 0 |

_duplicates A/B: 1/5 (isolated), 1/5 (shared); WAL retries: 457 vs 457; retry-success: 0 vs 0_

## bursts

| metric | isolated A/B | shared A/B | Δ shared−isolated |
|---|---|---|---|
| acked_A | 1726 | 1726 | 0 |
| acked_B | 1600 | 1600 | 0 |
| acklag_A_mean | 1.02 | 1.02 | 0 = |
| acklag_A_p95 | 3.06 | 3.06 | 0 = |
| acklag_A_p99 | 4.30 | 4.30 | 0 = |
| acklag_B_mean | 2.82 | 2.82 | 0 = |
| acklag_B_p95 | 4.74 | 4.74 | 0 = |
| acklag_B_p99 | 5.80 | 5.80 | 0 = |
| queuewait_p95 | 298.96 | 310.47 | 11.51 🔴 |
| e2e_p95 | 304.44 | 311.64 | 7.21 🔴 |
| stranded_area | 937 | 987 | 50 🔴 |
| stranded_A | 101 | 18 | -83 |
| stranded_B | 836 | 969 | 133 |
| dlq | 0 | 0 | 0 |
| drained | 1 | 1 | 0 |

_duplicates A/B: 0/0 (isolated), 0/0 (shared); WAL retries: 0 vs 0; retry-success: 512 vs 482_

## asymmetric_overload

| metric | isolated A/B | shared A/B | Δ shared−isolated |
|---|---|---|---|
| acked_A | 2047 | 2047 | 0 |
| acked_B | 198 | 198 | 0 |
| acklag_A_mean | 1.02 | 1.02 | 0 = |
| acklag_A_p95 | 2.97 | 2.97 | 0 = |
| acklag_A_p99 | 4.39 | 4.39 | 0 = |
| acklag_B_mean | 2.23 | 2.23 | 0 = |
| acklag_B_p95 | 4.26 | 4.26 | 0 = |
| acklag_B_p99 | 4.95 | 4.95 | 0 = |
| queuewait_p95 | 368.53 | 40.37 | -328.16 🟢 |
| e2e_p95 | 370.31 | 47.71 | -322.60 🟢 |
| stranded_area | 1128 | 209 | -919 🟢 |
| stranded_A | 1128 | 209 | -919 |
| stranded_B | 0 | 0 | 0 |
| dlq | 0 | 0 | 0 |
| drained | 1 | 1 | 0 |

_duplicates A/B: 0/0 (isolated), 0/0 (shared); WAL retries: 0 vs 0; retry-success: 210 vs 211_

## asymmetric_overload_reverse

| metric | isolated A/B | shared A/B | Δ shared−isolated |
|---|---|---|---|
| acked_A | 103 | 103 | 0 |
| acked_B | 2128 | 2128 | 0 |
| acklag_A_mean | 1.01 | 1.01 | 0 = |
| acklag_A_p95 | 2.74 | 2.74 | 0 = |
| acklag_A_p99 | 4.15 | 4.15 | 0 = |
| acklag_B_mean | 2.97 | 2.97 | 0 = |
| acklag_B_p95 | 4.87 | 4.87 | 0 = |
| acklag_B_p99 | 6.42 | 6.42 | 0 = |
| queuewait_p95 | 450.06 | 64.72 | -385.33 🟢 |
| e2e_p95 | 450.50 | 70.63 | -379.87 🟢 |
| stranded_area | 1202 | 147 | -1055 🟢 |
| stranded_A | 0 | 0 | 0 |
| stranded_B | 1202 | 147 | -1055 |
| dlq | 0 | 0 | 0 |
| drained | 1 | 1 | 0 |

_duplicates A/B: 0/0 (isolated), 0/0 (shared); WAL retries: 0 vs 0; retry-success: 213 vs 226_
