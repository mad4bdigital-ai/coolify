# Reservation projection qualification — 2026-12-03

Advisory engineering observation; no reservation release, admission policy change,
or CI reuse is authorized by this document.

## Reproducibility

- Checked source commit: `fa7009dbe042b9eb8b74551518796f6b79cb067e`.
- Verified local Git blob hashes against repository metadata:
  - `cache_budget.py`: `a0a834bb08a705afff5f08fed965e63ae35771fb`
  - `tests/benchmark_reservation_projection.py`: `9c54e97374c3a74baf0ec2eed56bd83d1b7589b1`
- Environment: isolated local Linux container, Python 3.13.5 (not the CI runner or production service).
- Command: `PYTHONPATH=. python tests/benchmark_reservation_projection.py`.
- Each scenario has seven paired direct/memo trials, alternating order, with the
  first pair discarded. Four full scans per trial; 56 timed mode executions,
  48 included in the medians. Memo budget 2 MiB and 192 entries.
- Exact bytes are reread each scan. All observed fixture projection digest
  sequences match; full reservation accounting is not compared.

## Observations

| Jobs | Extra bytes/record | Direct median ms | Memo median ms | Gain | Memo wins | Hits | Misses | Evictions | Retained estimated bytes |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 32 | 0 | 2.305325 | 1.861319 | 19.26% | 6/6 | 192 | 64 | 0 | 63808 |
| 128 | 0 | 9.059887 | 11.607932 | -28.12% | 0/6 | 0 | 1024 | 832 | 191424 |
| 32 | 16384 | 6.246730 | 4.013663 | 35.75% | 6/6 | 192 | 64 | 0 | 1112384 |
| 128 | 16384 | 25.571833 | 32.762019 | -28.12% | 0/6 | 0 | 1024 | 904 | 2085720 |

Cache counters are the final memo trial, not aggregate trial counts. The
fixture output digests were `e9d05e42ecaec2cdd21de51253b80dd33a0d3f4958c28663824c9eb9623d7a04`
for 32 jobs and `0dd8bd02f010d15b4d4f8984b314c7723c2575958e90319391338c40b123b657`
for 128 jobs. Additional synthetic payload is deliberately outside the projected fields.

## Decision

Keep direct reservation accounting as the production default. Even the
positive synthetic cases save only about 0.44 and 2.23 ms across four scans.
The 256-record sequential working set exceeds the 192-entry limit; the
extended working set also exceeds the 2 MiB budget. Repeated eviction gives
zero hits in both large cases. Raising limits or adding a second live index
is not justified by these observations alone.

Before reconsidering integration, measure complete admission-stage costs,
including fresh disk/process/memory observations, lock contention, reservation
disposition, and receipt persistence. Any candidate must demonstrate exact
accounting equivalence for missing, malformed, changing and conflicting
evidence, not merely equal static projections. No runtime authority or
settlement decision may be reused from this benchmark.

The preceding test commit `af9dcf78a896eb34f49589baf5f3b31e2d931e17`
completed GitHub Actions run `47164081197` successfully. That CI result
and this local synthetic benchmark are separate evidence.
