# Admission performance convergence — 2026-12-03

## Observed CI history

All four runs completed successfully with OBSERVED_PASS offline observations.
The existing fixture submits 32 local workers in four simultaneous batches,
writes 8 MiB of stdout payload and independently validates all results,
pagination, and replay identity. No remote performance is measured.

| Run | Tests | Admission wall ms | Locked cumulative ms | Capacity cumulative ms | Reservation scan cumulative ms | Intent preparation cumulative ms | Spawn cumulative ms | Lock wait cumulative ms |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 47166206088 | 715 | 1096 | 970.168 | 504.595 | 307.206 | 282.096 | 141.484 | 2199.494 |
| 47166927488 | 724 | 1016 | 887.473 | 414.148 | 257.810 | 268.419 | 161.440 | 2017.702 |
| 47168020975 | 726 | 674 | 583.225 | 220.572 | 148.392 | 210.807 | 128.084 | 1323.476 |
| 47169855046 | 738 | 1504 | 1367.673 | 926.268 | 668.641 | 275.567 | 144.072 | 3060.586 |

Source: bulk_admission_profile and bulk_local_stress records in the respective
GitHub Actions offline-registry-tests job logs. Each stage has 32 samples per
run. Nested stages are not additive; concurrent wait times are not wall time.

## Decision

Admission wall-time median is 1056 ms, range 674–1504 ms. The latest run
is slower than the baseline. Do not claim a stable performance improvement
or attribute the variation to any individual change. Revisions and runner
conditions differ. Reservation scan is the largest varying component.
Worker spawn is relatively stable in these observations.

Keep the existing volume admission lock, fresh capacity and reservation
validation, and atomic evidence publication. Do not introduce an additional
reservation cache or relax admission based on these four samples.

The existing bulk fixture now records ranges of the capacity observations
already collected during admission, including visible CPU, host load,
memory, process limits and worker/reservation counts. This is advisory context,
not a controlled experiment or an additional capacity scan. Qualify further
performance changes with equivalent workload and runtime conditions, repeated
measurements, and preserved functional assertions. No production performance
claim, deployment authorization or required CI omission follows from this report.
