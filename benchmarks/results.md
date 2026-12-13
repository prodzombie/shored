# Paired benchmark results

Each row summarizes 12 blocks. Lower time ratios are faster.
The interval uses the third and tenth ordered ratios.
See the [workloads and interpretation](README.md) for units and limits.

## Load

| Go CPUs | Variant | ns/op | Time ratio [interval] | B/op | allocs/op | peak-loads/op |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | Distinct | 1,291,786.5 | control | 12229 | 116 | 8 |
| 1 | Limited | 4,945,381.0 | 3.87 [3.69, 4.00] | 13330 | 133 | 2 |
| 2 | Distinct | 1,368,441.5 | control | 12977 | 119 | 8 |
| 2 | Limited | 4,997,772.0 | 3.67 [3.54, 3.74] | 14072 | 135 | 2 |

## ReadLocks / Table / Hot

| Go CPUs | Variant | ns/op | Time ratio [interval] | B/op | allocs/op |
| --- | --- | --- | --- | --- | --- |
| 1 | 1 | 59.6 | control | 0 | 0 |
| 1 | 16 | 58.8 | 0.98 [0.91, 1.02] | 0 | 0 |
| 2 | 1 | 76.4 | control | 0 | 0 |
| 2 | 16 | 73.8 | 0.88 [0.73, 1.13] | 0 | 0 |

## ReadLocks / Lifecycle / Hot

| Go CPUs | Variant | ns/op | Time ratio [interval] | B/op | allocs/op |
| --- | --- | --- | --- | --- | --- |
| 1 | 1 | 75.0 | control | 0 | 0 |
| 1 | 16 | 73.2 | 0.98 [0.88, 1.10] | 0 | 0 |
| 2 | 1 | 111.4 | control | 0 | 0 |
| 2 | 16 | 115.4 | 1.03 [0.94, 1.29] | 0 | 0 |

## PolicyReads / Hot

| Go CPUs | Variant | ns/op | Time ratio [interval] | B/op | allocs/op | batches/op | drops/op |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | Sync | 109.8 | control | 0 | 0 | 1 | 0 |
| 1 | Single | 277.2 | 2.37 [1.72, 2.69] | 0 | 0 | 1 | 0 |
| 1 | Batch | 166.5 | 1.50 [1.30, 1.63] | 0 | 0 | 0.03125 | 0 |
| 1 | Drop | 96.6 | 0.84 [0.76, 0.88] | 0 | 0 | 6e-06 | 0.9998 |
| 2 | Sync | 134.7 | control | 0 | 0 | 1 | 0 |
| 2 | Single | 340.6 | 2.61 [2.38, 2.84] | 0 | 0 | 1 | 0 |
| 2 | Batch | 201.6 | 1.51 [1.43, 1.74] | 0 | 0 | 0.03125 | 0 |
| 2 | Drop | 171.6 | 1.24 [0.98, 1.57] | 0 | 0 | 1.15e-05 | 0.99965 |

## ReadLocks / Table / Disjoint

| Go CPUs | Variant | ns/op | Time ratio [interval] | B/op | allocs/op |
| --- | --- | --- | --- | --- | --- |
| 1 | 1 | 90.6 | control | 0 | 0 |
| 1 | 16 | 89.4 | 1.02 [0.97, 1.13] | 0 | 0 |
| 2 | 1 | 133.7 | control | 0 | 0 |
| 2 | 16 | 87.4 | 0.72 [0.42, 0.99] | 0 | 0 |

## ReadLocks / Lifecycle / Disjoint

| Go CPUs | Variant | ns/op | Time ratio [interval] | B/op | allocs/op |
| --- | --- | --- | --- | --- | --- |
| 1 | 1 | 109.1 | control | 0 | 0 |
| 1 | 16 | 105.9 | 0.95 [0.92, 1.03] | 0 | 0 |
| 2 | 1 | 146.3 | control | 0 | 0 |
| 2 | 16 | 158.2 | 1.01 [0.71, 1.19] | 0 | 0 |

## PolicyReads / Disjoint

| Go CPUs | Variant | ns/op | Time ratio [interval] | B/op | allocs/op | batches/op | drops/op |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | Sync | 187.9 | control | 0 | 0 | 1 | 0 |
| 1 | Single | 477.4 | 2.35 [2.09, 2.97] | 0 | 0 | 1 | 0 |
| 1 | Batch | 289.6 | 1.41 [1.23, 1.92] | 0 | 0 | 0.03125 | 0 |
| 1 | Drop | 146.9 | 0.77 [0.48, 0.94] | 0 | 0 | 8e-06 | 0.9998 |
| 2 | Sync | 335.2 | control | 0 | 0 | 1 | 0 |
| 2 | Single | 769.1 | 2.41 [1.89, 2.59] | 0 | 0 | 1 | 0 |
| 2 | Batch | 498.4 | 1.55 [1.23, 1.65] | 0 | 0 | 0.03125 | 0 |
| 2 | Drop | 279.6 | 0.92 [0.53, 1.11] | 0 | 0 | 2.05e-05 | 0.9994 |

## PolicyReplay / Reuse

| Go CPUs | Variant | ns/op | Time ratio [interval] | B/op | allocs/op | batches/op | drops/op | hits/op | loads/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | Sync | 88,909.5 | control | 22098.5 | 114 | 384 | 0 | 240 | 144 |
| 1 | Single | 105,086.0 | 1.16 [1.11, 1.33] | 21863.5 | 93 | 384 | 0 | 240 | 144 |
| 1 | Batch | 97,581.0 | 1.09 [1.02, 1.18] | 22649 | 93 | 12 | 0 | 240 | 144 |
| 1 | Drop | 63,374.5 | 0.76 [0.66, 0.79] | 22648 | 93 | 1.0015 | 352 | 240 | 144 |
| 2 | Sync | 83,125.5 | control | 22104.5 | 114 | 384 | 0 | 240 | 144 |
| 2 | Single | 142,877.0 | 1.69 [1.37, 1.77] | 21870.5 | 93.5 | 384 | 0 | 240 | 144 |
| 2 | Batch | 136,695.5 | 1.65 [1.40, 1.66] | 22657 | 93 | 12 | 0 | 240 | 144 |
| 2 | Drop | 91,721.5 | 1.11 [0.91, 1.16] | 22666.5 | 93 | 1.6005 | 340.75 | 240 | 144 |

## PolicyReplay / Shifting

| Go CPUs | Variant | ns/op | Time ratio [interval] | B/op | allocs/op | batches/op | drops/op | hits/op | loads/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | Sync | 103,525.5 | control | 23467 | 139 | 384 | 0 | 48.13 | 335.9 |
| 1 | Single | 123,382.5 | 1.17 [1.02, 1.33] | 22098 | 98 | 384 | 0 | 50.04 | 334 |
| 1 | Batch | 112,089.0 | 1.15 [0.93, 1.20] | 22875 | 97 | 12 | 0 | 50 | 334 |
| 1 | Drop | 83,801.5 | 0.79 [0.71, 0.89] | 22648 | 93 | 1.002 | 352 | 48 | 336 |
| 2 | Sync | 101,427.5 | control | 23478.5 | 139 | 384 | 0 | 48.14 | 335.9 |
| 2 | Single | 159,658.5 | 1.54 [1.39, 1.90] | 22091 | 97 | 384 | 0 | 50.065 | 333.9 |
| 2 | Batch | 152,386.5 | 1.45 [1.38, 1.68] | 22900 | 97 | 12 | 0 | 49.91 | 334.1 |
| 2 | Drop | 116,228.0 | 1.12 [1.06, 1.26] | 22670 | 93 | 1.837 | 334.45 | 48.01 | 336 |
