# Initial file-format comparison

All 32 case/profile/backend combinations completed successfully on December 14,
2026, with full value validation, one untimed warmup and three timed repetitions
each. Within each backend, uncompressed Parquet had the lowest median for every
selected case in this initial warm-cache dataset. These results describe these
inputs, writer profiles and reader defaults; larger files or other distributions
may change the ordering.

The tables compare formats separately for CPU and cuDF on one machine. CPU ends
with host output; cuDF ends with synchronized device output. They do not measure
CPU/GPU speedups or cold-storage performance. The original in-memory expression
microbenchmarks measure different work and are not a performance baseline here.

## Source and environment

- Public base: `e214f126a910e43f438118b0048f1392c67648b9`.
- Measured implementation: `dab47b0fbe4f6f18f42d569d326eae4fbc0a4c02`.
  Both runners were reconfigured and rebuilt from that clean revision before
  preparing fixtures. This report is a subsequent documentation-only change.
- Measurements: 2026-12-14 23:08:57 through 23:09:43 UTC. All generation,
  downloads, builds and tests had finished. The 32 invocations ran serially.
- CPU: Intel Xeon 6975P-C, 16 visible CPUs, one thread per core, one NUMA node,
  KVM guest; 32 MiB L2 and 480 MiB L3 reported. RAM: 64,744,144,896 bytes.
- GPU: NVIDIA RTX PRO 4500 Blackwell Server Edition, 32,623 MiB, driver 620.70.10;
  165 W power limit; reported maximum SM/memory clocks 2,415/12,501 MHz.
- CentOS Stream 9 container; host kernel
  `6.12.120-145.219.amzn2023.x86_64`.
- Public development image:
  `ghcr.io/facebookincubator/velox-dev@sha256:bef5887c52509cb0fe8cd83df8e5d920297e8c0dc32b4b985fbe86ed7003d93a`.
- Release builds, mono library: CPU GCC 12.2.1; cuDF GCC 14.2.1, CUDA 12.9.86,
  CUDA architecture 120. C++ flags include
  `-O3 -DNDEBUG -std=gnu++20 -mavx2 -mfma -mavx -mf16c -mlzcnt -mbmi2`.
  CMake 4.3.2, Ninja 1.10.2, Git 2.50.1; runtime glibc 2.34-290.el9 and
  libstdc++ 11.5.0-16.el9.
- Bundled cuDF 26.12.0 at `037e12a7d232699d9bc9c7ff7030d0a83922baa3`,
  nvCOMP 6.0.0.12; bundled OpenZL at
  `7340a712cce1b8331bec3467600dba99a562e052`. Nimble is the integration in
  the measured Velox revision. Arrow 18.0.0, Snappy 1.1.8, Zstd 1.5.7.

Hardware and compiler versions identify this run; they are not comparison axes.
[REPRODUCE.md](REPRODUCE.md) contains build, test, preparation and measurement
commands. [commands.jsonl](commands.jsonl) records every executed preparation and
matrix command, timestamps and exit status, with paths relative to the repository
root. All 34 commands exited 0. [results.csv](results.csv) preserves unrounded
times, byte numerators, cardinalities, observed batches, placements and statuses.
Empty input-byte/rate fields mean unavailable, not zero.

## Inputs and writer profiles

These are the existing shared `ExprFlatNoNullsBenchmark` cases in their normal
`on_*_batch4096` configuration, with `expression.eval_flat_no_nulls=true`:

| Case | Existing expression | Fixture schema | Logical bytes/source row |
|---|---|---|---:|
| `add_ab` | `a + b` | `(a, b, c, d): DOUBLE` | 16 |
| `const_2` | `(a + 1.5) * 2.0` | `(a, b): DOUBLE` | 8 |
| `complex_7n` | `(a + b) * c + (a - d) * b` | `(a, b, c, d): DOUBLE` | 32 |
| `eq_ab` | `a = b` | `(a, b): DOUBLE` | 16 |

Every fixture has 4,194,304 non-null rows. The unchanged `VectorFuzzer::fuzzFlat`
options use a continuing seed-123456 stream in bounded 4,096-row batches; no tiny
vector is repeated. The default options exclude negative values, NaNs, infinities,
signed zeros and extremes. There are 16 files per schema/profile, each with
262,144 rows and four 65,536-row groups/stripes. Values, row order, schema and
partitioning are identical across profiles for each case. `eq_ab` produces a
Boolean projection and returns every source row; no filtering case is included.

| Profile | Compression | Encoding policy and observations |
|---|---|---|
| `parquet_none` | Uncompressed | Dictionary enabled, PLAIN fallback; page V1 |
| `parquet_snappy` | Snappy, library default | Same policy |
| `parquet_zstd` | Zstd, library default level | Same policy |
| `nimble_default` | Normal writer Zstd level 3 | Normal `ManualEncodingSelectionPolicyFactory`; observations unavailable |

Every Parquet footer reports the encoding set `PLAIN`, `RLE`, `RLE_DICTIONARY` and
`created_by = parquet-cpp-velox version 0.0.0`; the implementation is identified
by the Velox SHA above. These codec names are not encodings. Nimble retains its
normal compression acceptance ratio, minimum size and encoding candidate factors.
The explicit stripe flush occurs before its default 256 MiB raw-stripe byte cap.
[fixture-metadata.json](fixture-metadata.json) condenses all eight manifests,
including every file's size, row count, generator options, writer settings and
observed groups/encodings. Fixtures are locally generated and are not committed.

## Execution and timing

All runs use one task driver, one execution executor thread and one I/O executor
thread. CPU preferred and maximum output rows are both 65,536; preferred output
bytes are 1 GiB. The GPU input upload target is separately 65,536 rows; native
cuDF Parquet chunk/pass targets are 64/256 MiB. Actual batching differs by reader:

| Backend / format | Observed execution | Output batches per repetition |
|---|---|---|
| CPU / all profiles | `TableScan → FilterProject → CallbackSink` | 64 × 65,536 rows |
| cuDF / Parquet | Native cuDF `TableScan → CudfFilterProject → CallbackSink` | 16 × 262,144 rows |
| cuDF / Nimble | CPU `TableScan → CudfFromVelox → CudfFilterProject → CallbackSink` | 64 × 65,536 rows |

The measured plan scans referenced columns and uses ordinary execution. No
extra aggregation, sorting or forced full-column decode is inserted. cuDF's
CPU-fallback setting is enabled for the mixed Nimble plan, but every measured
projection was observed to execute in `CudfFilterProject` and produce device
output. Native reader placement is checked independently of the requested label.

The timer includes task creation, fresh path-only split submission, local file
reading, decoding, expression execution, bounded output consumption and completion
of task drivers. CPU output loads lazy values without requiring flat encoding.
cuDF includes H2D and required internal transfers, and synchronizes the producing
stream before releasing each device batch. Only the final caller D2H conversion
is excluded; `CudfToVelox` appears in the separate untimed host validation. Task
destruction and output-adapter restoration finish before the next repetition.

Generation, writing, schema/plan setup, backend initialization and correctness
checks are outside timing. Compilation performed lazily during task execution
remains included. The frontend does not initialize `AsyncDataCache`; validation
and warmup populate the OS/file cache, and no cache eviction is attempted.

Normal CPU-reader defaults are retained, including for Nimble feeding cuDF:
8 MiB file preload threshold, 256 KiB Parquet and 8 MiB Nimble speculative
footer reads, and one prefetched Parquet row group. Native cuDF reads Parquet
footers through its own API. Shared connector defaults are an 8 MiB load quantum,
128 MiB maximum coalesced read and `512kB` maximum coalescing distance; the query
allows two split preloads per driver. cuDF uses buffered input, no column-chunk
preload, no I/O submission serialization, an async memory resource and no
concatenation optimization.
AST and JIT are enabled at default priorities 100/101; individual evaluator
selection is not instrumented. nvCOMP uses its STABLE policy and automatic
decompression selection; no claim is made about the selected accelerator.

## Byte accounting

Both rates are decimal GB/s: bytes / elapsed seconds / 1e9. The table uses the
median of the three complete-scan times. The byte numerator is constant across
those repetitions for each row.

- Input throughput uses the scan's canonical `dwio.storageReadBytes`, or its
  `storageReadBytes` alias if the former is absent, plus separately reported
  `metadata.storageReadBytes`. Reported overreads are included once. Aliases and
  `rawInputBytes` are not added again. These are reader requests, including
  requests satisfied from warm cache, not physical storage-device traffic.
- Logical throughput uses source rows times the distinct referenced DOUBLE
  columns once (8 bytes each), excluding null masks. Repeated references do not
  inflate the count. This is full source coverage; none of these cases prunes
  rows. It is not a measured decoded-vector byte count.
- Nimble input throughput is N/A in all eight rows. Its small-file preload calls
  `ReadFileInputStream::read`, which updates `rawBytesRead` without the exported
  data-request counter. The available metadata counter describes subsequent
  reads from the preloaded copy and is incomplete on its own. File size and
  decoded bytes are not used as replacements.

CPU Parquet can request more bytes than the files contain: files below 8 MiB are
preloaded in full, and selected chunks are subsequently requested normally. All
arithmetic Zstd files and all two-column files meet that threshold; arithmetic
uncompressed/Snappy files exceed it. For example, CPU `add_ab` Zstd reports
130,120,378 preload bytes + 65,022,544 selected chunk bytes + 6,926 overread bytes
= 195,149,848 bytes. Independent footer inspection reproduced every CPU Parquet
request numerator. This reader behavior affects these measurements and explains
why a higher input GB/s need not mean a lower elapsed time. Neither throughput
metric measures PCIe bandwidth.

## cpu: completed host output

| Case | Profile | Source / output rows | Repetitions (ms) | Median (ms) | Input GB/s | Logical GB/s |
|---|---|---:|---|---:|---:|---:|
| `add_ab` | `parquet_none` | 4,194,304 / 4,194,304 | 27.616, 28.197, 26.211 | 27.616 | 3.191 | 2.430 |
| `add_ab` | `parquet_snappy` | 4,194,304 / 4,194,304 | 76.572, 75.476, 78.151 | 76.572 | 1.029 | 0.876 |
| `add_ab` | `parquet_zstd` | 4,194,304 / 4,194,304 | 81.168, 82.620, 81.518 | 81.518 | 2.394 | 0.823 |
| `add_ab` | `nimble_default` | 4,194,304 / 4,194,304 | 91.533, 92.383, 91.586 | 91.586 | N/A | 0.733 |
| `const_2` | `parquet_none` | 4,194,304 / 4,194,304 | 20.123, 19.803, 19.852 | 19.852 | 6.342 | 1.690 |
| `const_2` | `parquet_snappy` | 4,194,304 / 4,194,304 | 39.264, 39.048, 39.160 | 39.160 | 2.857 | 0.857 |
| `const_2` | `parquet_zstd` | 4,194,304 / 4,194,304 | 43.023, 42.749, 42.533 | 42.749 | 2.282 | 0.785 |
| `const_2` | `nimble_default` | 4,194,304 / 4,194,304 | 46.354, 46.888, 46.804 | 46.804 | N/A | 0.717 |
| `complex_7n` | `parquet_none` | 4,194,304 / 4,194,304 | 64.066, 59.633, 58.796 | 59.633 | 2.885 | 2.251 |
| `complex_7n` | `parquet_snappy` | 4,194,304 / 4,194,304 | 151.880, 156.254, 150.444 | 151.880 | 1.010 | 0.884 |
| `complex_7n` | `parquet_zstd` | 4,194,304 / 4,194,304 | 164.604, 163.993, 163.947 | 163.993 | 1.587 | 0.818 |
| `complex_7n` | `nimble_default` | 4,194,304 / 4,194,304 | 196.684, 195.718, 199.780 | 196.684 | N/A | 0.682 |
| `eq_ab` | `parquet_none` | 4,194,304 / 4,194,304 | 35.906, 36.237, 35.892 | 35.906 | 4.675 | 1.869 |
| `eq_ab` | `parquet_snappy` | 4,194,304 / 4,194,304 | 82.546, 82.806, 82.244 | 82.546 | 1.807 | 0.813 |
| `eq_ab` | `parquet_zstd` | 4,194,304 / 4,194,304 | 91.035, 89.672, 90.098 | 90.098 | 1.443 | 0.745 |
| `eq_ab` | `nimble_default` | 4,194,304 / 4,194,304 | 102.116, 101.864, 103.659 | 102.116 | N/A | 0.657 |

## cudf: synchronized device output

| Case | Profile | Source / output rows | Repetitions (ms) | Median (ms) | Input GB/s | Logical GB/s |
|---|---|---:|---|---:|---:|---:|
| `add_ab` | `parquet_none` | 4,194,304 / 4,194,304 | 45.466, 44.150, 43.964 | 44.150 | 1.925 | 1.520 |
| `add_ab` | `parquet_snappy` | 4,194,304 / 4,194,304 | 118.215, 117.550, 117.584 | 117.584 | 0.643 | 0.571 |
| `add_ab` | `parquet_zstd` | 4,194,304 / 4,194,304 | 177.392, 175.706, 176.254 | 176.254 | 0.375 | 0.381 |
| `add_ab` | `nimble_default` | 4,194,304 / 4,194,304 | 106.285, 106.250, 106.590 | 106.285 | N/A | 0.631 |
| `const_2` | `parquet_none` | 4,194,304 / 4,194,304 | 37.056, 36.767, 36.653 | 36.767 | 1.170 | 0.913 |
| `const_2` | `parquet_snappy` | 4,194,304 / 4,194,304 | 112.560, 112.073, 111.862 | 112.073 | 0.342 | 0.299 |
| `const_2` | `parquet_zstd` | 4,194,304 / 4,194,304 | 162.676, 161.530, 161.052 | 161.530 | 0.208 | 0.208 |
| `const_2` | `nimble_default` | 4,194,304 / 4,194,304 | 60.770, 60.266, 61.008 | 60.770 | N/A | 0.552 |
| `complex_7n` | `parquet_none` | 4,194,304 / 4,194,304 | 64.881, 62.268, 60.025 | 62.268 | 2.712 | 2.155 |
| `complex_7n` | `parquet_snappy` | 4,194,304 / 4,194,304 | 132.912, 130.772, 130.335 | 130.772 | 1.148 | 1.026 |
| `complex_7n` | `parquet_zstd` | 4,194,304 / 4,194,304 | 196.256, 193.581, 191.819 | 193.581 | 0.677 | 0.693 |
| `complex_7n` | `nimble_default` | 4,194,304 / 4,194,304 | 205.730, 206.375, 206.496 | 206.375 | N/A | 0.650 |
| `eq_ab` | `parquet_none` | 4,194,304 / 4,194,304 | 45.060, 43.570, 43.521 | 43.570 | 1.950 | 1.540 |
| `eq_ab` | `parquet_snappy` | 4,194,304 / 4,194,304 | 118.411, 117.582, 117.305 | 117.582 | 0.643 | 0.571 |
| `eq_ab` | `parquet_zstd` | 4,194,304 / 4,194,304 | 179.397, 176.191, 176.514 | 176.514 | 0.374 | 0.380 |
| `eq_ab` | `nimble_default` | 4,194,304 / 4,194,304 | 108.114, 105.263, 105.219 | 105.263 | N/A | 0.638 |

## Validation and limits

Every matrix invocation checked all 4,194,304 output rows in a separate untimed
host-output run against CPU `ExprSet` evaluation of the original generated input.
Output types, nulls and cardinality must match; finite DOUBLE tolerance is
`1e-12 * max(1, abs(reference))`, NaNs match NaNs, and infinities match exactly.
Validation streams bounded batches with one driver and ordered split submission,
so it requires neither retaining nor sorting complete output. Preparation also
reopened readers and verified every converted value before publication.

The CPU/Parquet build passed 15 focused tests with CUDA and Nimble disabled;
enabling Nimble also passed all 15. The cuDF/Nimble build passed the 15 portable
tests and all six GPU tests, with no skips. Coverage includes continuing generator
semantics, nullable/special values, multiple batches, a mismatch after the first
file, fixture/profile rejection, fresh splits, cancellation/deletion, actual
batch limits, canonical counters, completed device output, H2D, separate host
validation, endpoint rejection and adapter restoration. The four selected original
microbenchmark names also ran successfully. Relevant format, license, whitespace,
header-ownership and CPU/GPU clang-tidy checks passed. The full pre-commit bootstrap
encountered the unrelated zizmor Python requirement (Python 3.10 versus the
environment's 3.9); all applicable hooks were run individually. Pinned
clang-tidy 18 also reports unsupported configuration keys in dependency files,
and the CPU frontend has a nonfatal `google-build-using-namespace` style warning.

All requested matrix combinations succeeded: 96 timed scans, 32 warmups and
32 host validation scans. These are small, single-driver, warm-cache initial
measurements, not a broad workload study. Three repetitions expose run variation
but do not establish statistical confidence intervals. Parallel validation,
filtering workloads and actual Nimble encoding observations are outside this
initial frontend. The benchmark owns a temporary process-global cuDF adapter;
use the standalone runner serially. CPU-only builds explicitly reject cuDF
requests. The missing Nimble request counter and native reader batch differences
remain visible in the data rather than being normalized away.
