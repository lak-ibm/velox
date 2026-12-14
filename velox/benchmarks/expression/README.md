# File-backed expression benchmarks

The runner evaluates existing Velox expression benchmark cases over local files.
It compares file formats and writer profiles on fixed hardware, separately for
each execution backend. It uses the shared `ExprFlatNoNullsBenchmark` definitions;
the original Folly microbenchmarks retain their names and behavior.
The initial fixtures use their existing non-null DOUBLE inputs.

The two modes measure different work:

- The existing microbenchmark measures `ExprSet::eval`, result flattening and
  output reuse over in-memory input.
- This runner measures a file scan and expression projection through completed
  output, including task creation and driver completion.

`eq_ab` projects a Boolean column. It does not filter rows. Every initial case
returns one result per source row. The measured plan scans only referenced input
columns and leaves reader/operator optimization to normal Velox execution.

## Components

`ExpressionBenchmarkCases` exposes the existing names, expressions, schemas,
fuzzer options and query configurations to both entry points. The original
`ExpressionBenchmarkBuilder` still compiles and registers the Folly benchmarks.

For file-backed execution, `ExpressionBenchmarkData` owns fixture generation,
writer profiles and provenance checks. `ExpressionBenchmarkExecution` constructs
the scan/project plan and supplies independent streaming validation.
`ExpressionBenchmark` runs that prepared plan with fresh splits and bounded
output consumption. The optional `ExpressionBenchmarkCudf` implements the device
output endpoint; the core library has no CUDA dependency. The command-line
frontend composes these pieces and reports the measurements.

## Build

Use the ordinary Velox development environment and a Release build:

```sh
cmake -S . -B _build/expression -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DVELOX_ENABLE_BENCHMARKS_BASIC=ON \
  -DVELOX_ENABLE_PARQUET=ON \
  -DVELOX_ENABLE_NIMBLE=OFF \
  -DVELOX_ENABLE_CUDF=OFF \
  -DVELOX_BUILD_TESTING=ON
cmake --build _build/expression --target velox_expression_benchmark_runner
cmake --build _build/expression --target velox_expression_benchmark_test
ctest --test-dir _build/expression \
  -R '^velox_expression_benchmark_test$' --output-on-failure
```

The CPU/Parquet build requires neither CUDA nor Nimble. Enable
`VELOX_ENABLE_NIMBLE` for the integrated Nimble reader and writer. Enable
`VELOX_ENABLE_CUDF` for the existing optional cuDF backend. Dependencies use the
receiving checkout's normal version pins and feature gates.
With cuDF enabled, also build and run `velox_cudf_expression_benchmark_test`.

The binary is `_build/expression/velox/benchmarks/expression/velox_expression_benchmark_runner`.
`--list_cases` prints shared case names and available writer profiles.

## Prepare and run

Prepare fixtures separately from all measured runs. These commands use
1,048,576 rows, 4,096-row generator batches, 262,144-row files and 65,536-row
row-group/stripe flush targets. Defaults are recorded in the manifests.

```sh
runner=_build/expression/velox/benchmarks/expression/velox_expression_benchmark_runner
"$runner" --mode=prepare --expression_case=add_ab \
  --data_directory=fixtures/arithmetic \
  --profiles=parquet_snappy,parquet_zstd,parquet_none \
  --results=prepare-arithmetic.json
```

The preparation output lists the manifest for each profile. Pass that local
manifest to `--mode=run` with the corresponding `--profile`. For example:

```sh
"$runner" --mode=run --expression_case=add_ab \
  --manifest=fixtures/arithmetic/parquet_snappy.json \
  --profile=parquet_snappy --backend=cpu \
  --batch_rows=65536 --warmup_runs=1 --repetitions=3 \
  --results=add-ab-parquet-snappy-cpu.json
```

`complex_7n` shares the arithmetic schema and can use the same manifests.
Prepare another fixture using `eq_ab` for its two-column schema; `const_2`
can use that fixture. Each expression is read from the shared case definition,
not from a second list of SQL strings. `--fast_path=true` selects the existing
`on_*` query configuration. `--generator_batch_rows` changes generation, while
`--batch_rows` deliberately sets both preferred and maximum CPU output rows.

With Nimble enabled, add `nimble_default` during preparation. This uses normal
`WriterOptions`, with explicit flush boundaries for controlled partitioning.
Parquet profiles differ only in codec: Snappy, Zstd, or uncompressed. Dictionary
encoding is enabled with PLAIN fallback; manifests record the encodings actually
reported by the written Parquet metadata. Codec and encoding are separate
properties. Nimble encoding observations are unavailable in the initial runner
and are recorded as such.

The continuing seeded `VectorFuzzer` produces each bounded input batch once and
writes it to every profile. It does not repeat a small vector to create a large
dataset. Preparation reopens readers and validates every value before publishing
the fixture directory atomically. Reuse requires matching schema, seed, generator
options, row counts, file/group sizes, source version and writer profile, followed
by full value verification. Manifests use relative local file names.

## Timing and correctness

Preparation, registration/backend initialization, plan construction and independent
correctness checking finish before warmup or measurement. Each repetition creates
a new task and new path-only split objects inside the timer. Host-local reads,
decoding, expression execution and output completion are included. Compilation
performed lazily during task execution remains included.

CPU runs end with completed host output, loading lazy values without imposing
flat encoding. cuDF runs include input H2D and necessary internal transfers,
produce device output and synchronize its producing stream before releasing each
batch. Only the final D2H conversion for returning values to the caller is
excluded. Timing stops after the task and all its drivers finish; task destruction
and output-hook restoration complete before the next run. A bounded cursor queue
and streaming consumption avoid retaining the complete result.

cuDF Parquet uses the native GPU reader. Nimble uses the CPU reader followed by
H2D inside execution. A requested cuDF run must have actual GPU projection
execution and device output; otherwise it fails explicitly. CPU-only builds
report cuDF as unsupported. The benchmark-owned device endpoint temporarily
wraps the existing adapter, applies only to its marked query, and restores the
adapter on success and error. Run the standalone harness serially.

Validation uses a separate host-output execution, including D2H for cuDF, and
compares every row against CPU `ExprSet` evaluation of the original generated
values. Types, nulls and cardinality must match. Finite DOUBLE values allow
`1e-12 * max(1, abs(reference))` error; NaNs match NaNs and infinities must match
exactly. Input and output batch boundaries may differ. The initial runner uses
one driver and one I/O thread, preserving split/row order during bounded
validation. It does not insert sorting, checksums or aggregates into the timed
projection.

## Results

The [initial comparison][initial-results] includes separate CPU and cuDF tables,
all repetitions, fixture metadata and [reproduction commands](REPRODUCE.md).

Run generation, downloads and builds to completion before measuring. Use at
least one complete untimed warmup and three serial timed repetitions. These are
warm host-local file scans: correctness checks and warmup populate the OS cache.
They are not cold-storage measurements.

JSON records all repetitions, median elapsed time, source/output rows, emitted
batch sizes, plan, configuration, fixture provenance, operator counters and
requested/actual backend. Failures and unsupported combinations have explicit
statuses and nonzero exit codes.

- Input throughput is canonical reader-requested encoded bytes divided by
  elapsed seconds and `1e9`. The scan's `dwio.storageReadBytes`, when available,
  takes precedence over its `storageReadBytes` alias. Separately reported
  `metadata.storageReadBytes` is added. Reported overreads are already included;
  aliases and `rawInputBytes` are not added again. Missing counters are JSON
  `null` (N/A), not zero. File sizes are fixture metadata, not this numerator.
- Logical throughput counts each referenced fixed-width source column once per
  source row, excluding null masks, divided by elapsed seconds and `1e9`.
  Repeated references do not increase the numerator. It measures full source
  coverage, not selected/decoded bytes.

Both rates are decimal GB/s; neither measures PCIe bandwidth. Present a separate
format-comparison table for each backend on the same hardware. CPU host output
and GPU device output are intentional distinct endpoints, so these tables are
not CPU/GPU speedup comparisons. Save exact commands, exit statuses, build/source
and compiler versions, hardware identity, manifests and every repetition with
the report. Keep generated fixtures and machine-specific logs out of commits.

[initial-results]: https://github.com/lak-ibm/velox/blob/expr-bench-results/velox/benchmarks/expression/RESULTS.md
