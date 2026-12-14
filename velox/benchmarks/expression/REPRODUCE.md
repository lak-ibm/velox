# Reproduce the expression format comparison

The comparison in [RESULTS.md][initial-results] completed all 32 combinations and
96 timed repetitions successfully. These commands reproduce its build settings,
fixtures and serial measurement arguments. [commands.jsonl][initial-commands]
records the executed preparation and measurement invocations and exit statuses.

Use a clean checkout of measured implementation
`dab47b0fbe4f6f18f42d569d326eae4fbc0a4c02`, based on public revision
`e214f126a910e43f438118b0048f1392c67648b9`. Run from the repository root.
Configure both build directories from that revision before generating fixtures:
the binaries and manifests must record the same clean SHA. A reproduction from
a later revision must generate its own matching fixtures.

The environment uses the public CentOS Stream 9 development image
`ghcr.io/facebookincubator/velox-dev@sha256:bef5887c52509cb0fe8cd83df8e5d920297e8c0dc32b4b985fbe86ed7003d93a`,
with GCC 12.2.1, GCC 14.2.1, CUDA 12.9.86 and Ninja 1.10.2 already available.
The commands below pin CMake to the measured version, 4.3.2. GPU execution
requires the NVIDIA container runtime and access to a supported device; CUDA
architecture 120 matches the GPU used in the report. Hardware, library versions
and the differing reader/evaluator defaults are recorded in
[RESULTS.md][initial-results].

For example, start a shell in that public image from the host checkout:

```bash
docker run --rm -it --gpus all \
  --mount "type=bind,src=$PWD,dst=/velox" --workdir /velox \
  ghcr.io/facebookincubator/velox-dev@sha256:bef5887c52509cb0fe8cd83df8e5d920297e8c0dc32b4b985fbe86ed7003d93a \
  bash
```

All remaining blocks run in that shell. Paths to artifacts are relative to the
repository; compiler paths refer to tools in the image. Nimble comes from the
receiving checkout and cuDF from its bundled pin. CPU configuration explicitly
chooses bundled OpenZL; the recorded GPU AUTO policy resolves to the same pin
because the installed OpenZL package cannot resolve its imported compression
targets. No dependency source replacement or local compatibility shim is needed.

## Record commands and statuses

Use one Bash session for the following blocks. This helper preserves the exact
command, output and exit status, including unsuccessful combinations.

```bash
results_dir=_build/expression-results
mkdir -p "$results_dir"
run_and_record() {
  local label=$1
  shift
  printf '%q ' "$@" > "$results_dir/$label.command"
  printf '\n' >> "$results_dir/$label.command"
  local command_status=0
  "$@" > "$results_dir/$label.stdout" 2> "$results_dir/$label.stderr" || command_status=$?
  printf '%s\t%s\n' "$label" "$command_status" >> "$results_dir/exit-status.tsv"
  return "$command_status"
}
# The container user differs from the owner of the mounted checkout.
git config --global --add safe.directory /velox
run_and_record source-revision git rev-parse HEAD || exit 1
run_and_record source-status git status --short || exit 1
run_and_record cmake-setup uv tool install --force cmake==4.3.2 || exit 1
run_and_record cmake-version cmake --version || exit 1
```

## Build and test

These commands preserve the relevant effective cache flags. `VELOX_MONO_LIBRARY`
is ON in both builds; both use the ordinary Release `-O3 -DNDEBUG` settings and
the receiving checkout's x86 SIMD flags. The CPU cache enables test utilities;
the GPU cache leaves that optional flag OFF. Limit parallel build jobs to the
available memory. Complete both builds before any benchmark command. Toolchain
activation is limited to build/test subshells so the measurement commands inherit
the ordinary container runtime environment, as in the recorded run.

```bash
(
source /opt/rh/gcc-toolset-12/enable || exit 1
run_and_record configure-cpu cmake -S . -B _build/expression-cpu -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_C_COMPILER=/opt/rh/gcc-toolset-12/root/bin/gcc \
  -DCMAKE_CXX_COMPILER=/opt/rh/gcc-toolset-12/root/bin/g++ \
  -DVELOX_MONO_LIBRARY=ON -DVELOX_BUILD_TESTING=ON \
  -DVELOX_BUILD_TEST_UTILS=ON -DVELOX_BUILD_RUNNER=OFF \
  -DVELOX_ENABLE_BENCHMARKS_BASIC=ON -DVELOX_ENABLE_PARQUET=ON \
  -DVELOX_ENABLE_NIMBLE=ON -DVELOX_ENABLE_CUDF=OFF \
  -DVELOX_ENABLE_GEO=OFF -Dopenzl_SOURCE=BUNDLED \
  -DNIMBLE_BUILD_TESTING=OFF || exit 1
run_and_record build-cpu cmake --build _build/expression-cpu \
  --target velox_expression_benchmark_runner velox_expression_benchmark_test \
    velox_benchmark_expr_flat_no_nulls --parallel 6 || exit 1
run_and_record test-cpu ctest --test-dir _build/expression-cpu \
  -R '^velox_expression_benchmark_test$' --verbose || exit 1
) || exit 1

(
source /opt/rh/gcc-toolset-14/enable || exit 1
run_and_record configure-cudf cmake -S . -B _build/expression-gpu -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_C_COMPILER=/opt/rh/gcc-toolset-14/root/bin/gcc \
  -DCMAKE_CXX_COMPILER=/opt/rh/gcc-toolset-14/root/bin/g++ \
  -DCMAKE_CUDA_COMPILER=/usr/local/cuda-12.9/bin/nvcc \
  -DCMAKE_CUDA_HOST_COMPILER=/opt/rh/gcc-toolset-14/root/bin/g++ \
  -DCMAKE_CUDA_ARCHITECTURES=120 \
  -DVELOX_MONO_LIBRARY=ON -DVELOX_BUILD_TESTING=ON \
  -DVELOX_BUILD_TEST_UTILS=OFF -DVELOX_BUILD_RUNNER=OFF \
  -DVELOX_ENABLE_BENCHMARKS_BASIC=ON -DVELOX_ENABLE_PARQUET=ON \
  -DVELOX_ENABLE_NIMBLE=ON -DVELOX_ENABLE_CUDF=ON \
  -DVELOX_ENABLE_UCX_EXCHANGE=OFF -DVELOX_ENABLE_GEO=OFF \
  -Dcudf_SOURCE=BUNDLED || exit 1
run_and_record build-cudf cmake --build _build/expression-gpu \
  --target velox_expression_benchmark_runner velox_expression_benchmark_test \
    velox_cudf_expression_benchmark_test --parallel 12 || exit 1
run_and_record test-cudf ctest --test-dir _build/expression-gpu \
  -R '^(velox_expression_benchmark_test|velox_cudf_expression_benchmark_test)$' \
  --verbose || exit 1
) || exit 1
```

The recorded CPU test run passed 15 tests; the GPU build passed the same
15 portable tests plus six GPU tests, with no skips.

The core/Parquet configuration was also built and tested with CUDA and Nimble
disabled. The following independent build reproduces that portability check;
it is not the Nimble-enabled CPU binary used for the results table.

```bash
(
source /opt/rh/gcc-toolset-12/enable || exit 1
run_and_record configure-parquet-only cmake -S . -B _build/expression-parquet -G Ninja \
  -DCMAKE_BUILD_TYPE=Release \
  -DCMAKE_C_COMPILER=/opt/rh/gcc-toolset-12/root/bin/gcc \
  -DCMAKE_CXX_COMPILER=/opt/rh/gcc-toolset-12/root/bin/g++ \
  -DVELOX_MONO_LIBRARY=ON -DVELOX_BUILD_TESTING=ON \
  -DVELOX_BUILD_TEST_UTILS=ON -DVELOX_BUILD_RUNNER=OFF \
  -DVELOX_ENABLE_BENCHMARKS_BASIC=ON -DVELOX_ENABLE_PARQUET=ON \
  -DVELOX_ENABLE_NIMBLE=OFF -DVELOX_ENABLE_CUDF=OFF \
  -DVELOX_ENABLE_GEO=OFF || exit 1
run_and_record build-parquet-only cmake --build _build/expression-parquet \
  --target velox_expression_benchmark_runner velox_expression_benchmark_test \
  --parallel 6 || exit 1
run_and_record test-parquet-only ctest --test-dir _build/expression-parquet \
  -R '^velox_expression_benchmark_test$' --verbose || exit 1
) || exit 1
```

The original selected in-memory microbenchmark smoke command is separate from
the file-scan measurements; it also completed with exit status 0:

```bash
run_and_record original-microbenchmark \
  _build/expression-cpu/velox/benchmarks/basic/velox_benchmark_expr_flat_no_nulls \
  --bm_regex='^on_(arith|cmp|const)_batch4096##(add_ab|complex_7n|const_2|eq_ab)$' || exit 1
```

## Prepare identical logical inputs

Each schema contains 4,194,304 non-null rows from the existing continuing
`VectorFuzzer::fuzzFlat` stream: seed 123456, generation batches of 4,096 rows,
16 files of 262,144 rows, and row-group/stripe flush targets of 65,536 rows.
`--fast_path=true` records the original `on_*` query configuration.
The arithmetic schema is `(a, b, c, d): DOUBLE` and serves `add_ab` and
`complex_7n`. The comparison schema is `(a, b): DOUBLE` and also serves `const_2`.
Every profile receives the same logical values and ordering for its schema.

```bash
cpu_runner=_build/expression-cpu/velox/benchmarks/expression/velox_expression_benchmark_runner
gpu_runner=_build/expression-gpu/velox/benchmarks/expression/velox_expression_benchmark_runner
profiles=(parquet_none parquet_snappy parquet_zstd nimble_default)
shared_options=(--rows=4194304 --seed=123456 --generator_batch_rows=4096
  --rows_per_file=262144 --rows_per_group=65536 --fast_path=true)
for schema in arithmetic comparison; do
  expression_case=add_ab
  if [ "$schema" = comparison ]; then expression_case=eq_ab; fi
  run_and_record "prepare-$schema" "$cpu_runner" \
    --mode=prepare --expression_case="$expression_case" \
    --data_directory="$results_dir/fixtures/$schema" \
    --profiles=parquet_none,parquet_snappy,parquet_zstd,nimble_default \
    --results="$results_dir/prepare-$schema.json" \
    "${shared_options[@]}" || exit 1
done
```

Preparation verifies every value using fresh readers before publishing
manifests. The manifests identify the source revision, generator options,
schema, rows, writer/library versions and profile settings, and reject
incompatible reuse. [fixture-metadata.json][initial-fixtures] records the
measured fixtures; [RESULTS.md][initial-results] describes their encoding and
compression policies and observations.

## Run the serial matrix

Finish generation, compilation and downloads first. Run the following loop
serially on the same machine. Each case/profile/backend invocation performs
independent untimed host validation, one complete warmup, and three measured
scans with fresh tasks and splits. Both CPU preferred and maximum batch rows
are 65,536. GPU input target rows are separately set to 65,536; native cuDF
Parquet chunk/pass targets are 64/256 MiB. The frontend fixes one task driver,
one execution thread and one I/O thread. The 65,536-row GPU target controls
CPU-reader uploads; it does not impose a row cap on native cuDF Parquet chunks.
JSON records the actual emitted batch sizes.

```bash
matrix_status=0
for backend in cpu cudf; do
  runner=$cpu_runner
  if [ "$backend" = cudf ]; then runner=$gpu_runner; fi
  for expression_case in add_ab const_2 complex_7n eq_ab; do
    case "$expression_case" in
      add_ab|complex_7n) schema=arithmetic ;;
      const_2|eq_ab) schema=comparison ;;
    esac
    for profile in "${profiles[@]}"; do
      label="$backend-$expression_case-$profile"
      run_and_record "$label" "$runner" \
        --mode=run --backend="$backend" --expression_case="$expression_case" \
        --profile="$profile" \
        --manifest="$results_dir/fixtures/$schema/$profile.json" \
        --batch_rows=65536 --gpu_batch_rows=65536 \
        --gpu_chunk_bytes=67108864 --gpu_pass_bytes=268435456 \
        --warmup_runs=1 --repetitions=3 \
        --results="$results_dir/$label.json" \
        "${shared_options[@]}" || matrix_status=1
    done
  done
done
printf 'Matrix exit status: %s\n' "$matrix_status"
test "$matrix_status" -eq 0
```

These are warm OS-cache local scans. CPU timing ends with completed host output.
GPU timing includes H2D, required internal transfers, device output production
and producing-stream synchronization; it excludes only terminal caller D2H.
Every timed scan waits for task drivers to finish. GPU host validation is a
separate untimed run. `eq_ab` remains a Boolean projection and returns every
source row.

Preserve unsuccessful combinations and report formats separately for each
backend. [RESULTS.md][initial-results] documents observed placement and batching,
reader/evaluator defaults, and decimal GB/s calculations. Missing reader byte
counters remain N/A; neither input nor logical throughput measures PCIe bandwidth.

[initial-results]: https://github.com/lak-ibm/velox/blob/expr-bench-results/velox/benchmarks/expression/RESULTS.md
[initial-commands]: https://github.com/lak-ibm/velox/blob/expr-bench-results/velox/benchmarks/expression/commands.jsonl
[initial-fixtures]: https://github.com/lak-ibm/velox/blob/expr-bench-results/velox/benchmarks/expression/fixture-metadata.json
