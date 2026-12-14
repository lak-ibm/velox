/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#include <algorithm>
#include <fstream>
#include <iostream>
#include <limits>

#include <folly/ScopeGuard.h>
#include <folly/String.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/executors/IOThreadPoolExecutor.h>
#include <folly/init/Init.h>
#include <folly/json.h>

#include "velox/benchmarks/expression/ExpressionBenchmarkExecution.h"
#include "velox/common/file/FileSystems.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#ifdef VELOX_EXPRESSION_BENCHMARK_CUDF
#include "velox/benchmarks/expression/ExpressionBenchmarkCudf.h"
#include "velox/experimental/cudf/CudfConfig.h"
#include "velox/experimental/cudf/exec/CudfConversion.h"
#endif

DEFINE_string(
    mode,
    "run",
    "prepare generates, writes and verifies fixtures outside timing; run verifies, warms up and measures local files. "
    "Timing includes fresh task/splits, reading, decoding, expressions, output and driver completion, "
    "including lazy task-time compilation. Plan preparation, backend initialization and validation are excluded.");
DEFINE_string(
    expression_case,
    "add_ab",
    "Existing ExprFlatNoNullsBenchmark case name (use --list_cases).");
DEFINE_bool(
    list_cases,
    false,
    "List existing shared expression cases and supported format profiles.");
DEFINE_string(
    data_directory,
    "",
    "Local fixture directory for --mode=prepare. Published only after full verification.");
DEFINE_string(
    profiles,
    "parquet_snappy,parquet_zstd,parquet_none",
    "Comma-separated writer profiles for prepare; nimble_default requires VELOX_ENABLE_NIMBLE.");
DEFINE_string(
    manifest,
    "",
    "Local fixture manifest for --mode=run; file payloads are read during task execution.");
DEFINE_string(
    profile,
    "parquet_snappy",
    "Expected writer profile of the input manifest.");
DEFINE_string(
    backend,
    "cpu",
    "cpu: completed host output; cudf: completed synchronized device output, H2D included, terminal D2H excluded. Internal transfers stay timed.");
DEFINE_string(
    results,
    "",
    "Optional JSON output file, including individual repetitions and failures.");
DEFINE_uint64(
    rows,
    1'048'576,
    "Source rows, identical across profiles. Must match manifest provenance.");
DEFINE_uint64(
    seed,
    123456,
    "Deterministic continuing VectorFuzzer seed. Must match manifest.");
DEFINE_uint32(
    generator_batch_rows,
    4096,
    "Existing generator batch size; must match manifest. Does not set scan batch size.");
DEFINE_uint64(
    rows_per_file,
    262144,
    "Controlled fixture file row count; must match manifest.");
DEFINE_uint64(
    rows_per_group,
    65536,
    "Parquet row-group / Nimble stripe flush row target; must match manifest.");
DEFINE_uint32(
    batch_rows,
    65536,
    "Both preferred and maximum CPU output batch rows.");
DEFINE_uint32(
    gpu_batch_rows,
    65536,
    "Separate CPU-reader-to-GPU input batch target.");
DEFINE_uint64(
    gpu_chunk_bytes,
    64UL << 20,
    "Native cuDF Parquet reader output chunk target in bytes.");
DEFINE_uint64(
    gpu_pass_bytes,
    256UL << 20,
    "Native cuDF Parquet reader pass memory target in bytes.");
DEFINE_bool(
    fast_path,
    true,
    "Select the existing on_* query configuration (false selects off_*).");
DEFINE_uint32(
    warmup_runs,
    1,
    "Full untimed scans before timing (at least one).");
DEFINE_uint32(
    repetitions,
    3,
    "Timed complete scans with fresh tasks/splits (at least three).");

namespace facebook::velox {
namespace {

constexpr const char* kCpuConnectorId = "expression_cpu";
constexpr const char* kGpuConnectorId = "expression_cudf";

folly::dynamic stringMap(
    const std::unordered_map<std::string, std::string>& values) {
  folly::dynamic result = folly::dynamic::object();
  for (const auto& [key, value] : values) {
    result[key] = value;
  }
  return result;
}

folly::dynamic summarizeRun(
    const ExpressionBenchmarkResult& run,
    const core::PlanNodeId& scanId) {
  folly::dynamic result =
      folly::dynamic::object("elapsed_seconds", run.elapsedSeconds)(
          "output_rows", run.rows)("output_batches", run.outputBatches)(
          "min_output_batch_rows", run.minBatchRows)(
          "max_output_batch_rows", run.maxBatchRows)(
          "device_output_rows", run.deviceOutputRows);
  const auto bytes = expressionBenchmarkInputBytes(run.taskStats, scanId);
  result["reader_requested_bytes"] =
      bytes ? folly::dynamic(*bytes) : folly::dynamic(nullptr);
  auto operators = folly::dynamic::array();
  for (const auto& pipeline : run.taskStats.pipelineStats) {
    for (const auto& operation : pipeline.operatorStats) {
      folly::dynamic entry =
          folly::dynamic::object("plan_node", operation.planNodeId)(
              "operator", operation.operatorType)(
              "raw_input_rows", operation.rawInputPositions)(
              "output_rows", operation.outputPositions);
      folly::dynamic counters = folly::dynamic::object();
      for (const auto& [name, metric] : operation.runtimeStats) {
        counters[name] = metric.sum;
      }
      entry["runtime_counter_sums"] = std::move(counters);
      operators.push_back(std::move(entry));
    }
  }
  result["operators"] = std::move(operators);
  return result;
}

exec::CursorParameters cursorParameters(
    const ExpressionBenchmarkDefinition& definition,
    const std::string& connectorId,
    folly::Executor* executor,
    bool gpu) {
  auto configs = definition.queryConfigs;
  configs[core::QueryConfig::kPreferredOutputBatchRows] =
      std::to_string(FLAGS_batch_rows);
  configs[core::QueryConfig::kMaxOutputBatchRows] =
      std::to_string(FLAGS_batch_rows);
  configs[core::QueryConfig::kPreferredOutputBatchBytes] =
      std::to_string(1UL << 30);
#ifdef VELOX_EXPRESSION_BENCHMARK_CUDF
  configs[cudf_velox::CudfConfig::kCudfEnabled] = gpu ? "true" : "false";
  configs[cudf_velox::CudfConfig::kCudfAllowCpuFallback] = "true";
  configs[cudf_velox::CudfFromVelox::kGpuBatchSizeRows] =
      std::to_string(FLAGS_gpu_batch_rows);
#endif
  exec::CursorParameters parameters;
  parameters.maxDrivers = 1;
  parameters.copyResult = false;
  parameters.bufferedBytes = 1UL << 20;
  parameters.queryConfigs = configs;
  auto connectorConfig = std::make_shared<config::ConfigBase>(
      std::unordered_map<std::string, std::string>{
          {"cudf.enabled", gpu ? "true" : "false"}});
  parameters.queryCtx = core::QueryCtx::Builder()
                            .executor(executor)
                            .queryConfig(core::QueryConfig(std::move(configs)))
                            .connectorConfigs({{connectorId, connectorConfig}})
                            .build();
  return parameters;
}

void execute(folly::dynamic& report) {
  VELOX_USER_CHECK_GT(FLAGS_generator_batch_rows, 0);
  VELOX_USER_CHECK_LE(
      FLAGS_generator_batch_rows, std::numeric_limits<vector_size_t>::max());
  const auto cases = flatNoNullsExpressionBenchmarks(
      static_cast<vector_size_t>(FLAGS_generator_batch_rows), FLAGS_fast_path);
  if (FLAGS_list_cases) {
    for (const auto& definition : cases) {
      std::cout << definition.name << "\t" << definition.expression << '\n';
    }
    std::cout << "Profiles: "
              << folly::join(", ", expressionBenchmarkProfiles()) << '\n';
    report["status"] = "listed";
    return;
  }
  const auto selected =
      std::find_if(cases.begin(), cases.end(), [](const auto& definition) {
        return definition.name == FLAGS_expression_case;
      });
  VELOX_USER_CHECK(
      selected != cases.end(),
      "Unknown existing expression case: {}",
      FLAGS_expression_case);
  const auto& definition = *selected;
  auto pool = memory::memoryManager()->addLeafPool();
  ExpressionBenchmarkDataSpec spec{
      definition.inputType,
      definition.fuzzerOptions,
      FLAGS_rows,
      FLAGS_seed,
      FLAGS_rows_per_file,
      FLAGS_rows_per_group,
      VELOX_EXPRESSION_BENCHMARK_REVISION};
  report["source_revision"] = VELOX_EXPRESSION_BENCHMARK_REVISION;
  report["expression"] = definition.expression;
  report["existing_microbenchmark"] = fmt::format(
      "{}_{}_batch{}##{}",
      FLAGS_fast_path ? "on" : "off",
      definition.group,
      FLAGS_generator_batch_rows,
      definition.name);
  report["query_config"] = stringMap(definition.queryConfigs);

  if (FLAGS_mode == "prepare") {
    VELOX_USER_CHECK(
        !FLAGS_data_directory.empty(), "Specify --data_directory for prepare");
    std::vector<std::string> profiles;
    folly::split(',', FLAGS_profiles, profiles);
    auto fixtures = prepareExpressionBenchmarkData(
        FLAGS_data_directory, spec, profiles, pool.get());
    report["fixtures"] = folly::dynamic::array();
    for (const auto& fixture : fixtures) {
      report["fixtures"].push_back(
          folly::dynamic::object("manifest", fixture.manifestPath)(
              "profile", fixture.profile));
    }
    report["status"] = "prepared_and_verified";
    return;
  }

  VELOX_USER_CHECK_EQ(
      FLAGS_mode, "run", "Expected --mode=prepare or --mode=run");
  VELOX_USER_CHECK(
      FLAGS_backend == "cpu" || FLAGS_backend == "cudf",
      "Supported backends: cpu, cudf");
  const bool gpu = FLAGS_backend == "cudf";
#ifndef VELOX_EXPRESSION_BENCHMARK_CUDF
  if (gpu) {
    report["status"] = "unsupported";
    VELOX_USER_FAIL(
        "cuDF execution is unavailable in this build; enable VELOX_ENABLE_CUDF");
  }
#endif
  VELOX_USER_CHECK(!FLAGS_manifest.empty(), "Specify --manifest for run");
  VELOX_USER_CHECK_GT(FLAGS_rows, 0);
  VELOX_USER_CHECK_GT(FLAGS_batch_rows, 0);
  VELOX_USER_CHECK_LE(
      FLAGS_batch_rows, std::numeric_limits<vector_size_t>::max());
  VELOX_USER_CHECK_GT(FLAGS_gpu_batch_rows, 0);
  VELOX_USER_CHECK_LE(
      FLAGS_gpu_batch_rows, std::numeric_limits<vector_size_t>::max());
  VELOX_USER_CHECK_GT(FLAGS_gpu_chunk_bytes, 0);
  VELOX_USER_CHECK_GT(FLAGS_gpu_pass_bytes, 0);
  VELOX_USER_CHECK_GE(FLAGS_warmup_runs, 1);
  VELOX_USER_CHECK_GE(FLAGS_repetitions, 3);
  auto data = loadExpressionBenchmarkData(FLAGS_manifest, spec, FLAGS_profile);
  verifyExpressionBenchmarkData(data, spec, pool.get());
  report["fixture"] = data.metadata;
  report["source_rows"] = spec.numRows;
  report["mode"] = "file_scan_expression_completed_output";
  report["cache_policy"] =
      "warm host-local files; full validation and warmup precede timing; no cache eviction";
  report["timing_policy"] =
      "Includes task creation, fresh splits, file reads, decoding, operators, output completion and driver completion. GPU includes H2D/internal transfers and producing-stream synchronization; excludes terminal D2H. Separate untimed host validation.";
  report["cpu_preferred_batch_rows"] = FLAGS_batch_rows;
  report["cpu_max_batch_rows"] = FLAGS_batch_rows;
  report["gpu_input_batch_target_rows"] = FLAGS_gpu_batch_rows;
  report["gpu_reader_chunk_target_bytes"] = FLAGS_gpu_chunk_bytes;
  report["gpu_reader_pass_target_bytes"] = FLAGS_gpu_pass_bytes;
  report["drivers"] = 1;
  report["io_threads"] = 1;
  report["output_endpoint"] = gpu ? "synchronized_device" : "host";

  folly::CPUThreadPoolExecutor executor(1);
  folly::IOThreadPoolExecutor ioExecutor(1);
  auto connectorConfig = std::make_shared<config::ConfigBase>(
      std::unordered_map<std::string, std::string>{
          {"parquet.reader.chunk-read-limit",
           std::to_string(FLAGS_gpu_chunk_bytes)},
          {"parquet.reader.pass-read-limit",
           std::to_string(FLAGS_gpu_pass_bytes)}});
  report["connector_config"] = stringMap(connectorConfig->rawConfigsCopy());
  const bool gpuReader =
      gpu && data.fileFormat == dwio::common::FileFormat::PARQUET;
  const std::string connectorId = gpuReader ? kGpuConnectorId : kCpuConnectorId;
  auto cpuConnector = std::make_shared<connector::hive::HiveConnector>(
      kCpuConnectorId, connectorConfig, &ioExecutor);
  connector::ConnectorRegistry::global().insert(kCpuConnectorId, cpuConnector);
  auto unregister =
      folly::makeGuard([] { connector::ConnectorRegistry::unregisterAll(); });
#ifdef VELOX_EXPRESSION_BENCHMARK_CUDF
  if (gpu) {
    initializeExpressionBenchmarkCudf();
    if (gpuReader) {
      connector::ConnectorRegistry::global().insert(
          kGpuConnectorId,
          makeExpressionBenchmarkCudfConnector(
              kGpuConnectorId, connectorConfig, &ioExecutor));
    }
  }
#endif
  const auto benchmark =
      makeFileExpressionBenchmark(definition, data, connectorId, pool.get());
  report["plan"] = benchmark.plan->toString(true, true);
  report["reader_backend"] = gpuReader ? "cudf_parquet" : "velox_cpu";
  report["logical_source_bytes"] =
      expressionBenchmarkLogicalBytes(definition, spec.numRows, pool.get());
  report["logical_byte_policy"] =
      "Full source rows times referenced fixed-width columns counted once; excludes null masks. No row filter or pruning in these projection cases.";
  report["input_byte_policy"] =
      "Scan dwio.storageReadBytes when present, otherwise storageReadBytes, plus separately reported metadata.storageReadBytes. Includes reported overreads; aliases and rawInputBytes not added. Missing counters are null.";
  report["referenced_columns"] = folly::dynamic::array();
  for (const auto& name : referencedInputColumns(definition, pool.get())) {
    report["referenced_columns"].push_back(name);
  }

  // A single ordered driver validates the complete source stream without
  // retaining results or inserting validation operators into the measured plan.
  ExpressionBenchmarkVerifier verifier(definition, spec);
  HostExpressionBenchmarkOutput host(
      [&](const auto& output) { verifier.verify(output); });
  auto verificationParameters =
      cursorParameters(definition, connectorId, &executor, gpu);
  report["execution_query_config"] =
      stringMap(verificationParameters.queryConfigs);
  auto verification = runExpressionBenchmark(
      benchmark, std::move(verificationParameters), host);
  verifier.finish();
#ifdef VELOX_EXPRESSION_BENCHMARK_CUDF
  if (gpu) {
    checkExpressionBenchmarkCudfExecution(
        verification.taskStats, benchmark.plan->id());
    VELOX_CHECK_EQ(
        expressionBenchmarkUsesCudfReader(
            verification.taskStats, benchmark.scanNodeId),
        gpuReader,
        "Observed reader backend differs from the requested configuration");
  }
#endif
  report["verification"] = summarizeRun(verification, benchmark.scanNodeId);
  report["verification_policy"] =
      "All output rows, types and nulls; NaN equals NaN; finite DOUBLE tolerance 1e-12 absolute/relative; infinities exact. Untimed host-output run.";

  auto run = [&]() {
    std::unique_ptr<ExpressionBenchmarkOutput> output;
#ifdef VELOX_EXPRESSION_BENCHMARK_CUDF
    if (gpu) {
      output = std::make_unique<CudfExpressionBenchmarkOutput>();
    } else
#endif
    {
      output = std::make_unique<HostExpressionBenchmarkOutput>();
    }
    auto result = runExpressionBenchmark(
        benchmark,
        cursorParameters(definition, connectorId, &executor, gpu),
        *output);
    VELOX_CHECK_EQ(
        result.rows, spec.numRows, "Projection output cardinality mismatch");
#ifdef VELOX_EXPRESSION_BENCHMARK_CUDF
    if (gpu) {
      checkExpressionBenchmarkCudfExecution(
          result.taskStats, benchmark.plan->id());
      VELOX_CHECK_EQ(
          expressionBenchmarkUsesCudfReader(
              result.taskStats, benchmark.scanNodeId),
          gpuReader,
          "Observed reader backend differs from the requested configuration");
      VELOX_CHECK_EQ(result.deviceOutputRows, result.rows);
    }
#endif
    return result;
  };
  report["warmups"] = folly::dynamic::array();
  for (uint32_t i = 0; i < FLAGS_warmup_runs; ++i) {
    report["warmups"].push_back(summarizeRun(run(), benchmark.scanNodeId));
  }
  report["repetitions"] = folly::dynamic::array();
  std::vector<ExpressionBenchmarkResult> runs;
  for (uint32_t i = 0; i < FLAGS_repetitions; ++i) {
    runs.push_back(run());
    report["repetitions"].push_back(
        summarizeRun(runs.back(), benchmark.scanNodeId));
  }
  std::sort(runs.begin(), runs.end(), [](const auto& left, const auto& right) {
    return left.elapsedSeconds < right.elapsedSeconds;
  });
  const auto& middle = runs[runs.size() / 2];
  const double median = runs.size() % 2
      ? middle.elapsedSeconds
      : (middle.elapsedSeconds + runs[runs.size() / 2 - 1].elapsedSeconds) / 2;
  report["median_seconds"] = median;
  const auto bytes =
      expressionBenchmarkInputBytes(middle.taskStats, benchmark.scanNodeId);
  report["input_gb_per_second"] = bytes
      ? folly::dynamic(static_cast<double>(*bytes) / median / 1e9)
      : folly::dynamic(nullptr);
  report["logical_gb_per_second"] =
      report["logical_source_bytes"].asDouble() / median / 1e9;
  report["actual_expression_backend"] = gpu ? "cudf" : "cpu";
  report["status"] = "success";
}

} // namespace
} // namespace facebook::velox

int main(int argc, char** argv) {
  using namespace facebook::velox;
  folly::dynamic report =
      folly::dynamic::object("command", folly::dynamic::array());
  for (int i = 0; i < argc; ++i) {
    report["command"].push_back(argv[i]);
  }
  folly::Init init(&argc, &argv);
  report["requested_backend"] = FLAGS_backend;
  report["case"] = FLAGS_expression_case;
  report["profile"] = FLAGS_profile;
  int exitStatus = 0;
  try {
    memory::MemoryManager::initialize({});
    filesystems::registerLocalFileSystem();
    functions::prestosql::registerAllScalarFunctions();
    parse::registerTypeResolver();
    exec::registerFunctionCallToSpecialForms();
    registerExpressionBenchmarkReaders();
    execute(report);
  } catch (const std::exception& error) {
    if (!report.count("status")) {
      report["status"] = "failed";
    }
    report["error"] = error.what();
    exitStatus = 1;
  }
  report["exit_status"] = exitStatus;
  const auto json = folly::toPrettyJson(report);
  if (!FLAGS_results.empty()) {
    std::ofstream output(FLAGS_results);
    output << json << '\n';
    if (!output) {
      report["status"] = "failed";
      report["error"] =
          fmt::format("Cannot write results to {}", FLAGS_results);
      report["exit_status"] = 1;
      exitStatus = 1;
    }
  }
  std::cout << folly::toPrettyJson(report) << '\n';
  return exitStatus;
}
