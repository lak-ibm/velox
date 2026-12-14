/*
 * Copyright (c) Facebook, Inc. and its affiliates.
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

#include "velox/benchmarks/expression/ExpressionBenchmarkCudf.h"

#include <chrono>
#include <future>
#include <string>
#include <unordered_map>
#include <utility>

#include <cuda_runtime_api.h>

#include <folly/ScopeGuard.h>

#include "velox/benchmarks/ExpressionBenchmarkCases.h"
#include "velox/benchmarks/expression/ExpressionBenchmarkExecution.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/exec/tests/utils/OperatorTestBase.h"
#include "velox/exec/tests/utils/PlanBuilder.h"
#include "velox/experimental/cudf/CudfConfig.h"
#include "velox/experimental/cudf/exec/CudfConversion.h"
#include "velox/experimental/cudf/exec/GpuResources.h"
#include "velox/experimental/cudf/exec/ToCudf.h"
#include "velox/experimental/cudf/exec/VeloxCudfInterop.h"
#include "velox/experimental/cudf/expression/ExpressionEvaluator.h"
#include "velox/experimental/cudf/vector/CudfVector.h"

namespace facebook::velox {
namespace {

class ExpressionBenchmarkCudfTest : public exec::test::OperatorTestBase {
 protected:
  void SetUp() override {
    OperatorTestBase::SetUp();
    int devices = 0;
    if (cudaGetDeviceCount(&devices) != cudaSuccess || devices == 0) {
      GTEST_SKIP() << "No CUDA device is available";
    }
    initializeExpressionBenchmarkCudf();
    registered_ = true;
  }

  void TearDown() override {
    if (registered_) {
      cudf_velox::unregisterFunctions();
      cudf_velox::unregisterCudf();
    }
    OperatorTestBase::TearDown();
  }

  exec::TaskStats execute(
      const core::PlanNodePtr& plan,
      ExpressionBenchmarkOutput& output,
      bool enabled = true,
      std::unordered_map<std::string, std::string> queryConfigs = {}) {
    exec::CursorParameters parameters;
    parameters.planNode = plan;
    parameters.queryCtx = core::QueryCtx::create(driverExecutor_.get());
    parameters.copyResult = false;
    parameters.queryConfigs = std::move(queryConfigs);
    parameters.queryConfigs["cudf.enabled"] = enabled ? "true" : "false";
    parameters.queryConfigs["velox.cudf.gpu_batch_size_rows"] = "17";
    output.prepare(parameters);
    auto cursor = exec::TaskCursor::create(parameters);
    auto task = cursor->task();
    auto deleted = task->taskDeletionFuture();
    SCOPE_EXIT {
      task->requestCancel().wait();
      exec::waitForTaskDriversToFinish(task.get(), 60'000'000);
      cursor.reset();
      task.reset();
      deleted.wait();
    };
    while (cursor->moveNext()) {
      output.consume(cursor->current());
    }
    task->taskCompletionFuture().wait();
    VELOX_CHECK(exec::waitForTaskDriversToFinish(task.get(), 60'000'000));
    return task->taskStats();
  }

  bool contains(const exec::TaskStats& stats, const std::string& type) {
    for (const auto& pipeline : stats.pipelineStats) {
      for (const auto& operation : pipeline.operatorStats) {
        if (operation.operatorType == type) {
          return true;
        }
      }
    }
    return false;
  }

 private:
  bool registered_{false};
};

TEST_F(ExpressionBenchmarkCudfTest, deviceEndpointAndSeparateHostValidation) {
  for (const auto& definition : flatNoNullsExpressionBenchmarks(31, true)) {
    if (definition.name != "add_ab" && definition.name != "const_2" &&
        definition.name != "eq_ab" && definition.name != "complex_7n") {
      continue;
    }
    SCOPED_TRACE(definition.name);
    for (const auto nullRatio : {0.0, 0.25}) {
      SCOPED_TRACE(nullRatio);
      ExpressionBenchmarkDataSpec spec{
          definition.inputType,
          definition.fuzzerOptions,
          93,
          19,
          93,
          31,
          "test"};
      spec.fuzzerOptions.nullRatio = nullRatio;
      spec.fuzzerOptions.dataSpec.includeNaN = nullRatio != 0;
      spec.fuzzerOptions.dataSpec.includeInfinity = nullRatio != 0;
      auto next = makeExpressionBenchmarkInput(spec, pool());
      std::vector<RowVectorPtr> inputs;
      while (auto input = next()) {
        inputs.push_back(std::move(input));
      }
      const auto plan = exec::test::PlanBuilder()
                            .values(inputs)
                            .project({definition.expression})
                            .planNode();
      {
        CudfExpressionBenchmarkOutput output;
        const auto stats = execute(plan, output, true, definition.queryConfigs);
        checkExpressionBenchmarkCudfExecution(stats, plan->id());
        EXPECT_TRUE(contains(stats, "CudfFromVelox"));
        EXPECT_FALSE(contains(stats, "CudfToVelox"));
        EXPECT_EQ(stats.numRunningDrivers, 0);
      }

      ExpressionBenchmarkVerifier verifier(definition, spec);
      HostExpressionBenchmarkOutput host(
          [&](const RowVectorPtr& batch) { verifier.verify(batch); });
      const auto hostStats = execute(plan, host, true, definition.queryConfigs);
      verifier.finish();
      EXPECT_TRUE(contains(hostStats, "CudfToVelox"));
    }
  }
}

TEST_F(ExpressionBenchmarkCudfTest, endpointRejectionAndRestoration) {
  const auto definition = flatNoNullsExpressionBenchmarks(17, true).front();
  VectorFuzzer fuzzer(definition.fuzzerOptions, pool(), 19);
  const auto input = std::dynamic_pointer_cast<RowVector>(
      fuzzer.fuzzFlat(definition.inputType));
  const auto plan = exec::test::PlanBuilder()
                        .values({input})
                        .project({definition.expression})
                        .planNode();
  {
    CudfExpressionBenchmarkOutput device;
    VELOX_ASSERT_THROW(
        CudfExpressionBenchmarkOutput(),
        "Device-output benchmark scopes must run serially");
    exec::CursorParameters parameters;
    parameters.queryCtx = core::QueryCtx::create(
        driverExecutor_.get(),
        core::QueryConfig({
            {"cudf.enabled", "false"},
            {core::QueryConfig::kExprEvalFlatNoNulls, "false"},
        }));
    device.prepare(parameters);
    EXPECT_EQ(parameters.queryConfigs.at("cudf.enabled"), "false");
    EXPECT_EQ(
        parameters.queryConfigs.at(core::QueryConfig::kExprEvalFlatNoNulls),
        "false");
    VELOX_ASSERT_THROW(
        device.consume(input), "Device output endpoint received a host vector");
    VELOX_ASSERT_THROW(
        execute(plan, device, false),
        "Device output requires a terminal GPU producer and cursor sink");

    // An unmarked query retains its host endpoint even inside this scope.
    HostExpressionBenchmarkOutput host;
    EXPECT_TRUE(contains(execute(plan, host), "CudfToVelox"));
  }
  HostExpressionBenchmarkOutput host;
  EXPECT_TRUE(contains(execute(plan, host), "CudfToVelox"));
  VELOX_ASSERT_THROW(
      checkExpressionBenchmarkCudfExecution(
          execute(plan, host, false), plan->id()),
      "Requested cuDF expression execution was not observed");
}

TEST_F(ExpressionBenchmarkCudfTest, fileScanProfiles) {
  filesystems::registerLocalFileSystem();
  registerExpressionBenchmarkReaders();
  const auto definition = flatNoNullsExpressionBenchmarks(17, true).front();
  ASSERT_EQ(definition.name, "add_ab");
  const ExpressionBenchmarkDataSpec spec{
      definition.inputType, definition.fuzzerOptions, 137, 19, 53, 23, "test"};
  const auto directory = common::testutil::TempDirectoryPath::create();
  const auto fixtures = prepareExpressionBenchmarkData(
      directory->getPath() + "/input",
      spec,
      expressionBenchmarkProfiles(),
      pool());

  const std::string cpuConnectorId = "expression-benchmark-cpu-test";
  const std::string gpuConnectorId = "expression-benchmark-cudf-test";
  const auto connectorConfig = std::make_shared<config::ConfigBase>(
      std::unordered_map<std::string, std::string>{
          {"parquet.reader.chunk-read-limit", "65536"},
          {"parquet.reader.pass-read-limit", "262144"}});
  auto& connectors = connector::ConnectorRegistry::global();
  connectors.insert(
      cpuConnectorId,
      std::make_shared<connector::hive::HiveConnector>(
          cpuConnectorId, connectorConfig, ioExecutor_.get()));
  SCOPE_EXIT {
    connectors.erase(cpuConnectorId);
  };
  connectors.insert(
      gpuConnectorId,
      makeExpressionBenchmarkCudfConnector(
          gpuConnectorId, connectorConfig, ioExecutor_.get()));
  SCOPE_EXIT {
    connectors.erase(gpuConnectorId);
  };

  const auto parameters = [&]() {
    exec::CursorParameters result;
    result.maxDrivers = 1;
    result.bufferedBytes = 2;
    result.queryConfigs = definition.queryConfigs;
    result.queryConfigs[cudf_velox::CudfConfig::kCudfEnabled] = "true";
    result.queryConfigs[cudf_velox::CudfConfig::kCudfAllowCpuFallback] = "true";
    result.queryConfigs[core::QueryConfig::kPreferredOutputBatchRows] = "19";
    result.queryConfigs[core::QueryConfig::kMaxOutputBatchRows] = "19";
    result.queryConfigs[cudf_velox::CudfFromVelox::kGpuBatchSizeRows] = "17";
    const auto sessionConfig = std::make_shared<config::ConfigBase>(
        std::unordered_map<std::string, std::string>{
            {cudf_velox::CudfConfig::kCudfEnabled, "true"}});
    result.queryCtx = core::QueryCtx::Builder()
                          .executor(driverExecutor_.get())
                          .queryConfig(core::QueryConfig(result.queryConfigs))
                          .connectorConfigs({
                              {cpuConnectorId, sessionConfig},
                              {gpuConnectorId, sessionConfig},
                          })
                          .build();
    return result;
  };

  for (const auto& data : fixtures) {
    SCOPED_TRACE(data.profile);
    ASSERT_EQ(data.files.size(), 3);
    const bool nativeReader =
        data.fileFormat == dwio::common::FileFormat::PARQUET;
    const auto benchmark = makeFileExpressionBenchmark(
        definition,
        data,
        nativeReader ? gpuConnectorId : cpuConnectorId,
        pool());
    ExpressionBenchmarkVerifier verifier(definition, spec);
    HostExpressionBenchmarkOutput host(
        [&](const RowVectorPtr& batch) { verifier.verify(batch); });
    const auto verified = runExpressionBenchmark(benchmark, parameters(), host);
    verifier.finish();
    EXPECT_EQ(verified.rows, spec.numRows);
    EXPECT_TRUE(contains(verified.taskStats, "CudfToVelox"));
    checkExpressionBenchmarkCudfExecution(
        verified.taskStats, benchmark.plan->id());
    EXPECT_EQ(
        expressionBenchmarkUsesCudfReader(
            verified.taskStats, benchmark.scanNodeId),
        nativeReader);

    CudfExpressionBenchmarkOutput device;
    const auto measured =
        runExpressionBenchmark(benchmark, parameters(), device);
    EXPECT_EQ(measured.rows, spec.numRows);
    EXPECT_EQ(measured.deviceOutputRows, spec.numRows);
    EXPECT_GT(measured.outputBatches, 1);
    EXPECT_EQ(measured.taskStats.numRunningDrivers, 0);
    EXPECT_FALSE(contains(measured.taskStats, "CudfToVelox"));
    EXPECT_EQ(contains(measured.taskStats, "CudfFromVelox"), !nativeReader);
    checkExpressionBenchmarkCudfExecution(
        measured.taskStats, benchmark.plan->id());
    EXPECT_EQ(
        expressionBenchmarkUsesCudfReader(
            measured.taskStats, benchmark.scanNodeId),
        nativeReader);
  }
}

TEST_F(ExpressionBenchmarkCudfTest, observedExpressionExecution) {
  exec::TaskStats stats;
  stats.pipelineStats.emplace_back(true, true);
  auto& operations = stats.pipelineStats.back().operatorStats;
  operations.emplace_back(0, 0, "project", "FilterProject");
  operations.emplace_back(1, 0, "project", "CudfFromVelox");
  operations.emplace_back(2, 0, "project", "CudfToVelox");
  operations.emplace_back(3, 0, "project", "CudfBatchConcat");
  VELOX_ASSERT_THROW(
      checkExpressionBenchmarkCudfExecution(stats, "project"),
      "Requested cuDF expression execution was not observed");

  operations.emplace_back(4, 0, "other_project", "CudfFilterProject");
  VELOX_ASSERT_THROW(
      checkExpressionBenchmarkCudfExecution(stats, "project"),
      "Requested cuDF expression execution was not observed");
  EXPECT_NO_THROW(
      checkExpressionBenchmarkCudfExecution(stats, "other_project"));

  // Backend evidence does not depend on one particular compute operator.
  operations.back().operatorType = "CudfWindow";
  EXPECT_NO_THROW(
      checkExpressionBenchmarkCudfExecution(stats, "other_project"));
}

TEST_F(ExpressionBenchmarkCudfTest, observedReader) {
  exec::TaskStats stats;
  EXPECT_FALSE(expressionBenchmarkUsesCudfReader(stats, "scan"));
  stats.pipelineStats.emplace_back(true, true);
  auto& operations = stats.pipelineStats.back().operatorStats;
  operations.emplace_back(0, 0, "scan", "TableScan");
  auto& scan = operations.back();
  scan.runtimeStats.emplace("storageReadBytes", RuntimeMetric(100));
  EXPECT_FALSE(expressionBenchmarkUsesCudfReader(stats, "scan"));
  scan.runtimeStats.emplace("dwio.storageReadBytes", RuntimeMetric(0));
  EXPECT_TRUE(expressionBenchmarkUsesCudfReader(stats, "scan"));
  EXPECT_FALSE(expressionBenchmarkUsesCudfReader(stats, "other_scan"));

  // Encoded host-cache hits can omit every storage-read metric. Placement is
  // still observable from a direct GPU consumer; missing bytes remain N/A.
  scan.runtimeStats.clear();
  EXPECT_FALSE(expressionBenchmarkUsesCudfReader(stats, "scan"));
  operations.emplace_back(1, 0, "project", "CudfFilterProject");
  for (const auto* type :
       {"CudfFilterProject", "CudfBatchConcat", "CudfToVelox"}) {
    operations.back().operatorType = type;
    EXPECT_TRUE(expressionBenchmarkUsesCudfReader(stats, "scan"));
    EXPECT_FALSE(expressionBenchmarkInputBytes(stats, "scan").has_value());
  }
  for (const auto* type : {"CudfFromVelox", "FilterProject"}) {
    operations.back().operatorType = type;
    EXPECT_FALSE(expressionBenchmarkUsesCudfReader(stats, "scan"));
  }
  operations.back().operatorType = "CudfFilterProject";
  operations.back().operatorId = 2;
  EXPECT_FALSE(expressionBenchmarkUsesCudfReader(stats, "scan"));
  operations.back().operatorId = 1;
  operations.back().pipelineId = 1;
  EXPECT_FALSE(expressionBenchmarkUsesCudfReader(stats, "scan"));
  operations.back().pipelineId = 0;

  // A GPU operator in another pipeline is not evidence for this scan.
  operations.back().operatorType = "FilterProject";
  stats.pipelineStats.emplace_back(true, true);
  auto& additional = stats.pipelineStats.back().operatorStats;
  additional.emplace_back(1, 1, "project", "CudfFilterProject");
  EXPECT_FALSE(expressionBenchmarkUsesCudfReader(stats, "scan"));
  stats.pipelineStats.front().operatorStats.back().operatorType =
      "CudfFilterProject";
  EXPECT_TRUE(expressionBenchmarkUsesCudfReader(stats, "scan"));

  // A second CPU scan of the same node makes placement mixed.
  additional.front().operatorType = "FilterProject";
  additional.emplace_back(0, 1, "scan", "TableScan");
  EXPECT_FALSE(expressionBenchmarkUsesCudfReader(stats, "scan"));
  additional.front().operatorType = "CudfFilterProject";
  EXPECT_TRUE(expressionBenchmarkUsesCudfReader(stats, "scan"));
  EXPECT_FALSE(expressionBenchmarkInputBytes(stats, "scan").has_value());
  additional.front().operatorType = "FilterProject";
  additional.back().runtimeStats.emplace(
      "dwio.storageReadBytes", RuntimeMetric(50));
  EXPECT_TRUE(expressionBenchmarkUsesCudfReader(stats, "scan"));
}

TEST_F(ExpressionBenchmarkCudfTest, waitsForProducingStream) {
  const auto input = makeRowVector({makeFlatVector<double>({1.0, 2.0})});
  const auto stream = cudf_velox::cudfGlobalStreamPool().get_stream();
  auto table = cudf_velox::with_arrow::toCudfTable(
      input, pool(), stream, cudf_velox::get_output_mr());
  const auto device = std::make_shared<cudf_velox::CudfVector>(
      pool(), input->type(), input->size(), std::move(table), stream);
  CudfExpressionBenchmarkOutput output;
  std::promise<void> release;
  auto released = release.get_future();
  ASSERT_EQ(
      cudaLaunchHostFunc(
          stream.get(),
          [](void* argument) {
            static_cast<std::future<void>*>(argument)->wait();
          },
          &released),
      cudaSuccess);
  bool signaled = false;
  SCOPE_EXIT {
    if (!signaled) {
      release.set_value();
    }
  };
  std::promise<void> started;
  auto starting = started.get_future();
  auto completion = std::async(std::launch::async, [&]() {
    started.set_value();
    output.consume(device);
  });
  starting.wait();
  EXPECT_EQ(
      completion.wait_for(std::chrono::milliseconds(20)),
      std::future_status::timeout);
  release.set_value();
  signaled = true;
  completion.get();
  EXPECT_EQ(cudaStreamQuery(stream.get()), cudaSuccess);
}

} // namespace
} // namespace facebook::velox
