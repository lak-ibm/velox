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

#include <algorithm>
#include <atomic>
#include <limits>
#include <utility>

#include <folly/ScopeGuard.h>

#include "velox/exec/CallbackSink.h"
#include "velox/experimental/cudf/CudfConfig.h"
#include "velox/experimental/cudf/connectors/hive/CudfHiveConnector.h"
#include "velox/experimental/cudf/connectors/hive/CudfHiveDataSource.h"
#include "velox/experimental/cudf/exec/CudfConversion.h"
#include "velox/experimental/cudf/exec/ToCudf.h"
#include "velox/experimental/cudf/expression/PrestoFunctions.h"
#include "velox/experimental/cudf/vector/CudfVector.h"

namespace facebook::velox {
namespace {

constexpr const char* kOutputToken = "expression_benchmark.device_output_token";
std::atomic<uint64_t> nextOutputToken{1};
std::atomic<bool> outputActive{false};

exec::DriverAdapter& cudfAdapter() {
  auto& adapters = exec::DriverFactory::adapters;
  const auto adapter =
      std::find_if(adapters.begin(), adapters.end(), [](const auto& candidate) {
        return candidate.label == "cuDF";
      });
  VELOX_USER_CHECK(
      adapter != adapters.end(), "The cuDF driver adapter is not registered");
  return *adapter;
}

} // namespace

void initializeExpressionBenchmarkCudf() {
  cudf_velox::registerCudf();
  cudf_velox::registerPrestoFunctions(
      cudf_velox::CudfConfig::getInstance().functionNamePrefix);
}

std::shared_ptr<connector::Connector> makeExpressionBenchmarkCudfConnector(
    const std::string& connectorId,
    std::shared_ptr<const config::ConfigBase> config,
    folly::Executor* ioExecutor) {
  return std::make_shared<cudf_velox::connector::hive::CudfHiveConnector>(
      connectorId, std::move(config), ioExecutor);
}

void checkExpressionBenchmarkCudfExecution(
    const exec::TaskStats& stats,
    const core::PlanNodeId& projectNodeId) {
  for (const auto& pipeline : stats.pipelineStats) {
    for (const auto& operation : pipeline.operatorStats) {
      // OperatorStats has no backend field. The cuDF adapter names its
      // operators consistently; data movement alone is not expression work.
      const auto& type = operation.operatorType;
      if (operation.planNodeId == projectNodeId && type.starts_with("Cudf") &&
          type != "CudfFromVelox" && type != "CudfToVelox" &&
          type != "CudfBatchConcat") {
        return;
      }
    }
  }
  VELOX_USER_FAIL(
      "Requested cuDF expression execution was not observed for projection {}",
      projectNodeId);
}

bool expressionBenchmarkUsesCudfReader(
    const exec::TaskStats& stats,
    const core::PlanNodeId& scanNodeId) {
  bool found = false;
  for (const auto& pipeline : stats.pipelineStats) {
    for (const auto& operation : pipeline.operatorStats) {
      if (operation.planNodeId != scanNodeId ||
          operation.operatorType != "TableScan") {
        continue;
      }
      const auto nativeCounter = operation.runtimeStats.contains(
          std::string(
              cudf_velox::connector::hive::CudfHiveDataSource::
                  kDwioStorageReadBytes));
      // Encoded host-cache hits can omit storage-read counters. A direct cuDF
      // consumer also proves that this scan emitted device vectors. Host scans
      // require CudfFromVelox before a GPU consumer.
      const auto next = std::find_if(
          pipeline.operatorStats.begin(),
          pipeline.operatorStats.end(),
          [&](const auto& candidate) {
            return candidate.pipelineId == operation.pipelineId &&
                candidate.operatorId ==
                static_cast<int64_t>(operation.operatorId) + 1;
          });
      const bool feedsDeviceConsumer = next != pipeline.operatorStats.end() &&
          next->operatorType.starts_with("Cudf") &&
          next->operatorType != "CudfFromVelox";
      if (!nativeCounter && !feedsDeviceConsumer) {
        return false;
      }
      found = true;
    }
  }
  return found;
}

class CudfExpressionBenchmarkOutput::State {
 public:
  State() : token_(std::to_string(nextOutputToken.fetch_add(1))) {
    bool expected = false;
    VELOX_USER_CHECK(
        outputActive.compare_exchange_strong(expected, true),
        "Device-output benchmark scopes must run serially");
    auto resetActive = folly::makeGuard([] { outputActive = false; });
    adapter_ = &cudfAdapter();
    original_ = adapter_->adapt;
    adapter_->adapt = [original = original_, token = token_](
                          const exec::DriverFactory& factory,
                          exec::Driver& driver) {
      const auto changed = original(factory, driver);
      if (!factory.outputDriver ||
          driver.driverCtx()->queryConfig().get<std::string>(
              kOutputToken, "") != token) {
        return changed;
      }

      const auto operators = driver.operators();
      VELOX_USER_CHECK_GE(
          operators.size(),
          2,
          "Device output requires a terminal GPU producer");
      VELOX_USER_CHECK_LE(
          operators.size(), std::numeric_limits<int32_t>::max());
      const auto boundary = static_cast<int32_t>(operators.size()) - 2;
      VELOX_USER_CHECK(
          dynamic_cast<exec::CallbackSink*>(operators.back()) &&
              dynamic_cast<cudf_velox::CudfToVelox*>(operators[boundary]),
          "Device output requires a terminal GPU producer and cursor sink");

      // Driver adaptation stops after the first successful adapter. Removing
      // the terminal conversion here keeps input and internal conversions.
      factory.replaceOperators(driver, boundary, boundary + 1, {});
      return true;
    };
    resetActive.dismiss();
  }

  State(const State&) = delete;
  State& operator=(const State&) = delete;
  State(State&&) = delete;
  State& operator=(State&&) = delete;

  ~State() {
    adapter_->adapt = std::move(original_);
    outputActive = false;
  }

  void prepare(exec::CursorParameters& parameters) const {
    if (parameters.queryConfigs.empty() && parameters.queryCtx) {
      parameters.queryConfigs =
          parameters.queryCtx->queryConfig().rawConfigsCopy();
    }
    parameters.queryConfigs[kOutputToken] = token_;
  }

 private:
  const std::string token_;
  exec::DriverAdapter* adapter_{nullptr};
  exec::AdaptDriverFunction original_;
};

CudfExpressionBenchmarkOutput::CudfExpressionBenchmarkOutput()
    : state_(std::make_unique<State>()) {}

CudfExpressionBenchmarkOutput::~CudfExpressionBenchmarkOutput() = default;

void CudfExpressionBenchmarkOutput::prepare(
    exec::CursorParameters& parameters) {
  state_->prepare(parameters);
}

void CudfExpressionBenchmarkOutput::consume(const RowVectorPtr& output) {
  const auto deviceOutput =
      std::dynamic_pointer_cast<cudf_velox::CudfVector>(output);
  VELOX_USER_CHECK_NOT_NULL(
      deviceOutput, "Device output endpoint received a host vector");
  deviceOutput->stream().sync();
}

bool CudfExpressionBenchmarkOutput::isDevice() const {
  return true;
}

} // namespace facebook::velox
