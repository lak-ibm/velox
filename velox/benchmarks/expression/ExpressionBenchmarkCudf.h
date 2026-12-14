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
#pragma once

#include <memory>
#include <string>

#include "velox/benchmarks/expression/ExpressionBenchmark.h"

namespace folly {
class Executor;
} // namespace folly

namespace facebook::velox {

/// Initializes cuDF and its Presto functions before verification or timing.
/// The standalone benchmark owns backend registration for its process lifetime.
void initializeExpressionBenchmarkCudf();

/// Creates the native cuDF Parquet connector. Other formats use the ordinary
/// Hive connector, with host-to-device conversion inside task execution.
std::shared_ptr<connector::Connector> makeExpressionBenchmarkCudfConnector(
    const std::string& connectorId,
    std::shared_ptr<const config::ConfigBase> config,
    folly::Executor* ioExecutor);

/// Requires evidence of GPU expression execution in the completed task.
/// A device endpoint alone does not establish where expressions were evaluated.
void checkExpressionBenchmarkCudfExecution(
    const exec::TaskStats& stats,
    const core::PlanNodeId& projectNodeId);

/// Returns true if every reported operator for this scan exposes native cuDF
/// DWIO accounting or directly feeds a cuDF consumer without host-to-device
/// conversion. Missing or mixed reader evidence is false.
bool expressionBenchmarkUsesCudfReader(
    const exec::TaskStats& stats,
    const core::PlanNodeId& scanNodeId);

/// Delivers synchronized device output, including H2D and internal transfers
/// in task execution, while excluding only the terminal D2H conversion.
///
/// Owns a temporary wrapper of cuDF's process-wide driver adapter. Only queries
/// prepared by this object use its endpoint. Run benchmarks serially; do not
/// register/unregister adapters or start other queries during this scope.
/// Destroy all tasks before destroying this object, including on exceptions.
class CudfExpressionBenchmarkOutput final : public ExpressionBenchmarkOutput {
 public:
  CudfExpressionBenchmarkOutput();
  ~CudfExpressionBenchmarkOutput() override;

  void prepare(exec::CursorParameters& parameters) override;
  void consume(const RowVectorPtr& output) override;
  bool isDevice() const override;

 private:
  class State;
  std::unique_ptr<State> state_;
};

} // namespace facebook::velox
