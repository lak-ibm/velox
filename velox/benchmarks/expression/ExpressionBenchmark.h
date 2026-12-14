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

#include <cstdint>
#include <functional>
#include <memory>
#include <vector>

#include "velox/connectors/Connector.h"
#include "velox/exec/Cursor.h"
#include "velox/exec/TaskStats.h"

namespace facebook::velox {

/// Supplies a prepared scan/expression plan and fresh input for each execution.
struct ExpressionBenchmarkCase {
  /// Prepared outside timing. Lazy task-time compilation remains timed.
  core::PlanNodePtr plan;

  /// Scan receiving the splits returned by makeSplits.
  core::PlanNodeId scanNodeId;

  /// Creates new split objects inside timing. Must not preload file payloads.
  std::function<std::vector<std::shared_ptr<connector::ConnectorSplit>>()>
      makeSplits;
};

/// Defines completed output for one backend. The owner must keep this object
/// alive until runExpressionBenchmark returns or throws, after task deletion.
class ExpressionBenchmarkOutput {
 public:
  virtual ~ExpressionBenchmarkOutput() = default;

  /// Prepares backend output handling outside timing, before creating a task.
  virtual void prepare(exec::CursorParameters& parameters);

  /// Completes one output batch inside timing, including producing-stream
  /// synchronization for device output. Must not retain the batch.
  virtual void consume(const RowVectorPtr& output) = 0;

  /// Distinguishes synchronized device output from completed host output.
  virtual bool isDevice() const = 0;
};

/// Loads host output without imposing a flat encoding. An inspector is only
/// for separate correctness runs whose elapsed time is not a measurement.
class HostExpressionBenchmarkOutput final : public ExpressionBenchmarkOutput {
 public:
  explicit HostExpressionBenchmarkOutput(
      std::function<void(const RowVectorPtr&)> inspectOutput = nullptr);

  void consume(const RowVectorPtr& output) override;

  bool isDevice() const override;

 private:
  std::function<void(const RowVectorPtr&)> inspectOutput_;
};

/// Contains completed output counts and task counters from one execution.
struct ExpressionBenchmarkResult {
  uint64_t rows{0};
  uint64_t outputBatches{0};
  vector_size_t minBatchRows{0};
  vector_size_t maxBatchRows{0};
  uint64_t deviceOutputRows{0};
  double elapsedSeconds{0};
  exec::TaskStats taskStats;
};

/// Times task creation, fresh split submission, local reading and decoding,
/// operators, completed output and driver completion. Input generation, file
/// writing, plan preparation and backend initialization precede this call.
/// GPU endpoints include H2D and internal transfers but exclude the terminal
/// D2H copy; host validation uses a separate host-output execution.
/// Consumes output with the cursor's bounded queue and deletes the task before
/// returning, including on failure. Callbacks must not retain task or output.
ExpressionBenchmarkResult runExpressionBenchmark(
    const ExpressionBenchmarkCase& benchmark,
    exec::CursorParameters parameters,
    ExpressionBenchmarkOutput& output);

} // namespace facebook::velox
