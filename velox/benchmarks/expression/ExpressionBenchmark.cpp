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
#include "velox/benchmarks/expression/ExpressionBenchmark.h"

#include <folly/stop_watch.h>
#include <algorithm>
#include <chrono>
#include <exception>

#include "velox/exec/Split.h"

namespace facebook::velox {

void ExpressionBenchmarkOutput::prepare(
    exec::CursorParameters& /*parameters*/) {}

HostExpressionBenchmarkOutput::HostExpressionBenchmarkOutput(
    std::function<void(const RowVectorPtr&)> inspectOutput)
    : inspectOutput_{std::move(inspectOutput)} {}

void HostExpressionBenchmarkOutput::consume(const RowVectorPtr& output) {
  output->loadedVector();
  if (inspectOutput_) {
    inspectOutput_(output);
  }
}

bool HostExpressionBenchmarkOutput::isDevice() const {
  return false;
}

ExpressionBenchmarkResult runExpressionBenchmark(
    const ExpressionBenchmarkCase& benchmark,
    exec::CursorParameters parameters,
    ExpressionBenchmarkOutput& output) {
  VELOX_USER_CHECK_NOT_NULL(benchmark.plan, "Benchmark plan is missing");
  VELOX_USER_CHECK(!benchmark.scanNodeId.empty(), "Scan node ID is missing");
  VELOX_USER_CHECK(benchmark.makeSplits, "Input split factory is missing");
  VELOX_USER_CHECK_GT(
      parameters.maxDrivers, 0, "Driver count must be positive");
  // Cursor producers resume below half of the configured queue capacity.
  VELOX_USER_CHECK_GE(
      parameters.bufferedBytes,
      2,
      "Output buffer size must be at least 2 bytes");
  parameters.planNode = benchmark.plan;
  parameters.copyResult = false;
  output.prepare(parameters);

  const folly::stop_watch<std::chrono::nanoseconds> timer;
  auto cursor = exec::TaskCursor::create(parameters);
  auto task = cursor->task();
  auto deleted = task->taskDeletionFuture();
  ExpressionBenchmarkResult result;

  try {
    auto splits = benchmark.makeSplits();
    VELOX_USER_CHECK(!splits.empty(), "Input split list is empty");
    for (auto& split : splits) {
      VELOX_USER_CHECK_NOT_NULL(split, "Input split is null");
      task->addSplit(benchmark.scanNodeId, exec::Split(std::move(split)));
    }
    task->noMoreSplits(benchmark.scanNodeId);
    cursor->setNoMoreSplits();

    while (cursor->moveNext()) {
      const auto& batch = cursor->current();
      output.consume(batch);
      if (result.outputBatches == 0) {
        result.minBatchRows = batch->size();
      } else {
        result.minBatchRows = std::min(result.minBatchRows, batch->size());
      }
      result.maxBatchRows = std::max(result.maxBatchRows, batch->size());
      result.rows += batch->size();
      ++result.outputBatches;
      if (output.isDevice()) {
        result.deviceOutputRows += batch->size();
      }
      cursor->current().reset();
    }

    task->taskCompletionFuture().wait();
    VELOX_CHECK(
        exec::waitForTaskDriversToFinish(task.get(), 60'000'000),
        "Benchmark task drivers did not finish");
    if (auto error = task->error()) {
      std::rethrow_exception(error);
    }
    result.elapsedSeconds = timer.elapsed().count() / 1e9;
    result.taskStats = task->taskStats();
  } catch (...) {
    task->requestCancel().wait();
    exec::waitForTaskDriversToFinish(task.get(), 60'000'000);
    cursor.reset();
    task.reset();
    deleted.wait();
    throw;
  }

  cursor.reset();
  task.reset();
  deleted.wait();
  return result;
}

} // namespace facebook::velox
