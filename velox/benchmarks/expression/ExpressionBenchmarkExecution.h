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
#pragma once

#include "velox/benchmarks/ExpressionBenchmarkCases.h"
#include "velox/benchmarks/expression/ExpressionBenchmark.h"
#include "velox/benchmarks/expression/ExpressionBenchmarkData.h"
#include "velox/functions/lib/benchmarks/FunctionBenchmarkBase.h"
#include "velox/vector/DecodedVector.h"

namespace facebook::velox {

/// Builds a file scan of the referenced columns followed by the existing
/// expression. Split objects contain paths and ranges, never input payloads.
ExpressionBenchmarkCase makeFileExpressionBenchmark(
    const ExpressionBenchmarkDefinition& definition,
    const ExpressionBenchmarkData& data,
    const std::string& connectorId,
    memory::MemoryPool* pool);

/// Counts each referenced fixed-width source column once, excluding null masks.
/// Describes full source coverage; it is not the number of bytes decoded.
uint64_t expressionBenchmarkLogicalBytes(
    const ExpressionBenchmarkDefinition& definition,
    uint64_t numRows,
    memory::MemoryPool* pool);

/// Selects encoded reader-request counters for the scan, including metadata and
/// reported overreads. Aliases and rawInputBytes are not added to the total.
/// Returns nullopt if a scan does not expose a canonical counter.
std::optional<uint64_t> expressionBenchmarkInputBytes(
    const exec::TaskStats& stats,
    const core::PlanNodeId& scanNodeId);

/// Checks ordered, single-driver host output against CPU expression evaluation
/// on the original generator stream. Retains at most one reference batch.
/// Timed plans are unchanged; validation runs independently before warmup.
class ExpressionBenchmarkVerifier {
 public:
  ExpressionBenchmarkVerifier(
      const ExpressionBenchmarkDefinition& definition,
      const ExpressionBenchmarkDataSpec& spec);

  void verify(const RowVectorPtr& output);
  void finish() const;

 private:
  functions::test::FunctionBenchmarkBase evaluator_;
  exec::ExprSet expression_;
  std::function<RowVectorPtr()> nextInput_;
  VectorPtr expected_;
  DecodedVector decodedExpected_;
  vector_size_t expectedOffset_{0};
  uint64_t numRows_{0};
  const uint64_t expectedRows_;
};

} // namespace facebook::velox
