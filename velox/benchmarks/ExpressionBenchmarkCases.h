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

#include <string>
#include <unordered_map>
#include <vector>

#include "velox/vector/fuzzer/VectorFuzzer.h"

namespace facebook::velox {

/// Describes an expression and its input independently of how it is timed.
struct ExpressionBenchmarkDefinition {
  /// Original microbenchmark group, excluding configuration and batch size.
  std::string group;

  /// Original expression name within its group.
  std::string name;

  /// SQL text compiled by both the microbenchmark and file-backed benchmark.
  std::string expression;

  /// Complete input schema used by the original group's generator.
  RowTypePtr inputType;

  /// Options for flat input generation. A seed is supplied by the caller.
  VectorFuzzer::Options fuzzerOptions;

  /// Query configuration required when compiling and executing the expression.
  std::unordered_map<std::string, std::string> queryConfigs;
};

/// Returns the existing flat/no-null arithmetic, comparison and constant cases.
/// Batch size affects generation only; expression names and types are fixed.
std::vector<ExpressionBenchmarkDefinition> flatNoNullsExpressionBenchmarks(
    vector_size_t batchRows,
    bool fastPath);

/// Returns the distinct input fields referenced by a case, in schema order.
/// Uses type inference, including its normal registered function resolution.
std::vector<std::string> referencedInputColumns(
    const ExpressionBenchmarkDefinition& definition,
    memory::MemoryPool* pool);

} // namespace facebook::velox
