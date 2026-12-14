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

/// Benchmark comparing expression evaluation with FlatNoNulls fast path
/// enabled vs disabled via the expression.eval_flat_no_nulls config.

#include <folly/Benchmark.h>
#include <folly/init/Init.h>

#include "velox/benchmarks/ExpressionBenchmarkBuilder.h"
#include "velox/benchmarks/ExpressionBenchmarkCases.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"

using namespace facebook;
using namespace facebook::velox;

namespace {

void addBenchmarks(ExpressionBenchmarkBuilder& builder, bool fastPath) {
  for (auto vectorSize : {1'024, 4'096, 40'960, 99'999}) {
    ExpressionBenchmarkSet* set = nullptr;
    std::string previousGroup;
    for (const auto& definition :
         flatNoNullsExpressionBenchmarks(vectorSize, fastPath)) {
      if (definition.group != previousGroup) {
        for (const auto& [key, value] : definition.queryConfigs) {
          builder.setQueryConfig(key, value);
        }
        set = &builder.addBenchmarkSet(
            fmt::format(
                "{}_{}_batch{}",
                fastPath ? "on" : "off",
                definition.group,
                vectorSize),
            definition.inputType);
        set->withFuzzerOptions(definition.fuzzerOptions).withIterations(1'000);
        previousGroup = definition.group;
      }
      set->addExpression(definition.name, definition.expression);
    }
  }
}

} // namespace

int main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  memory::MemoryManager::initialize(memory::MemoryManager::Options{});
  functions::prestosql::registerAllScalarFunctions();

  // Fast path ON (default).
  ExpressionBenchmarkBuilder fastPathOn;
  addBenchmarks(fastPathOn, true);

  // Fast path OFF via config.
  ExpressionBenchmarkBuilder fastPathOff;
  addBenchmarks(fastPathOff, false);

  fastPathOn.registerBenchmarks();
  fastPathOff.registerBenchmarks();
  folly::runBenchmarks();
  return 0;
}
