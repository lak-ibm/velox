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
#include "velox/benchmarks/ExpressionBenchmarkCases.h"

#include <unordered_set>

#include "velox/core/Expressions.h"
#include "velox/core/QueryConfig.h"
#include "velox/parse/ExpressionsParser.h"
#include "velox/parse/TypeResolver.h"

namespace facebook::velox {

std::vector<ExpressionBenchmarkDefinition> flatNoNullsExpressionBenchmarks(
    vector_size_t batchRows,
    bool fastPath) {
  VELOX_USER_CHECK_GT(batchRows, 0, "Generator batch size must be positive");
  const VectorFuzzer::Options options{
      .vectorSize = static_cast<size_t>(batchRows), .nullRatio = 0.0};
  const std::unordered_map<std::string, std::string> queryConfigs{
      {core::QueryConfig::kExprEvalFlatNoNulls, fastPath ? "true" : "false"}};
  std::vector<ExpressionBenchmarkDefinition> definitions;
  auto addGroup =
      [&](const std::string& group,
          const RowTypePtr& inputType,
          const std::vector<std::pair<std::string, std::string>>& expressions) {
        for (const auto& [name, expression] : expressions) {
          definitions.push_back(
              {group, name, expression, inputType, options, queryConfigs});
        }
      };

  addGroup(
      "arith",
      ROW({"a", "b", "c", "d"}, DOUBLE()),
      {{"add_ab", "a + b"},
       {"complex_7n", "(a + b) * c + (a - d) * b"},
       {"deep_15n_d8", "((((((a + b) * c - d) + a) * b - c) + d) * a - b)"}});
  addGroup("cmp", ROW({"a", "b"}, DOUBLE()), {{"eq_ab", "a = b"}});
  addGroup(
      "const",
      ROW({"a", "b"}, DOUBLE()),
      {{"const_1", "a + 1.5"},
       {"const_2", "(a + 1.5) * 2.0"},
       {"const_3_7n", "(a + 1.5) * 2.0 + (a - 3.0) * b"}});
  return definitions;
}

std::vector<std::string> referencedInputColumns(
    const ExpressionBenchmarkDefinition& definition,
    memory::MemoryPool* pool) {
  const auto untyped =
      parse::DuckSqlExpressionsParser().parseExpr(definition.expression);
  const auto typed =
      core::Expressions::inferTypes(untyped, definition.inputType, pool);
  std::unordered_set<std::string> referenced;
  std::vector<core::TypedExprPtr> pending{typed};
  while (!pending.empty()) {
    const auto expression = std::move(pending.back());
    pending.pop_back();
    if (auto field = core::TypedExprs::asFieldAccess(expression);
        field && field->isInputColumn()) {
      referenced.insert(field->name());
    }
    pending.insert(
        pending.end(),
        expression->inputs().begin(),
        expression->inputs().end());
  }

  std::vector<std::string> columns;
  for (const auto& name : definition.inputType->names()) {
    if (referenced.count(name)) {
      columns.push_back(name);
    }
  }
  return columns;
}

} // namespace facebook::velox
