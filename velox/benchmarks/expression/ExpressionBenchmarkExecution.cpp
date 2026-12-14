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
#include "velox/benchmarks/expression/ExpressionBenchmarkExecution.h"

#include <algorithm>
#include <cmath>

#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/connectors/hive/TableHandle.h"
#include "velox/parse/ExpressionsParser.h"

namespace facebook::velox {

ExpressionBenchmarkCase makeFileExpressionBenchmark(
    const ExpressionBenchmarkDefinition& definition,
    const ExpressionBenchmarkData& data,
    const std::string& connectorId,
    memory::MemoryPool* pool) {
  VELOX_USER_CHECK(
      definition.inputType->equivalent(*data.inputType),
      "Fixture schema does not match the existing expression case");
  const auto columns = referencedInputColumns(definition, pool);
  std::vector<TypePtr> types;
  connector::ColumnHandleMap assignments;
  for (const auto& name : columns) {
    auto type = definition.inputType->findChild(name);
    types.push_back(type);
    assignments.emplace(
        name,
        std::make_shared<connector::hive::HiveColumnHandle>(
            name,
            connector::hive::HiveColumnHandle::ColumnType::kRegular,
            type,
            type));
  }
  const auto scanType = ROW(columns, types);
  auto table = std::make_shared<connector::hive::HiveTableHandle>(
      connectorId,
      "expression_input",
      common::SubfieldFilters{},
      nullptr,
      data.inputType);
  auto scan = std::make_shared<core::TableScanNode>(
      "scan", scanType, table, assignments);
  auto parsed =
      parse::DuckSqlExpressionsParser().parseExpr(definition.expression);
  auto expression = core::Expressions::inferTypes(parsed, scanType, pool);
  ExpressionBenchmarkCase benchmark;
  benchmark.plan = std::make_shared<core::ProjectNode>(
      "project",
      std::vector<std::string>{"result"},
      std::vector<core::TypedExprPtr>{expression},
      scan);
  benchmark.scanNodeId = scan->id();
  benchmark.makeSplits =
      [files = data.files, format = data.fileFormat, connectorId]() {
        std::vector<std::shared_ptr<connector::ConnectorSplit>> splits;
        for (const auto& path : files) {
          splits.push_back(
              std::make_shared<connector::hive::HiveConnectorSplit>(
                  connectorId, path, format));
        }
        return splits;
      };
  return benchmark;
}

uint64_t expressionBenchmarkLogicalBytes(
    const ExpressionBenchmarkDefinition& definition,
    uint64_t numRows,
    memory::MemoryPool* pool) {
  uint64_t bytesPerRow = 0;
  for (const auto& name : referencedInputColumns(definition, pool)) {
    const auto type = definition.inputType->findChild(name);
    VELOX_USER_CHECK(
        type->isFixedWidth(), "Logical bytes require fixed-width input");
    bytesPerRow += type->cppSizeInBytes();
  }
  return bytesPerRow * numRows;
}

std::optional<uint64_t> expressionBenchmarkInputBytes(
    const exec::TaskStats& stats,
    const core::PlanNodeId& scanNodeId) {
  std::optional<uint64_t> total;
  for (const auto& pipeline : stats.pipelineStats) {
    for (const auto& operation : pipeline.operatorStats) {
      if (operation.planNodeId != scanNodeId ||
          operation.operatorType != "TableScan") {
        continue;
      }
      // cuDF preserves the DWIO request counter before a filesystem may
      // override storageReadBytes. For host-local readers both count requests.
      auto requests = operation.runtimeStats.find("dwio.storageReadBytes");
      if (requests == operation.runtimeStats.end()) {
        requests = operation.runtimeStats.find("storageReadBytes");
      }
      if (requests == operation.runtimeStats.end()) {
        return std::nullopt;
      }
      total = total.value_or(0) + requests->second.sum;
      const auto metadata =
          operation.runtimeStats.find("metadata.storageReadBytes");
      if (metadata != operation.runtimeStats.end()) {
        *total += metadata->second.sum;
      }
    }
  }
  return total;
}

ExpressionBenchmarkVerifier::ExpressionBenchmarkVerifier(
    const ExpressionBenchmarkDefinition& definition,
    const ExpressionBenchmarkDataSpec& spec)
    : expression_([&]() {
        for (const auto& [key, value] : definition.queryConfigs) {
          evaluator_.setQueryConfig(key, value);
        }
        return evaluator_.compileExpression(
            definition.expression, definition.inputType);
      }()),
      nextInput_(makeExpressionBenchmarkInput(spec, evaluator_.pool())),
      expectedRows_(spec.numRows) {}

void ExpressionBenchmarkVerifier::verify(const RowVectorPtr& output) {
  VELOX_CHECK_EQ(output->childrenSize(), 1);
  DecodedVector actual(*output->childAt(0));
  for (vector_size_t row = 0; row < output->size(); ++row) {
    if (!expected_ || expectedOffset_ == expected_->size()) {
      auto input = nextInput_();
      VELOX_CHECK_NOT_NULL(input, "Output has more rows than the reference");
      expected_ = evaluator_.evaluate(expression_, input);
      decodedExpected_.decode(*expected_);
      expectedOffset_ = 0;
    }
    VELOX_CHECK(
        output->childAt(0)->type()->equivalent(*expected_->type()),
        "Output type mismatch");
    const bool actualNull = actual.isNullAt(row);
    VELOX_CHECK_EQ(
        actualNull,
        decodedExpected_.isNullAt(expectedOffset_),
        "Null mismatch at row {}",
        numRows_);
    if (!actualNull) {
      bool equal;
      if (expected_->typeKind() == TypeKind::DOUBLE) {
        const double value = actual.valueAt<double>(row);
        const double reference =
            decodedExpected_.valueAt<double>(expectedOffset_);
        // Finite values allow 1e-12 absolute or relative error. NaNs compare
        // equal to NaNs; infinities must have the same sign.
        equal = value == reference ||
            (std::isnan(value) && std::isnan(reference)) ||
            (std::isfinite(value) && std::isfinite(reference) &&
             std::abs(value - reference) <=
                 1e-12 * std::max(1.0, std::abs(reference)));
      } else {
        equal = output->childAt(0)->equalValueAt(
            expected_.get(), row, expectedOffset_);
      }
      VELOX_CHECK(equal, "Expression result mismatch at row {}", numRows_);
    }
    ++expectedOffset_;
    ++numRows_;
  }
}

void ExpressionBenchmarkVerifier::finish() const {
  VELOX_CHECK_EQ(numRows_, expectedRows_, "Output cardinality mismatch");
}

} // namespace facebook::velox
