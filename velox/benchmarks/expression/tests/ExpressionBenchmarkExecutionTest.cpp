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
#include "velox/benchmarks/expression/ExpressionBenchmarkExecution.h"

#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"

namespace facebook::velox {
namespace {

class ExpressionBenchmarkExecutionTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance({});
    functions::prestosql::registerAllScalarFunctions();
    parse::registerTypeResolver();
    exec::registerFunctionCallToSpecialForms();
  }

  ExpressionBenchmarkDataSpec spec(
      const ExpressionBenchmarkDefinition& definition) {
    return {
        definition.inputType,
        definition.fuzzerOptions,
        137,
        42,
        53,
        23,
        "test"};
  }

  RowVectorPtr output(const VectorPtr& values) {
    return std::make_shared<RowVector>(
        pool_.get(),
        ROW("result", values->type()),
        nullptr,
        values->size(),
        std::vector<VectorPtr>{values});
  }

  std::shared_ptr<memory::MemoryPool> pool_{
      memory::memoryManager()->addLeafPool()};
};

TEST_F(ExpressionBenchmarkExecutionTest, canonicalInputBytes) {
  exec::TaskStats stats;
  EXPECT_EQ(expressionBenchmarkInputBytes(stats, "scan"), std::nullopt);
  stats.pipelineStats.emplace_back(true, true);
  auto& operations = stats.pipelineStats.back().operatorStats;
  operations.emplace_back(0, 0, "scan", "TableScan");
  auto& scan = operations.back();
  scan.rawInputBytes = 10'000;
  EXPECT_EQ(expressionBenchmarkInputBytes(stats, "scan"), std::nullopt);

  scan.runtimeStats.emplace("storageReadBytes", RuntimeMetric(100));
  scan.runtimeStats.emplace("metadata.storageReadBytes", RuntimeMetric(7));
  scan.runtimeStats.emplace("overreadBytes", RuntimeMetric(12));
  EXPECT_EQ(expressionBenchmarkInputBytes(stats, "scan"), 107);

  // An alias and already included overreads must not be added a second time.
  scan.runtimeStats.emplace("dwio.storageReadBytes", RuntimeMetric(90));
  EXPECT_EQ(expressionBenchmarkInputBytes(stats, "scan"), 97);
  EXPECT_EQ(expressionBenchmarkInputBytes(stats, "unrelated"), std::nullopt);

  operations.emplace_back(1, 0, "scan", "FilterProject");
  operations.back().runtimeStats.emplace(
      "storageReadBytes", RuntimeMetric(500));
  EXPECT_EQ(expressionBenchmarkInputBytes(stats, "scan"), 97);

  stats.pipelineStats.emplace_back(true, true);
  auto& additionalScan = stats.pipelineStats.back().operatorStats;
  additionalScan.emplace_back(0, 1, "scan", "TableScan");
  EXPECT_EQ(expressionBenchmarkInputBytes(stats, "scan"), std::nullopt);
  additionalScan.back().runtimeStats.emplace(
      "storageReadBytes", RuntimeMetric(0));
  EXPECT_EQ(expressionBenchmarkInputBytes(stats, "scan"), 97);
}

TEST_F(ExpressionBenchmarkExecutionTest, logicalBytesCountDistinctColumns) {
  for (const auto& definition : flatNoNullsExpressionBenchmarks(17, true)) {
    const auto bytes =
        expressionBenchmarkLogicalBytes(definition, 137, pool_.get());
    if (definition.name == "const_2") {
      EXPECT_EQ(bytes, 137 * sizeof(double));
    } else if (definition.name == "complex_7n") {
      EXPECT_EQ(bytes, 137 * 4 * sizeof(double));
    } else if (definition.name == "add_ab" || definition.name == "eq_ab") {
      EXPECT_EQ(bytes, 137 * 2 * sizeof(double));
    }
  }
}

TEST_F(ExpressionBenchmarkExecutionTest, streamingReferenceAndSpecialValues) {
  for (const auto& definition : flatNoNullsExpressionBenchmarks(17, true)) {
    if (definition.name != "add_ab" && definition.name != "eq_ab") {
      continue;
    }
    SCOPED_TRACE(definition.name);
    auto inputSpec = spec(definition);
    inputSpec.fuzzerOptions.nullRatio = 0.25;
    inputSpec.fuzzerOptions.dataSpec.includeNaN = true;
    inputSpec.fuzzerOptions.dataSpec.includeInfinity = true;
    ExpressionBenchmarkVerifier verifier(definition, inputSpec);
    functions::test::FunctionBenchmarkBase reference;
    auto expression = reference.compileExpression(
        definition.expression, definition.inputType);
    forEachGeneratedBatch(
        inputSpec, pool_.get(), [&](const RowVectorPtr& input) {
          const auto result = reference.evaluate(expression, input);
          for (vector_size_t offset = 0; offset < result->size(); offset += 7) {
            const auto length =
                std::min<vector_size_t>(7, result->size() - offset);
            verifier.verify(output(result->slice(offset, length)));
          }
        });
    EXPECT_NO_THROW(verifier.finish());
  }
}

TEST_F(
    ExpressionBenchmarkExecutionTest,
    rejectsLaterMismatchTypeNullAndCardinality) {
  const auto definition = flatNoNullsExpressionBenchmarks(17, true).front();
  const auto inputSpec = spec(definition);
  functions::test::FunctionBenchmarkBase reference;
  auto expression =
      reference.compileExpression(definition.expression, definition.inputType);
  auto next = makeExpressionBenchmarkInput(inputSpec, pool_.get());
  const auto first = reference.evaluate(expression, next());
  const auto later = reference.evaluate(expression, next());

  {
    ExpressionBenchmarkVerifier verifier(definition, inputSpec);
    verifier.verify(output(first));
    auto changed =
        BaseVector::create(later->type(), later->size(), pool_.get());
    changed->copy(later.get(), 0, 0, later->size());
    changed->asFlatVector<double>()->set(0, 100);
    VELOX_ASSERT_THROW(
        verifier.verify(output(changed)),
        "Expression result mismatch at row 17");
  }
  {
    ExpressionBenchmarkVerifier verifier(definition, inputSpec);
    const auto wrongType =
        BaseVector::create(BIGINT(), first->size(), pool_.get());
    VELOX_ASSERT_THROW(
        verifier.verify(output(wrongType)), "Output type mismatch");
  }
  {
    ExpressionBenchmarkVerifier verifier(definition, inputSpec);
    auto changed =
        BaseVector::create(first->type(), first->size(), pool_.get());
    changed->copy(first.get(), 0, 0, first->size());
    changed->setNull(0, true);
    VELOX_ASSERT_THROW(
        verifier.verify(output(changed)), "Null mismatch at row 0");
  }
  {
    ExpressionBenchmarkVerifier verifier(definition, inputSpec);
    verifier.verify(output(first));
    VELOX_ASSERT_THROW(verifier.finish(), "Output cardinality mismatch");
  }
}

} // namespace
} // namespace facebook::velox
