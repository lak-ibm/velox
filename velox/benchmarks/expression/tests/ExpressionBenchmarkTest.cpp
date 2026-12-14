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
#include "velox/benchmarks/ExpressionBenchmarkCases.h"
#include "velox/benchmarks/expression/ExpressionBenchmarkData.h"
#include "velox/benchmarks/expression/ExpressionBenchmarkExecution.h"

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/testutil/TempDirectoryPath.h"
#include "velox/connectors/ConnectorRegistry.h"
#include "velox/connectors/hive/HiveConnector.h"
#include "velox/functions/lib/benchmarks/FunctionBenchmarkBase.h"
#include "velox/functions/prestosql/registration/RegistrationFunctions.h"
#include "velox/vector/tests/utils/VectorTestBase.h"

namespace facebook::velox {
namespace {

constexpr std::string_view kConnectorId = "expression-benchmark-test";

class ExpressionBenchmarkTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance({});
    filesystems::registerLocalFileSystem();
    functions::prestosql::registerAllScalarFunctions();
    parse::registerTypeResolver();
    exec::registerFunctionCallToSpecialForms();
    registerExpressionBenchmarkReaders();
  }

  void SetUp() override {
    directory_ = common::testutil::TempDirectoryPath::create();
    connector::ConnectorRegistry::global().insert(
        std::string(kConnectorId),
        std::make_shared<connector::hive::HiveConnector>(
            std::string(kConnectorId),
            std::make_shared<config::ConfigBase>(
                std::unordered_map<std::string, std::string>{}),
            nullptr));
  }

  void TearDown() override {
    connector::ConnectorRegistry::global().erase(std::string(kConnectorId));
  }

  ExpressionBenchmarkDefinition definition(const std::string& name) {
    for (const auto& item : flatNoNullsExpressionBenchmarks(17, true)) {
      if (item.name == name) {
        return item;
      }
    }
    VELOX_FAIL("Unknown test expression {}", name);
  }

  ExpressionBenchmarkDataSpec dataSpec(
      const ExpressionBenchmarkDefinition& definition) {
    return {
        .inputType = definition.inputType,
        .fuzzerOptions = definition.fuzzerOptions,
        .numRows = 137,
        .seed = 42,
        .rowsPerFile = 59,
        .rowsPerGroup = 23,
        .sourceVersion = "expression-benchmark-test"};
  }

  ExpressionBenchmarkData writeData(
      const ExpressionBenchmarkDefinition& definition,
      const ExpressionBenchmarkDataSpec& spec,
      const std::string& suffix) {
    return prepareExpressionBenchmarkData(
               directory_->getPath() + "/" + definition.name + suffix,
               spec,
               {"parquet_none"},
               pool_.get())
        .front();
  }

  ExpressionBenchmarkCase makeCase(
      const ExpressionBenchmarkDefinition& definition,
      const ExpressionBenchmarkData& data) {
    return makeFileExpressionBenchmark(
        definition, data, std::string(kConnectorId), pool_.get());
  }

  exec::CursorParameters parameters(
      const ExpressionBenchmarkDefinition& definition) {
    exec::CursorParameters parameters;
    parameters.maxDrivers = 1;
    parameters.bufferedBytes = 2;
    parameters.queryConfigs = definition.queryConfigs;
    parameters.queryConfigs[core::QueryConfig::kPreferredOutputBatchRows] =
        "19";
    parameters.queryConfigs[core::QueryConfig::kMaxOutputBatchRows] = "19";
    return parameters;
  }

  VectorPtr reference(
      const ExpressionBenchmarkDefinition& definition,
      const ExpressionBenchmarkDataSpec& spec) {
    functions::test::FunctionBenchmarkBase reference;
    for (const auto& [key, value] : definition.queryConfigs) {
      reference.setQueryConfig(key, value);
    }
    auto expression = reference.compileExpression(
        definition.expression, definition.inputType);
    VectorPtr expected;
    vector_size_t offset = 0;
    forEachGeneratedBatch(spec, pool_.get(), [&](const RowVectorPtr& input) {
      const auto result = reference.evaluate(expression, input);
      if (!expected) {
        expected =
            BaseVector::create(result->type(), spec.numRows, pool_.get());
      }
      expected->copy(result.get(), offset, 0, result->size());
      offset += result->size();
    });
    return expected;
  }

  std::shared_ptr<memory::MemoryPool> pool_{
      memory::memoryManager()->addLeafPool()};
  std::shared_ptr<common::testutil::TempDirectoryPath> directory_;
};

TEST_F(ExpressionBenchmarkTest, sharedCases) {
  std::vector<std::string> names;
  for (const auto& item : flatNoNullsExpressionBenchmarks(4'096, true)) {
    names.push_back(item.name);
    EXPECT_EQ(item.fuzzerOptions.vectorSize, 4'096);
    EXPECT_EQ(item.fuzzerOptions.nullRatio, 0);
    EXPECT_EQ(
        item.queryConfigs.at(core::QueryConfig::kExprEvalFlatNoNulls), "true");
  }
  EXPECT_THAT(
      names,
      testing::ElementsAre(
          "add_ab",
          "complex_7n",
          "deep_15n_d8",
          "eq_ab",
          "const_1",
          "const_2",
          "const_3_7n"));
  EXPECT_THAT(
      referencedInputColumns(definition("const_2"), pool_.get()),
      testing::ElementsAre("a"));
  EXPECT_THAT(
      referencedInputColumns(definition("complex_7n"), pool_.get()),
      testing::ElementsAre("a", "b", "c", "d"));
  for (const auto& item : flatNoNullsExpressionBenchmarks(17, false)) {
    EXPECT_EQ(
        item.queryConfigs.at(core::QueryConfig::kExprEvalFlatNoNulls), "false");
  }
}

TEST_F(ExpressionBenchmarkTest, referenceAcrossBatchesAndNulls) {
  for (const auto& name : {"add_ab", "const_2", "complex_7n", "eq_ab"}) {
    for (const auto nullable : {false, true}) {
      SCOPED_TRACE(fmt::format("{} nullable={}", name, nullable));
      const auto selected = definition(name);
      auto spec = dataSpec(selected);
      spec.fuzzerOptions.nullRatio = nullable ? 0.25 : 0;
      const auto data = writeData(selected, spec, nullable ? "_nulls" : "");
      const auto expected = reference(selected, spec);
      const auto benchmark = makeCase(selected, data);
      vector_size_t offset = 0;
      HostExpressionBenchmarkOutput output([&](const RowVectorPtr& batch) {
        ASSERT_LE(offset + batch->size(), expected->size());
        test::assertEqualVectors(
            expected->slice(offset, batch->size()), batch->childAt(0));
        offset += batch->size();
      });
      const auto result =
          runExpressionBenchmark(benchmark, parameters(selected), output);
      EXPECT_EQ(result.rows, spec.numRows);
      EXPECT_EQ(offset, spec.numRows);
      EXPECT_GT(result.outputBatches, 1);
      EXPECT_LE(result.maxBatchRows, 19);
      EXPECT_EQ(result.deviceOutputRows, 0);
      EXPECT_EQ(
          result.taskStats.numCompletedDrivers,
          result.taskStats.numTotalDrivers);
    }
  }
}

TEST_F(ExpressionBenchmarkTest, freshSplitsAndCompletedTask) {
  const auto selected = definition("add_ab");
  const auto spec = dataSpec(selected);
  const auto data = writeData(selected, spec, "");
  auto benchmark = makeCase(selected, data);
  const auto makeSplits = benchmark.makeSplits;
  std::vector<std::weak_ptr<connector::ConnectorSplit>> splitReferences;
  int numFactories = 0;
  benchmark.makeSplits = [&]() {
    ++numFactories;
    auto splits = makeSplits();
    for (const auto& split : splits) {
      splitReferences.push_back(split);
    }
    return splits;
  };
  auto cursorParameters = parameters(selected);
  std::weak_ptr<exec::Task> taskReference;
  cursorParameters.beforeTaskStart = [&](exec::Task& task) {
    taskReference = task.shared_from_this();
  };
  HostExpressionBenchmarkOutput output;
  for (int repetition = 0; repetition < 2; ++repetition) {
    const auto result =
        runExpressionBenchmark(benchmark, cursorParameters, output);
    EXPECT_EQ(result.rows, spec.numRows);
    EXPECT_GT(result.elapsedSeconds, 0);
    EXPECT_EQ(numFactories, repetition + 1);
    EXPECT_TRUE(taskReference.expired());
    for (const auto& split : splitReferences) {
      EXPECT_TRUE(split.expired());
    }
  }
}

TEST_F(ExpressionBenchmarkTest, batchLimitAboveDefault) {
  const auto selected = flatNoNullsExpressionBenchmarks(4'096, true).front();
  auto spec = dataSpec(selected);
  spec.numRows = 12'031;
  spec.rowsPerFile = 20'000;
  spec.rowsPerGroup = 20'000;
  const auto data = writeData(selected, spec, "");
  const auto benchmark = makeCase(selected, data);
  auto cursorParameters = parameters(selected);
  cursorParameters.queryConfigs[core::QueryConfig::kPreferredOutputBatchRows] =
      "20000";
  cursorParameters.queryConfigs[core::QueryConfig::kMaxOutputBatchRows] =
      "20000";
  HostExpressionBenchmarkOutput output;
  const auto result =
      runExpressionBenchmark(benchmark, cursorParameters, output);
  EXPECT_EQ(result.rows, spec.numRows);
  EXPECT_GT(result.maxBatchRows, 10'000);
  EXPECT_LE(result.maxBatchRows, 20'000);
}

TEST_F(ExpressionBenchmarkTest, consumerFailureCancelsAndDeletesTask) {
  const auto selected = definition("add_ab");
  const auto spec = dataSpec(selected);
  const auto data = writeData(selected, spec, "");
  const auto benchmark = makeCase(selected, data);
  auto cursorParameters = parameters(selected);
  std::weak_ptr<exec::Task> taskReference;
  cursorParameters.beforeTaskStart = [&](exec::Task& task) {
    taskReference = task.shared_from_this();
  };
  int numBatches = 0;
  HostExpressionBenchmarkOutput failingOutput([&](const RowVectorPtr&) {
    if (++numBatches == 2) {
      VELOX_FAIL("Validation rejected the second output batch");
    }
  });
  VELOX_ASSERT_THROW(
      runExpressionBenchmark(benchmark, cursorParameters, failingOutput),
      "Validation rejected the second output batch");
  EXPECT_EQ(numBatches, 2);
  EXPECT_TRUE(taskReference.expired());
  HostExpressionBenchmarkOutput output;
  EXPECT_EQ(
      runExpressionBenchmark(benchmark, cursorParameters, output).rows,
      spec.numRows);
}

TEST_F(ExpressionBenchmarkTest, emptyOutputAndInvalidSplits) {
  const auto selected = definition("eq_ab");
  const auto spec = dataSpec(selected);
  const auto data = writeData(selected, spec, "");
  auto benchmark = makeCase(selected, data);
  benchmark.plan = std::make_shared<core::LimitNode>(
      "empty", spec.numRows, 1, false, benchmark.plan);
  HostExpressionBenchmarkOutput output;
  const auto result =
      runExpressionBenchmark(benchmark, parameters(selected), output);
  EXPECT_EQ(result.rows, 0);
  EXPECT_EQ(result.outputBatches, 0);
  benchmark.makeSplits = []() {
    return std::vector<std::shared_ptr<connector::ConnectorSplit>>{};
  };
  VELOX_ASSERT_THROW(
      runExpressionBenchmark(benchmark, parameters(selected), output),
      "Input split list is empty");
  auto cursorParameters = parameters(selected);
  cursorParameters.bufferedBytes = 1;
  VELOX_ASSERT_USER_THROW(
      runExpressionBenchmark(benchmark, cursorParameters, output),
      "Output buffer size must be at least 2 bytes");
}

} // namespace
} // namespace facebook::velox
