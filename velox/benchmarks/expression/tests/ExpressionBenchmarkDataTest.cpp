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
#include "velox/benchmarks/expression/ExpressionBenchmarkData.h"

#include <filesystem>

#include <folly/FileUtil.h>
#include <folly/json.h>
#include <gtest/gtest.h>

#include "velox/benchmarks/ExpressionBenchmarkCases.h"
#include "velox/common/base/tests/GTestUtils.h"
#include "velox/common/file/FileSystems.h"
#include "velox/common/testutil/TempDirectoryPath.h"

namespace facebook::velox {
namespace {

class ExpressionBenchmarkDataTest : public testing::Test {
 protected:
  static void SetUpTestSuite() {
    memory::MemoryManager::testingSetInstance({});
    filesystems::registerLocalFileSystem();
  }

  ExpressionBenchmarkDataSpec spec() const {
    const auto definition = flatNoNullsExpressionBenchmarks(17, true).front();
    return {
        definition.inputType,
        definition.fuzzerOptions,
        137,
        42,
        53,
        23,
        "test"};
  }

  std::shared_ptr<memory::MemoryPool> pool_{
      memory::memoryManager()->addLeafPool()};
  std::shared_ptr<common::testutil::TempDirectoryPath> directory_{
      common::testutil::TempDirectoryPath::create()};
};

TEST_F(ExpressionBenchmarkDataTest, generatorContinuesOriginalFuzzer) {
  const auto input = spec();
  VectorFuzzer expected(input.fuzzerOptions, pool_.get(), input.seed);
  auto next = makeExpressionBenchmarkInput(input, pool_.get());
  uint64_t numRows = 0;
  while (auto batch = next()) {
    auto reference = expected.fuzzFlat(input.inputType);
    for (vector_size_t row = 0; row < batch->size(); ++row) {
      EXPECT_TRUE(reference->equalValueAt(batch.get(), row, row));
    }
    numRows += batch->size();
  }
  EXPECT_EQ(numRows, input.numRows);
  EXPECT_EQ(next(), nullptr);
}

TEST_F(ExpressionBenchmarkDataTest, roundTripAllProfiles) {
  for (const auto nullRatio : {0.0, 0.25}) {
    SCOPED_TRACE(nullRatio);
    auto input = spec();
    input.fuzzerOptions.nullRatio = nullRatio;
    input.fuzzerOptions.dataSpec.includeNaN = nullRatio != 0;
    const auto path =
        fmt::format("{}/fixture-{}", directory_->getPath(), nullRatio);
    const auto profiles = expressionBenchmarkProfiles();
    const auto data =
        prepareExpressionBenchmarkData(path, input, profiles, pool_.get());
    ASSERT_EQ(data.size(), profiles.size());
    for (const auto& fixture : data) {
      SCOPED_TRACE(fixture.profile);
      ASSERT_EQ(fixture.files.size(), 3);
      uint64_t numRows = 0;
      uint64_t numBatches = 0;
      forEachExpressionBenchmarkDataBatch(
          fixture, 7, pool_.get(), [&](const RowVectorPtr& batch) {
            numRows += batch->size();
            ++numBatches;
            EXPECT_TRUE(batch->type()->equivalent(*input.inputType));
          });
      EXPECT_EQ(numRows, input.numRows);
      EXPECT_GT(numBatches, 1);
      EXPECT_EQ(
          fixture.metadata["input"]["generator"]["null_ratio"].asDouble(),
          nullRatio);
    }
    EXPECT_NO_THROW(
        prepareExpressionBenchmarkData(path, input, profiles, pool_.get()));
  }
}

TEST_F(ExpressionBenchmarkDataTest, rejectsIncompatibleManifest) {
  const auto input = spec();
  const auto path = directory_->getPath() + "/fixture";
  const auto data =
      prepareExpressionBenchmarkData(path, input, {"parquet_none"}, pool_.get())
          .front();
  for (auto changed : {"seed", "rows", "version", "batch", "group", "nulls"}) {
    SCOPED_TRACE(changed);
    auto incompatible = input;
    const std::string change(changed);
    if (change == "seed") {
      ++incompatible.seed;
    } else if (change == "rows") {
      ++incompatible.numRows;
    } else if (change == "version") {
      incompatible.sourceVersion = "different";
    } else if (change == "batch") {
      ++incompatible.fuzzerOptions.vectorSize;
    } else if (change == "group") {
      ++incompatible.rowsPerGroup;
    } else {
      incompatible.fuzzerOptions.nullRatio = 0.5;
    }
    VELOX_ASSERT_USER_THROW(
        loadExpressionBenchmarkData(
            data.manifestPath, incompatible, data.profile),
        "Incompatible fixture input");
  }
  auto metadata = data.metadata;
  metadata["writer"]["compression"] = "different";
  ASSERT_TRUE(
      folly::writeFile(folly::toJson(metadata), data.manifestPath.c_str()));
  VELOX_ASSERT_USER_THROW(
      loadExpressionBenchmarkData(data.manifestPath, input, data.profile),
      "Incompatible writer profile");
}

TEST_F(ExpressionBenchmarkDataTest, detectsMismatchAfterFirstFile) {
  const auto input = spec();
  const auto data = prepareExpressionBenchmarkData(
                        directory_->getPath() + "/fixture",
                        input,
                        {"parquet_none"},
                        pool_.get())
                        .front();
  // The first 53 rows, including several reader batches, remain correct.
  std::filesystem::copy_file(
      data.files.front(),
      data.files[1],
      std::filesystem::copy_options::overwrite_existing);
  VELOX_ASSERT_USER_THROW(
      verifyExpressionBenchmarkData(data, input, pool_.get()),
      "Fixture value mismatch at row 53");
}

TEST_F(ExpressionBenchmarkDataTest, incompleteFixtureIsNotReused) {
  const auto input = spec();
  const auto path = directory_->getPath() + "/fixture";
  std::filesystem::create_directory(path);
  VELOX_ASSERT_USER_THROW(
      prepareExpressionBenchmarkData(
          path, input, {"parquet_none"}, pool_.get()),
      "Cannot read fixture manifest");
  EXPECT_TRUE(std::filesystem::is_empty(path));
}

} // namespace
} // namespace facebook::velox
