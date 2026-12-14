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

#include <algorithm>
#include <cmath>
#include <filesystem>
#include <limits>
#include <set>

#include <arrow/util/config.h>
#include <folly/FileUtil.h>
#include <folly/Random.h>
#include <folly/ScopeGuard.h>
#include <folly/json.h>
#include <snappy-stubs-public.h>
#include <zstd.h>

#include "velox/common/file/File.h"
#include "velox/dwio/common/ReaderFactory.h"
#include "velox/dwio/parquet/RegisterParquetReader.h"
#include "velox/dwio/parquet/writer/Writer.h"

#ifdef VELOX_EXPRESSION_BENCHMARK_NIMBLE
#include "velox/dwio/nimble/reader/NimbleReaderFactory.h"
#include "velox/dwio/nimble/writer/Writer.h"
#endif

namespace facebook::velox {
namespace {

namespace fs = std::filesystem;

void checkSpec(const ExpressionBenchmarkDataSpec& spec) {
  VELOX_USER_CHECK_NOT_NULL(spec.inputType);
  VELOX_USER_CHECK_GT(
      spec.inputType->size(), 0, "Fixture schema must contain columns");
  VELOX_USER_CHECK_GT(spec.numRows, 0, "Fixture row count must be positive");
  VELOX_USER_CHECK_GT(spec.rowsPerFile, 0, "File row limit must be positive");
  VELOX_USER_CHECK_GT(spec.rowsPerGroup, 0, "Group row limit must be positive");
  for (const auto count :
       {spec.numRows, spec.rowsPerFile, spec.rowsPerGroup, spec.seed}) {
    VELOX_USER_CHECK_LE(
        count,
        std::numeric_limits<int64_t>::max(),
        "Fixture counts must fit JSON integers");
  }
  VELOX_USER_CHECK_GT(
      spec.fuzzerOptions.vectorSize,
      0,
      "Generator batch size must be positive");
  VELOX_USER_CHECK_LE(
      spec.fuzzerOptions.vectorSize, std::numeric_limits<vector_size_t>::max());
  VELOX_USER_CHECK(
      std::isfinite(spec.fuzzerOptions.nullRatio) &&
          spec.fuzzerOptions.nullRatio >= 0 &&
          spec.fuzzerOptions.nullRatio <= 1,
      "Fixture null ratio must be between zero and one");
  VELOX_USER_CHECK(
      !spec.sourceVersion.empty(), "Fixture source version is required");
  for (const auto& child : spec.inputType->children()) {
    VELOX_USER_CHECK(
        child->isDouble(),
        "Expression fixtures currently require DOUBLE inputs");
  }
}

folly::dynamic generatorMetadata(const ExpressionBenchmarkDataSpec& spec) {
  const auto& options = spec.fuzzerOptions;
  const auto& data = options.dataSpec;
  return folly::dynamic::object("manifest_version", 1)(
      "source_version", spec.sourceVersion)(
      "schema", spec.inputType->serialize())("rows", spec.numRows)(
      "seed", spec.seed)("rows_per_file", spec.rowsPerFile)(
      "rows_per_group", spec.rowsPerGroup)(
      "generator",
      folly::dynamic::object("name", "VectorFuzzer::fuzzFlat")(
          "batch_rows", options.vectorSize)("null_ratio", options.nullRatio)(
          "container_has_nulls", options.containerHasNulls)(
          "random_null_pattern", options.useRandomNullPattern)(
          "top_level_row_nulls", false)("include_nan", data.includeNaN)(
          "include_infinity", data.includeInfinity)(
          "include_negative_infinity", data.includeNegativeInfinity)(
          "include_signed_zeros", data.includeSignedZeros)(
          "include_noncanonical_nan", data.includeNonCanonicalNaN)(
          "include_extremes", data.includeExtremes)(
          "include_negative", data.includeNegative));
}

common::CompressionKind compression(const std::string& profile) {
  if (profile == "parquet_snappy") {
    return common::CompressionKind_SNAPPY;
  }
  if (profile == "parquet_zstd") {
    return common::CompressionKind_ZSTD;
  }
  VELOX_USER_CHECK_EQ(profile, "parquet_none", "Unknown Parquet profile");
  return common::CompressionKind_NONE;
}

dwio::common::FileFormat fileFormat(const std::string& profile) {
  if (profile == "nimble_default") {
#ifdef VELOX_EXPRESSION_BENCHMARK_NIMBLE
    return dwio::common::FileFormat::NIMBLE;
#else
    VELOX_USER_FAIL("nimble_default requires VELOX_ENABLE_NIMBLE");
#endif
  }
  VELOX_USER_CHECK(
      parquet::Writer::isCodecAvailable(compression(profile)),
      "Compression codec is unavailable for {}",
      profile);
  return dwio::common::FileFormat::PARQUET;
}

folly::dynamic writerMetadata(const std::string& profile) {
  if (fileFormat(profile) == dwio::common::FileFormat::NIMBLE) {
#ifdef VELOX_EXPRESSION_BENCHMARK_NIMBLE
    const facebook::nimble::CompressionOptions compressionOptions;
    const facebook::nimble::WriterOptions writerOptions;
    constexpr uint64_t kDefaultRawStripeBytes = 256UL << 20;
    auto flushPolicy = writerOptions.flushPolicyFactory();
    VELOX_CHECK(
        flushPolicy->shouldFlush({kDefaultRawStripeBytes, 0, 0}) &&
            !flushPolicy->shouldFlush({kDefaultRawStripeBytes - 1, 0, 0}),
        "Update fixture metadata for the changed default Nimble stripe policy");
    folly::dynamic candidates = folly::dynamic::object();
    for (const auto& [encoding, factor] :
         facebook::nimble::ManualEncodingSelectionPolicyFactory::
             defaultEncodingReadFactors()) {
      candidates[facebook::nimble::toString(encoding)] = factor;
    }
    return folly::dynamic::object("profile", profile)(
        "writer", "facebook::nimble::Writer")(
        "compression",
        facebook::nimble::toString(compressionOptions.compressionType))(
        "zstd_version", ZSTD_versionString())(
        "compression_level", compressionOptions.zstdCompressionLevel)(
        "minimum_compression_bytes", compressionOptions.zstdMinCompressionSize)(
        "compression_accept_ratio", compressionOptions.compressionAcceptRatio)(
        "encoding_policy", "ManualEncodingSelectionPolicyFactory default")(
        "candidate_read_factors", std::move(candidates))(
        "default_raw_stripe_bytes", kDefaultRawStripeBytes)(
        "group_policy",
        "Explicit flush at rows_per_group; default byte cap remains enabled");
#endif
  }
  return folly::dynamic::object("profile", profile)(
      "writer", "parquet-cpp-velox")("arrow_version", ARROW_VERSION_STRING)(
      "snappy_version",
      fmt::format("{}.{}.{}", SNAPPY_MAJOR, SNAPPY_MINOR, SNAPPY_PATCHLEVEL))(
      "zstd_version", ZSTD_versionString())(
      "compression", profile.substr(std::string("parquet_").size()))(
      "compression_level", "library default")(
      "encoding_policy", "Dictionary enabled; PLAIN fallback")(
      "data_page_version", 1)("group_policy", "Explicit rows_per_group")(
      "default_group_bytes",
      parquet::DefaultFlushPolicy::kDefaultBytesInRowGroup);
}

std::unique_ptr<dwio::common::Writer> makeWriter(
    const std::string& path,
    const std::string& profile,
    const ExpressionBenchmarkDataSpec& spec,
    memory::MemoryPool* writerPool) {
  if (fileFormat(profile) == dwio::common::FileFormat::NIMBLE) {
#ifdef VELOX_EXPRESSION_BENCHMARK_NIMBLE
    return std::make_unique<facebook::nimble::Writer>(
        spec.inputType,
        std::make_unique<LocalWriteFile>(path),
        *writerPool,
        facebook::nimble::WriterOptions{});
#endif
  }
  dwio::common::WriterOptions options;
  options.memoryPool = writerPool;
  options.compressionKind = compression(profile);
  auto formatOptions = std::make_shared<parquet::ParquetWriterOptions>();
  formatOptions->rowGroupRows = spec.rowsPerGroup;
  formatOptions->enableDictionary = true;
  formatOptions->useParquetDataPageV2 = false;
  options.formatSpecificOptions = formatOptions;
  return std::make_unique<parquet::Writer>(
      std::make_unique<dwio::common::LocalFileSink>(
          path, dwio::common::FileSink::Options{}),
      options,
      spec.inputType);
}

folly::dynamic observedMetadata(const dwio::common::FileMetadata* metadata) {
  folly::dynamic observed = folly::dynamic::object();
  if (const auto* parquetMetadata =
          dynamic_cast<const parquet::ParquetFileMetadata*>(metadata)) {
    const auto file = parquetMetadata->arrowMetadata();
    observed["created_by"] = file->createdBy();
    observed["groups"] = file->numRowGroups();
    int64_t minRows = std::numeric_limits<int64_t>::max();
    int64_t maxRows = 0;
    std::set<std::string> encodings;
    for (auto group = 0; group < file->numRowGroups(); ++group) {
      auto rowGroup = file->rowGroup(group);
      minRows = std::min(minRows, rowGroup->numRows());
      maxRows = std::max(maxRows, rowGroup->numRows());
      for (auto column = 0; column < file->numColumns(); ++column) {
        const auto chunk = rowGroup->columnChunk(column);
        for (auto encoding : chunk->encodings()) {
          encodings.insert(parquet::arrow::encodingToString(encoding));
        }
      }
    }
    observed["encodings"] = folly::dynamic::array();
    for (const auto& encoding : encodings) {
      observed["encodings"].push_back(encoding);
    }
    observed["min_group_rows"] = minRows;
    observed["max_group_rows"] = maxRows;
  } else {
    observed["encodings"] = nullptr;
  }
  return observed;
}

ExpressionBenchmarkData parseManifest(
    const std::string& path,
    folly::dynamic metadata,
    const ExpressionBenchmarkDataSpec& spec,
    const std::string& profile) {
  VELOX_USER_CHECK(
      metadata["input"] == generatorMetadata(spec),
      "Incompatible fixture input");
  VELOX_USER_CHECK(
      metadata["writer"] == writerMetadata(profile),
      "Incompatible writer profile");
  ExpressionBenchmarkData data{
      path,
      profile,
      fileFormat(profile),
      spec.inputType,
      {},
      std::move(metadata)};
  VELOX_USER_CHECK_EQ(
      data.metadata["files"].size(),
      spec.numRows / spec.rowsPerFile + (spec.numRows % spec.rowsPerFile != 0),
      "Fixture file partitioning changed");
  uint64_t numRows = 0;
  std::set<std::string> names;
  for (const auto& file : data.metadata["files"]) {
    const fs::path relative(file["path"].asString());
    VELOX_USER_CHECK(
        !relative.empty() && relative == relative.filename(),
        "Fixture file paths must be local file names");
    VELOX_USER_CHECK(
        names.insert(relative.string()).second, "Duplicate fixture file name");
    VELOX_USER_CHECK_EQ(
        file["rows"].asInt(),
        std::min(spec.rowsPerFile, spec.numRows - numRows),
        "Fixture file partitioning changed");
    const auto fullPath = fs::path(path).parent_path() / relative;
    VELOX_USER_CHECK_EQ(
        fs::file_size(fullPath),
        file["bytes"].asInt(),
        "Fixture file size changed");
    data.files.push_back(fullPath.string());
    numRows += file["rows"].asInt();
  }
  VELOX_USER_CHECK_EQ(numRows, spec.numRows, "Fixture row count changed");
  return data;
}

} // namespace

void registerExpressionBenchmarkReaders() {
  if (!dwio::common::hasReaderFactory(dwio::common::FileFormat::PARQUET)) {
    parquet::registerParquetReaderFactory();
  }
#ifdef VELOX_EXPRESSION_BENCHMARK_NIMBLE
  if (!dwio::common::hasReaderFactory(dwio::common::FileFormat::NIMBLE)) {
    nimble::registerNimbleReaderFactory();
  }
#endif
}

std::vector<std::string> expressionBenchmarkProfiles() {
  std::vector<std::string> profiles;
  for (const auto& profile :
       {"parquet_none", "parquet_snappy", "parquet_zstd"}) {
    if (parquet::Writer::isCodecAvailable(compression(profile))) {
      profiles.emplace_back(profile);
    }
  }
#ifdef VELOX_EXPRESSION_BENCHMARK_NIMBLE
  profiles.emplace_back("nimble_default");
#endif
  return profiles;
}

std::function<RowVectorPtr()> makeExpressionBenchmarkInput(
    const ExpressionBenchmarkDataSpec& spec,
    memory::MemoryPool* pool) {
  checkSpec(spec);
  auto fuzzer =
      std::make_shared<VectorFuzzer>(spec.fuzzerOptions, pool, spec.seed);
  return [fuzzer, spec, remaining = spec.numRows]() mutable -> RowVectorPtr {
    if (remaining == 0) {
      return nullptr;
    }
    auto batch =
        std::static_pointer_cast<RowVector>(fuzzer->fuzzFlat(spec.inputType));
    batch->resetNulls();
    const auto size = std::min<uint64_t>(batch->size(), remaining);
    if (size != batch->size()) {
      batch = std::static_pointer_cast<RowVector>(batch->slice(0, size));
    }
    remaining -= size;
    return batch;
  };
}

void forEachGeneratedBatch(
    const ExpressionBenchmarkDataSpec& spec,
    memory::MemoryPool* pool,
    const std::function<void(const RowVectorPtr&)>& consume) {
  auto next = makeExpressionBenchmarkInput(spec, pool);
  while (auto batch = next()) {
    consume(batch);
  }
}

ExpressionBenchmarkData loadExpressionBenchmarkData(
    const std::string& manifestPath,
    const ExpressionBenchmarkDataSpec& spec,
    const std::string& profile) {
  checkSpec(spec);
  std::string text;
  VELOX_USER_CHECK(
      folly::readFile(manifestPath.c_str(), text),
      "Cannot read fixture manifest: {}",
      manifestPath);
  return parseManifest(manifestPath, folly::parseJson(text), spec, profile);
}

void forEachExpressionBenchmarkDataBatch(
    const ExpressionBenchmarkData& data,
    vector_size_t batchRows,
    memory::MemoryPool* pool,
    const std::function<void(const RowVectorPtr&)>& consume) {
  VELOX_USER_CHECK_GT(batchRows, 0);
  registerExpressionBenchmarkReaders();
  for (size_t i = 0; i < data.files.size(); ++i) {
    const auto& file = data.files[i];
    dwio::common::ReaderOptions options(pool);
    options.setFileSchema(data.inputType);
    auto reader = dwio::common::getReaderFactory(data.fileFormat)
                      ->createReader(
                          std::make_unique<dwio::common::BufferedInput>(
                              std::make_shared<LocalReadFile>(file),
                              FileIoContext{.pool = pool}),
                          options);
    dwio::common::RowReaderOptions rowOptions;
    rowOptions.select(
        std::make_shared<dwio::common::ColumnSelector>(data.inputType));
    auto scanSpec = std::make_shared<common::ScanSpec>("");
    scanSpec->addAllChildFields(*data.inputType);
    rowOptions.setScanSpec(scanSpec);
    auto rowReader = reader->createRowReader(rowOptions);
    VectorPtr batch = BaseVector::create(data.inputType, 0, pool);
    uint64_t fileRows = 0;
    while (rowReader->next(batchRows, batch)) {
      fileRows += batch->size();
      consume(std::static_pointer_cast<RowVector>(batch));
    }
    VELOX_USER_CHECK_EQ(
        fileRows,
        data.metadata["files"][i]["rows"].asInt(),
        "Fixture file row count changed");
  }
}

void verifyExpressionBenchmarkData(
    const ExpressionBenchmarkData& data,
    const ExpressionBenchmarkDataSpec& spec,
    memory::MemoryPool* pool) {
  auto nextExpected = makeExpressionBenchmarkInput(spec, pool);
  RowVectorPtr expected;
  vector_size_t expectedRow = 0;
  uint64_t numRows = 0;
  forEachExpressionBenchmarkDataBatch(
      data,
      spec.fuzzerOptions.vectorSize,
      pool,
      [&](const RowVectorPtr& actual) {
        VELOX_USER_CHECK(
            actual->type()->equivalent(*spec.inputType),
            "Fixture schema changed");
        for (vector_size_t row = 0; row < actual->size(); ++row) {
          if (!expected || expectedRow == expected->size()) {
            expected = nextExpected();
            expectedRow = 0;
          }
          VELOX_USER_CHECK_NOT_NULL(expected, "Fixture contains extra rows");
          VELOX_USER_CHECK(
              expected->equalValueAt(actual.get(), expectedRow, row),
              "Fixture value mismatch at row {}",
              numRows);
          ++expectedRow;
          ++numRows;
        }
      });
  VELOX_USER_CHECK_EQ(numRows, spec.numRows, "Fixture contains missing rows");
}

std::vector<ExpressionBenchmarkData> prepareExpressionBenchmarkData(
    const std::string& directory,
    const ExpressionBenchmarkDataSpec& spec,
    const std::vector<std::string>& profiles,
    memory::MemoryPool* pool) {
  checkSpec(spec);
  VELOX_USER_CHECK(
      !profiles.empty(), "At least one writer profile is required");
  VELOX_USER_CHECK_EQ(
      std::set<std::string>(profiles.begin(), profiles.end()).size(),
      profiles.size(),
      "Writer profiles must be unique");
  for (const auto& profile : profiles) {
    fileFormat(profile);
  }

  auto load = [&](const fs::path& path, bool verify) {
    std::vector<ExpressionBenchmarkData> data;
    for (const auto& profile : profiles) {
      data.push_back(loadExpressionBenchmarkData(
          (path / (profile + ".json")).string(), spec, profile));
      if (verify) {
        verifyExpressionBenchmarkData(data.back(), spec, pool);
      }
    }
    return data;
  };
  if (fs::exists(directory)) {
    return load(directory, true);
  }

  const auto destination = fs::absolute(directory);
  fs::create_directories(destination.parent_path());
  const auto staging = fs::path(
      fmt::format(
          "{}.pending-{}", destination.string(), folly::Random::rand64()));
  VELOX_CHECK(fs::create_directory(staging));
  auto cleanup = folly::makeGuard([&] {
    std::error_code ignored;
    fs::remove_all(staging, ignored);
  });

  auto writerPool = memory::memoryManager()->addRootPool();
  std::vector<std::unique_ptr<dwio::common::Writer>> writers(profiles.size());
  std::vector<folly::dynamic> manifests;
  for (const auto& profile : profiles) {
    manifests.push_back(
        folly::dynamic::object("input", generatorMetadata(spec))(
            "writer", writerMetadata(profile))(
            "files", folly::dynamic::array()));
  }
  uint64_t numRows = 0;
  uint64_t fileRows = 0;
  uint64_t groupRows = 0;
  size_t fileIndex = 0;
  std::vector<std::string> names(profiles.size());
  auto closeFiles = [&] {
    for (size_t i = 0; i < profiles.size(); ++i) {
      while (!writers[i]->finish()) {
      }
      auto metadata = writers[i]->close();
      auto observed = observedMetadata(metadata.get());
#ifdef VELOX_EXPRESSION_BENCHMARK_NIMBLE
      if (profiles[i] == "nimble_default") {
        const auto stats = writers[i]->runtimeStats();
        const auto stripeRows = stats.find(
            std::string(
                facebook::nimble::Writer::RuntimeStats::kRowsPerStripe));
        if (stripeRows != stats.end()) {
          observed["groups"] = stripeRows->second.count;
          observed["min_group_rows"] = stripeRows->second.min;
          observed["max_group_rows"] = stripeRows->second.max;
        }
      }
#endif
      writers[i].reset();
      manifests[i]["files"].push_back(
          folly::dynamic::object("path", names[i])("rows", fileRows)(
              "bytes", fs::file_size(staging / names[i]))(
              "observed", std::move(observed)));
    }
    fileRows = 0;
    groupRows = 0;
    ++fileIndex;
  };
  forEachGeneratedBatch(spec, pool, [&](const RowVectorPtr& batch) {
    vector_size_t offset = 0;
    while (offset < batch->size()) {
      if (fileRows == 0) {
        for (size_t i = 0; i < profiles.size(); ++i) {
          names[i] = fmt::format("{}-{}.data", profiles[i], fileIndex);
          writers[i] = makeWriter(
              (staging / names[i]).string(),
              profiles[i],
              spec,
              writerPool.get());
        }
      }
      const auto size = std::min<uint64_t>(
          batch->size() - offset,
          std::min(spec.rowsPerFile - fileRows, spec.rowsPerGroup - groupRows));
      auto slice = batch->slice(offset, size);
      for (auto& writer : writers) {
        writer->write(slice);
      }
      offset += size;
      numRows += size;
      fileRows += size;
      groupRows += size;
      if (fileRows == spec.rowsPerFile || numRows == spec.numRows) {
        closeFiles();
      } else if (groupRows == spec.rowsPerGroup) {
        for (auto& writer : writers) {
          writer->flush();
        }
        groupRows = 0;
      }
    }
  });

  for (size_t i = 0; i < profiles.size(); ++i) {
    const auto path = staging / (profiles[i] + ".json");
    auto data = parseManifest(path.string(), manifests[i], spec, profiles[i]);
    verifyExpressionBenchmarkData(data, spec, pool);
    VELOX_CHECK(
        folly::writeFile(folly::toPrettyJson(manifests[i]), path.c_str()),
        "Cannot publish fixture manifest");
  }
  fs::rename(staging, destination);
  return load(destination, false);
}

} // namespace facebook::velox
