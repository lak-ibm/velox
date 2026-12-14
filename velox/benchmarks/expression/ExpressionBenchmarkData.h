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

#include <functional>

#include <folly/dynamic.h>

#include "velox/dwio/common/Options.h"
#include "velox/vector/fuzzer/VectorFuzzer.h"

namespace facebook::velox {

/// Reproducible, bounded extension of an existing benchmark's input generator.
struct ExpressionBenchmarkDataSpec {
  RowTypePtr inputType;
  VectorFuzzer::Options fuzzerOptions;
  uint64_t numRows;
  uint64_t seed;
  uint64_t rowsPerFile;
  uint64_t rowsPerGroup;
  /// Identifies the source used to build the generator and writers.
  std::string sourceVersion;
};

/// A local manifest and the files it describes. Paths are resolved relative to
/// the manifest, so a completed fixture directory can be relocated.
struct ExpressionBenchmarkData {
  std::string manifestPath;
  std::string profile;
  dwio::common::FileFormat fileFormat;
  RowTypePtr inputType;
  std::vector<std::string> files;
  folly::dynamic metadata;
};

/// Registers the readers enabled in this build. Safe to call repeatedly.
void registerExpressionBenchmarkReaders();

/// Returns only profiles supported by the enabled writers and codecs.
std::vector<std::string> expressionBenchmarkProfiles();

/// Returns a bounded pull generator; a null vector marks end of input.
std::function<RowVectorPtr()> makeExpressionBenchmarkInput(
    const ExpressionBenchmarkDataSpec& spec,
    memory::MemoryPool* pool);

/// Uses one continuing VectorFuzzer stream. The last batch may be shorter;
/// subsequent batches never repeat a previously generated vector. Top-level
/// rows are structural; nullable tests generate nulls in their child columns.
void forEachGeneratedBatch(
    const ExpressionBenchmarkDataSpec& spec,
    memory::MemoryPool* pool,
    const std::function<void(const RowVectorPtr&)>& consume);

/// Writes the same generated batches to every profile, verifies all rows with
/// fresh readers, and atomically publishes the completed directory. Existing
/// fixtures are accepted only when their provenance and all values match.
std::vector<ExpressionBenchmarkData> prepareExpressionBenchmarkData(
    const std::string& directory,
    const ExpressionBenchmarkDataSpec& spec,
    const std::vector<std::string>& profiles,
    memory::MemoryPool* pool);

/// Loads a manifest and rejects incompatible generator, schema, partitioning,
/// writer-version, or profile metadata. Does not read file payloads.
ExpressionBenchmarkData loadExpressionBenchmarkData(
    const std::string& manifestPath,
    const ExpressionBenchmarkDataSpec& spec,
    const std::string& profile);

/// Reads every file in order with bounded memory. For untimed validation only.
void forEachExpressionBenchmarkDataBatch(
    const ExpressionBenchmarkData& data,
    vector_size_t batchRows,
    memory::MemoryPool* pool,
    const std::function<void(const RowVectorPtr&)>& consume);

/// Compares all decoded values, types, nulls and row counts with the original
/// generated data. Reader batch boundaries need not match generator batches.
void verifyExpressionBenchmarkData(
    const ExpressionBenchmarkData& data,
    const ExpressionBenchmarkDataSpec& spec,
    memory::MemoryPool* pool);

} // namespace facebook::velox
