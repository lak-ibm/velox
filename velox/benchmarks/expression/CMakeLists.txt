# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

add_library(velox_expression_benchmark ExpressionBenchmark.cpp)
velox_add_test_headers(velox_expression_benchmark ExpressionBenchmark.h)
target_link_libraries(
  velox_expression_benchmark
  velox_cursor
  velox_exec
  velox_connector
  Folly::folly
)

add_library(velox_expression_benchmark_data ExpressionBenchmarkData.cpp)
velox_add_test_headers(velox_expression_benchmark_data ExpressionBenchmarkData.h)
target_link_libraries(
  velox_expression_benchmark_data
  velox_dwio_common
  velox_dwio_parquet_reader
  velox_dwio_parquet_writer
  velox_dwio_arrow_parquet_writer
  velox_file
  velox_memory
  velox_vector_fuzzer
  arrow
  Snappy::snappy
  zstd::zstd
  Folly::folly
)
if(VELOX_ENABLE_NIMBLE)
  target_compile_definitions(
    velox_expression_benchmark_data
    PRIVATE
      VELOX_EXPRESSION_BENCHMARK_NIMBLE
      DISABLE_META_INTERNAL_COMPRESSOR=1
      DISABLE_META_INTERNAL_FAISS_IVF_RABITQ_FAST_SCAN=1
  )
  target_link_libraries(velox_expression_benchmark_data nimble_writer nimble_velox_reader_factory)
endif()

add_library(velox_expression_benchmark_execution ExpressionBenchmarkExecution.cpp)
velox_add_test_headers(velox_expression_benchmark_execution ExpressionBenchmarkExecution.h)
target_link_libraries(
  velox_expression_benchmark_execution
  velox_expression_benchmark
  velox_expression_benchmark_data
  velox_benchmark_builder
  velox_hive_connector
  velox_expression
  velox_parse_parser
  velox_parse_expression
)

add_executable(velox_expression_benchmark_runner ExpressionBenchmarkMain.cpp)
target_link_libraries(
  velox_expression_benchmark_runner
  velox_expression_benchmark_execution
  velox_functions_prestosql
  gflags::gflags
  Folly::folly
)
execute_process(
  COMMAND git rev-parse HEAD
  WORKING_DIRECTORY ${PROJECT_SOURCE_DIR}
  OUTPUT_VARIABLE expression_benchmark_revision
  OUTPUT_STRIP_TRAILING_WHITESPACE
  ERROR_QUIET
)
if(NOT expression_benchmark_revision)
  set(expression_benchmark_revision "unknown")
else()
  execute_process(
    COMMAND git diff --quiet HEAD
    WORKING_DIRECTORY ${PROJECT_SOURCE_DIR}
    RESULT_VARIABLE expression_benchmark_dirty
    ERROR_QUIET
  )
  if(expression_benchmark_dirty EQUAL 1)
    string(APPEND expression_benchmark_revision "-dirty")
  endif()
endif()
target_compile_definitions(
  velox_expression_benchmark_runner
  PRIVATE VELOX_EXPRESSION_BENCHMARK_REVISION="${expression_benchmark_revision}"
)

if(VELOX_ENABLE_CUDF)
  add_library(velox_expression_benchmark_cudf ExpressionBenchmarkCudf.cpp)
  velox_add_test_headers(velox_expression_benchmark_cudf ExpressionBenchmarkCudf.h)
  target_link_libraries(
    velox_expression_benchmark_cudf
    velox_expression_benchmark
    velox_cudf_exec
    velox_cudf_expression
    velox_cudf_hive_connector
    velox_cudf_vector
    velox_connector
    velox_exec
  )
  target_link_libraries(velox_expression_benchmark_runner velox_expression_benchmark_cudf)
  target_compile_definitions(
    velox_expression_benchmark_runner
    PRIVATE VELOX_EXPRESSION_BENCHMARK_CUDF
  )
endif()

if(VELOX_BUILD_TESTING)
  add_subdirectory(tests)
endif()
