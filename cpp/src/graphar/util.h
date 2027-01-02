/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

#pragma once

#include <memory>
#include <numeric>
#include <string>
#include <utility>
#include <vector>

#include "graphar/result.h"
#include "graphar/status.h"

#include "arrow/api.h"
#include "arrow/csv/api.h"
#include "arrow/filesystem/api.h"
#include "arrow/io/api.h"
#include "arrow/stl.h"
#include "arrow/util/config.h"
#include "arrow/util/uri.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/writer.h"
#define REGULAR_SEPARATOR "_"

// forward declarations
namespace arrow {
class Table;
class ChunkedArray;
class Array;
}  // namespace arrow

namespace graphar {

// Raw-pointer construction creates a borrowed view. A supplied owner keeps
// the backing storage alive for as long as any copy of the view exists.
template <typename T>
class Array final {
 public:
  using ValueType = T;
  Array() : data_(nullptr), size_(0) {}
  Array(const T* data, size_t size, std::shared_ptr<const void> owner = nullptr)
      : data_(data), size_(size), owner_(std::move(owner)) {}
  Array(const Array& other) = default;
  Array(Array&& other) noexcept : Array() { swap(other); }
  Array& operator=(const Array& other) = default;
  Array& operator=(Array&& other) noexcept {
    Array(std::move(other)).swap(*this);
    return *this;
  }
  ~Array() = default;

  const T& operator[](size_t index) const { return data_[index]; }

  const T* data() const { return data_; }

  size_t size() const { return size_; }

  void clear() {
    data_ = nullptr;
    size_ = 0;
    owner_.reset();
  }

  bool empty() const { return size_ == 0; }

  void swap(Array& other) {
    std::swap(data_, other.data_);
    std::swap(size_, other.size_);
    owner_.swap(other.owner_);
  }

  const T* begin() const { return data_; }

  const T* end() const { return data_ + size_; }

 private:
  const T* data_;
  size_t size_;
  std::shared_ptr<const void> owner_;
};

template <>
class Array<std::string_view> final {
 public:
  using ValueType = std::string_view;

  class iterator {
   private:
    const int32_t* offsets_;
    const uint8_t* data_;
    size_t index_;

   public:
    explicit iterator(const int32_t* offsets, const uint8_t* data, size_t index)
        : offsets_(offsets), data_(data), index_(index) {}

    const std::string_view operator*() const {
      return std::string_view(
          reinterpret_cast<const char*>(data_ + offsets_[index_]),
          offsets_[index_ + 1] - offsets_[index_]);
    }

    iterator& operator++() {
      ++index_;
      return *this;
    }

    iterator operator++(int) { return iterator(offsets_, data_, index_++); }

    iterator operator+(size_t n) {
      return iterator(offsets_, data_, index_ + n);
    }

    bool operator==(const iterator& other) const {
      return index_ == other.index_;
    }
    bool operator!=(const iterator& other) const {
      return index_ != other.index_;
    }
  };
  Array() : offsets_(nullptr), data_(nullptr), size_(0) {}
  explicit Array(const int32_t* offsets, const uint8_t* data, size_t size,
                 std::shared_ptr<const void> owner = nullptr)
      : offsets_(offsets), data_(data), size_(size), owner_(std::move(owner)) {}
  Array(const Array& other) = default;
  Array(Array&& other) noexcept : Array() { swap(other); }
  Array& operator=(const Array& other) = default;
  Array& operator=(Array&& other) noexcept {
    Array(std::move(other)).swap(*this);
    return *this;
  }
  ~Array() = default;

  const std::string_view operator[](size_t index) const {
    return std::string_view(
        reinterpret_cast<const char*>(data_ + offsets_[index]),
        offsets_[index + 1] - offsets_[index]);
  }

  const int32_t* offsets() const { return offsets_; }
  const uint8_t* data() const { return data_; }

  size_t size() const { return size_; }

  void clear() {
    offsets_ = nullptr;
    data_ = nullptr;
    size_ = 0;
    owner_.reset();
  }

  bool empty() const { return size_ == 0; }

  void swap(Array& other) {
    std::swap(offsets_, other.offsets_);
    std::swap(data_, other.data_);
    std::swap(size_, other.size_);
    owner_.swap(other.owner_);
  }

  const iterator begin() const { return iterator(offsets_, data_, 0); }
  const iterator end() const { return iterator(offsets_, data_, size_); }

 private:
  const int32_t* offsets_;
  const uint8_t* data_;
  size_t size_;
  std::shared_ptr<const void> owner_;
};

using Int32Array = Array<int32_t>;
using Int64Array = Array<int64_t>;
using FloatArray = Array<float>;
using DoubleArray = Array<double>;
using StringArray = Array<std::string_view>;

/**
 * @brief Initialize Arrow compute kernels exactly once (thread-safe).
 *
 * The result of the first initialization is cached and returned on all
 * subsequent calls.
 */
Status EnsureComputeInitialized();

/**
 * @brief Initialize Arrow compute kernels and Arrow Dataset internals exactly
 * once (thread-safe).
 */
Status EnsureDatasetInitialized();

}  // namespace graphar

namespace graphar::util {

struct IndexConverter {
  explicit IndexConverter(std::vector<IdType>&& edge_chunk_nums)
      : edge_chunk_nums_(std::move(edge_chunk_nums)) {}
  IdType IndexPairToGlobalChunkIndex(IdType vertex_chunk_index,
                                     IdType edge_chunk_index) {
    IdType global_edge_chunk_index = 0;
    for (IdType i = 0; i < vertex_chunk_index; ++i) {
      global_edge_chunk_index += edge_chunk_nums_[i];
    }
    return global_edge_chunk_index + edge_chunk_index;
  }

  // convert edge global chunk index to <vertex_chunk_index, edge_chunk_index>
  std::pair<IdType, IdType> GlobalChunkIndexToIndexPair(IdType global_index) {
    std::pair<IdType, IdType> index_pair(0, 0);
    for (size_t i = 0; i < edge_chunk_nums_.size(); ++i) {
      if (global_index < edge_chunk_nums_[i]) {
        index_pair.first = static_cast<IdType>(i);
        index_pair.second = global_index;
        break;
      }
      global_index -= edge_chunk_nums_[i];
    }
    return index_pair;
  }

 private:
  std::vector<IdType> edge_chunk_nums_;
};

static IdType IndexPairToGlobalChunkIndex(
    const std::vector<IdType>& edge_chunk_nums, IdType vertex_chunk_index,
    IdType edge_chunk_index) {
  IdType global_edge_chunk_index = 0;
  for (IdType i = 0; i < vertex_chunk_index; ++i) {
    global_edge_chunk_index += edge_chunk_nums[i];
  }
  return global_edge_chunk_index + edge_chunk_index;
}

// convert edge global chunk index to <vertex_chunk_index, edge_chunk_index>
static std::pair<IdType, IdType> GlobalChunkIndexToIndexPair(
    const std::vector<IdType>& edge_chunk_nums, IdType global_index) {
  std::pair<IdType, IdType> index_pair(0, 0);
  for (size_t i = 0; i < edge_chunk_nums.size(); ++i) {
    if (global_index < edge_chunk_nums[i]) {
      index_pair.first = static_cast<IdType>(i);
      index_pair.second = global_index;
      break;
    }
    global_index -= edge_chunk_nums[i];
  }
  return index_pair;
}

std::shared_ptr<arrow::ChunkedArray> GetArrowColumnByName(
    std::shared_ptr<arrow::Table> const& table, const std::string& name);

std::shared_ptr<arrow::Array> GetArrowArrayByChunkIndex(
    std::shared_ptr<arrow::ChunkedArray> const& chunk_array,
    int64_t chunk_index);

Result<const void*> GetArrowArrayData(
    std::shared_ptr<arrow::Array> const& array);

/**
 * @brief Get a single contiguous array holding all the values of a chunked
 * array. If the chunked array has exactly one chunk, it is returned as is;
 * otherwise all the chunks are concatenated (an empty array is returned when
 * there are no chunks).
 */
Result<std::shared_ptr<arrow::Array>> CombineChunkedArray(
    std::shared_ptr<arrow::ChunkedArray> const& chunked_array);

/**
 * @brief Get an array holding only the first value of a chunked array,
 * skipping leading empty chunks. Returns an IndexError if the chunked array
 * contains no values.
 */
Result<std::shared_ptr<arrow::Array>> GetFirstValueAsArray(
    std::shared_ptr<arrow::ChunkedArray> const& chunked_array);

/**
 * @brief Return the directory part of a path, with the trailing slash.
 *
 * The query string of an S3 URI, such as "?endpoint_override=host", is kept
 * after the directory. A path without a slash is returned unchanged.
 */
std::string PathToDirectory(const std::string& path);

static std::string ConcatStringWithDelimiter(
    const std::vector<std::string>& str_vec, const std::string& delimiter) {
  return std::accumulate(
      std::begin(str_vec), std::end(str_vec), std::string(),
      [&delimiter](const std::string& ss, const std::string& s) {
        return ss.empty() ? s : ss + delimiter + s;
      });
}

template <typename T>
struct ValueGetter {
  static T Value(const void* data, int64_t offset) {
    return reinterpret_cast<const T*>(data)[offset];
  }
};

template <>
struct ValueGetter<std::string> {
  static std::string Value(const void* data, int64_t offset);
};

/**
 * @brief The value getter for boolean.
 *
 * The values of a boolean array are bit-packed instead of stored as a plain
 * bool array, so the data passed in is the arrow::BooleanArray itself, which
 * is also what GetArrowArrayData returns for a boolean array.
 */
template <>
struct ValueGetter<bool> {
  static bool Value(const void* data, int64_t offset);
};

static arrow::Status OpenParquetArrowReader(
    const std::string& file_path, arrow::MemoryPool* pool,
    std::unique_ptr<parquet::arrow::FileReader>* parquet_reader) {
  std::shared_ptr<arrow::io::RandomAccessFile> input;
  ARROW_ASSIGN_OR_RAISE(input, arrow::io::ReadableFile::Open(file_path));
#if defined(ARROW_VERSION) && ARROW_VERSION < 19000000
  ARROW_RETURN_NOT_OK(parquet::arrow::OpenFile(input, pool, parquet_reader));
#else
  ARROW_ASSIGN_OR_RAISE(auto reader, parquet::arrow::OpenFile(input, pool));
  *parquet_reader = std::move(reader);
#endif
  return arrow::Status::OK();
}

}  // namespace graphar::util
