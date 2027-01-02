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

#include <memory>
#include <string>
#include <vector>

#include "arrow/api.h"
#include "arrow/filesystem/mockfs.h"
#include "arrow/io/interfaces.h"

#include "graphar/filesystem.h"
#include "graphar/fwd.h"
#include "graphar/types.h"
#include "graphar/util.h"
#include "graphar/writer_util.h"

#include <catch2/catch_test_macros.hpp>

namespace graphar {

namespace {

// An output stream whose Close() fails, emulating e.g. an S3 multipart upload
// that only reports its error on completion.
class FailingCloseOutputStream : public arrow::io::OutputStream {
 public:
  explicit FailingCloseOutputStream(
      std::shared_ptr<arrow::io::OutputStream> inner)
      : inner_(std::move(inner)) {}

  using arrow::io::OutputStream::Write;

  arrow::Status Write(const void* data, int64_t nbytes) override {
    return inner_->Write(data, nbytes);
  }
  arrow::Result<int64_t> Tell() const override { return inner_->Tell(); }
  bool closed() const override { return closed_; }
  arrow::Status Close() override {
    if (closed_) {
      return arrow::Status::OK();
    }
    closed_ = true;
    ARROW_RETURN_NOT_OK(inner_->Close());
    return arrow::Status::IOError("injected close failure");
  }

 private:
  std::shared_ptr<arrow::io::OutputStream> inner_;
  bool closed_ = false;
};

class FailingCloseFileSystem : public arrow::fs::internal::MockFileSystem {
 public:
  FailingCloseFileSystem()
      : arrow::fs::internal::MockFileSystem(
            arrow::fs::TimePoint(arrow::fs::TimePoint::duration(0))) {}

  using arrow::fs::internal::MockFileSystem::OpenOutputStream;

  arrow::Result<std::shared_ptr<arrow::io::OutputStream>> OpenOutputStream(
      const std::string& path,
      const std::shared_ptr<const arrow::KeyValueMetadata>& metadata) override {
    ARROW_ASSIGN_OR_RAISE(
        auto stream,
        arrow::fs::internal::MockFileSystem::OpenOutputStream(path, metadata));
    return std::make_shared<FailingCloseOutputStream>(std::move(stream));
  }
};

std::shared_ptr<arrow::Table> MakeTable() {
  arrow::Int64Builder id_builder;
  REQUIRE(id_builder.AppendValues({0, 1, 2}).ok());
  arrow::BooleanBuilder label_builder;
  REQUIRE(
      label_builder.AppendValues(std::vector<bool>{true, false, true}).ok());
  auto schema = arrow::schema({arrow::field("id", arrow::int64()),
                               arrow::field("label", arrow::boolean())});
  return arrow::Table::Make(schema, {id_builder.Finish().ValueOrDie(),
                                     label_builder.Finish().ValueOrDie()});
}

}  // namespace

TEST_CASE("TestWriteReportsOutputStreamCloseError") {
  FileSystem fs(std::make_shared<FailingCloseFileSystem>());
  auto table = MakeTable();

  SECTION("WriteTableToFile") {
    std::vector<FileType> file_types = {FileType::CSV, FileType::PARQUET};
#ifdef ARROW_ORC
    file_types.push_back(FileType::ORC);
#endif
    for (auto file_type : file_types) {
      auto st = fs.WriteTableToFile(table, file_type, "dir/chunk0",
                                    WriterOptions::DefaultWriterOption());
      INFO(FileTypeToString(file_type) << ": " << st.message());
      REQUIRE(!st.ok());
      REQUIRE(st.message().find("injected close failure") != std::string::npos);
    }
  }

  SECTION("WriteLabelTableToFile") {
    auto st = fs.WriteLabelTableToFile(table, "dir/chunk0");
    INFO(st.message());
    REQUIRE(!st.ok());
    REQUIRE(st.message().find("injected close failure") != std::string::npos);
  }
}

TEST_CASE("TestReadFileToValueRejectsTruncatedFile") {
  auto mock_fs = std::make_shared<arrow::fs::internal::MockFileSystem>(
      arrow::fs::TimePoint(arrow::fs::TimePoint::duration(0)));
  FileSystem fs(mock_fs);

  SECTION("Complete file") {
    IdType value = 42;
    REQUIRE(fs.WriteValueToFile<IdType>(value, "dir/full_count").ok());
    auto maybe_value = fs.ReadFileToValue<IdType>("dir/full_count");
    REQUIRE(maybe_value.status().ok());
    REQUIRE(maybe_value.value() == 42);
  }

  SECTION("Truncated file") {
    REQUIRE(fs.WriteValueToFile<std::string>("abc", "dir/short_count").ok());
    auto maybe_value = fs.ReadFileToValue<IdType>("dir/short_count");
    REQUIRE(maybe_value.has_error());
    REQUIRE(maybe_value.status().code() == StatusCode::kIOError);
  }

  SECTION("Empty file") {
    REQUIRE(fs.WriteValueToFile<std::string>("", "dir/empty_count").ok());
    auto maybe_value = fs.ReadFileToValue<IdType>("dir/empty_count");
    REQUIRE(maybe_value.has_error());
    REQUIRE(maybe_value.status().code() == StatusCode::kIOError);
  }
}

TEST_CASE("TestPathToDirectory") {
  SECTION("S3 URI without a query string") {
    REQUIRE(util::PathToDirectory("s3://bucket/ldbc/ldbc.graph.yml") ==
            "s3://bucket/ldbc/");
    REQUIRE(util::PathToDirectory("s3://bucket/ldbc.graph.yml") ==
            "s3://bucket/");
  }

  SECTION("S3 URI with a query string") {
    REQUIRE(util::PathToDirectory("s3://bucket/ldbc/ldbc.graph.yml"
                                  "?endpoint_override=host/path") ==
            "s3://bucket/ldbc/?endpoint_override=host/path");
  }

  SECTION("Paths without a scheme") {
    REQUIRE(util::PathToDirectory("/data/ldbc/ldbc.graph.yml") ==
            "/data/ldbc/");
    REQUIRE(util::PathToDirectory("ldbc/what?.graph.yml") == "ldbc/");
    REQUIRE(util::PathToDirectory("ldbc.graph.yml") == "ldbc.graph.yml");
  }
}

TEST_CASE("TestReadFileOfUnsupportedType") {
  auto mock_fs = std::make_shared<arrow::fs::internal::MockFileSystem>(
      arrow::fs::TimePoint(arrow::fs::TimePoint::duration(0)));
  FileSystem fs(mock_fs);
  const std::string path = "dir/chunk0";
  REQUIRE(fs.WriteTableToFile(MakeTable(), FileType::PARQUET, path,
                              WriterOptions::DefaultWriterOption())
              .ok());

  auto result = fs.ReadFileToTable(path, FileType::ORC);

  REQUIRE(result.has_error());
#ifndef ARROW_ORC
  REQUIRE(result.status().IsInvalid());
  REQUIRE(result.status().message().find("orc is not supported") !=
          std::string::npos);
#endif
}

TEST_CASE("TestReadParquetColumnsByName") {
  auto mock_fs = std::make_shared<arrow::fs::internal::MockFileSystem>(
      arrow::fs::TimePoint(arrow::fs::TimePoint::duration(0)));
  FileSystem fs(mock_fs);
  auto table = MakeTable();
  auto point = arrow::StructArray::Make(
                   {table->column(0)->chunk(0), table->column(0)->chunk(0)},
                   std::vector<std::string>{"x", "y"})
                   .ValueOrDie();
  table = table
              ->AddColumn(0, arrow::field("point", point->type()),
                          std::make_shared<arrow::ChunkedArray>(point))
              .ValueOrDie();
  const std::string path = "dir/chunk0";
  REQUIRE(fs.WriteTableToFile(table, FileType::PARQUET, path,
                              WriterOptions::DefaultWriterOption())
              .ok());

  SECTION("Selected columns in the requested order") {
    auto result = fs.ReadFileToTable(path, FileType::PARQUET,
                                     std::vector<std::string>{"label", "id"});
    REQUIRE(result.status().ok());
    REQUIRE(result.value()->Equals(*table->SelectColumns({2, 1}).ValueOrDie(),
                                   false));
  }

  SECTION("All columns") {
    auto result =
        fs.ReadFileToTable(path, FileType::PARQUET, std::vector<std::string>{});
    REQUIRE(result.status().ok());
    REQUIRE(result.value()->Equals(*table, false));
  }

  SECTION("Column that is not in the file") {
    auto result = fs.ReadFileToTable(path, FileType::PARQUET,
                                     std::vector<std::string>{"missing"});
    REQUIRE(result.status().IsInvalid());
  }

  SECTION("File type without column selection") {
    auto result =
        fs.ReadFileToTable(path, FileType::CSV, std::vector<std::string>{"id"});
    REQUIRE(result.status().IsInvalid());
  }
}

}  // namespace graphar
