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

#include <parquet/types.h>
#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <ostream>
#include <sstream>
#include <string>
#include <system_error>  // NOLINT(build/c++11)
#include <tuple>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "graphar/label.h"
#include "graphar/util.h"
#include "graphar/writer_util.h"
#ifdef ARROW_ORC
#include "arrow/adapters/orc/adapter.h"
#endif
#include "arrow/csv/api.h"
#include "arrow/filesystem/api.h"
#include "arrow/io/api.h"
#include "arrow/stl.h"
#include "arrow/util/uri.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/writer.h"
#include "parquet/schema.h"

#include "./util.h"
#include "graphar/api/arrow_reader.h"
#include "graphar/api/arrow_writer.h"
#include "graphar/api/high_level_writer.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

namespace graphar {

TEST_CASE_METHOD(GlobalFixture, "TestVertexPropertyWriter") {
  std::string path = test_data_dir + "/ldbc_sample/person_0_0.csv";
  arrow::io::IOContext io_context = arrow::io::default_io_context();

  auto fs = arrow::fs::FileSystemFromUriOrPath(path).ValueOrDie();
  std::shared_ptr<arrow::io::InputStream> input =
      fs->OpenInputStream(path).ValueOrDie();

  auto read_options = arrow::csv::ReadOptions::Defaults();
  auto parse_options = arrow::csv::ParseOptions::Defaults();
  parse_options.delimiter = '|';
  auto convert_options = arrow::csv::ConvertOptions::Defaults();

  // Instantiate TableReader from input stream and options
  auto maybe_reader = arrow::csv::TableReader::Make(
      io_context, input, read_options, parse_options, convert_options);
  REQUIRE(maybe_reader.ok());
  std::shared_ptr<arrow::csv::TableReader> reader = *maybe_reader;

  // Read table from CSV file
  auto maybe_table = reader->Read();
  REQUIRE(maybe_table.ok());
  std::shared_ptr<arrow::Table> table = *maybe_table;
  std::cout << table->num_rows() << ' ' << table->num_columns() << std::endl;

  // Construct the writer
  std::string vertex_meta_file_parquet =
      test_data_dir + "/ldbc_sample/parquet/" + "person.vertex.yml";
  auto vertex_meta_parquet = Yaml::LoadFile(vertex_meta_file_parquet).value();
  auto vertex_info_parquet = VertexInfo::Load(vertex_meta_parquet).value();
  auto maybe_writer = VertexPropertyWriter::Make(vertex_info_parquet, "/tmp/");
  REQUIRE(!maybe_writer.has_error());
  auto writer = maybe_writer.value();

  // Get & set validate level
  REQUIRE(writer->GetValidateLevel() == ValidateLevel::no_validate);
  writer->SetValidateLevel(ValidateLevel::strong_validate);
  REQUIRE(writer->GetValidateLevel() == ValidateLevel::strong_validate);

  // Valid cases
  // Write the table
  REQUIRE(writer->WriteTable(table, 0).ok());
  // Write the number of vertices
  REQUIRE(writer->WriteVerticesNum(table->num_rows()).ok());

  // Check vertex count
  input = fs->OpenInputStream("/tmp/vertex/person/vertex_count").ValueOrDie();
  auto num = input->Read(sizeof(IdType)).ValueOrDie();
  const IdType* ptr = reinterpret_cast<const IdType*>(num->data());
  REQUIRE((*ptr) == table->num_rows());

  // Invalid cases
  // Invalid vertices number
  REQUIRE(writer->WriteVerticesNum(-1).IsInvalid());
  // Out of range
  REQUIRE(writer->WriteChunk(table, 0).IsInvalid());
  // Invalid chunk id
  auto chunk = table->Slice(0, vertex_info_parquet->GetChunkSize());
  REQUIRE(writer->WriteChunk(chunk, -1).IsIndexError());
  // Invalid property group
  Property p1("invalid_property", int32(), false);
  auto pg1 = CreatePropertyGroup({p1}, FileType::CSV);
  REQUIRE(writer->WriteTable(table, pg1, 0).IsKeyError());
  // Property not found in table
  std::shared_ptr<arrow::Table> tmp_table =
      table->RenameColumns({"original_id", "firstName", "lastName", "id"})
          .ValueOrDie();
  auto pg2 = vertex_info_parquet->GetPropertyGroup("firstName");
  REQUIRE(writer->WriteTable(tmp_table, pg2, 0).IsInvalid());
  // Invalid data type
  auto pg3 = vertex_info_parquet->GetPropertyGroup("id");
  REQUIRE(writer->WriteTable(tmp_table, pg3, 0).IsTypeError());

#ifdef ARROW_ORC
  SECTION("TestOrcParquetReader") {
    arrow::Status st;
    arrow::MemoryPool* pool = arrow::default_memory_pool();
    std::string path1 = test_data_dir + "/ldbc_sample/orc" +
                        "/vertex/person/firstName_lastName_gender/chunk1";
    std::string path2 = test_data_dir + "/ldbc_sample/parquet" +
                        "/vertex/person/firstName_lastName_gender/chunk1";
    arrow::io::IOContext io_context = arrow::io::default_io_context();

    // Open ORC file reader
    auto fs1 = arrow::fs::FileSystemFromUriOrPath(path1).ValueOrDie();
    std::shared_ptr<arrow::io::RandomAccessFile> input1 =
        fs1->OpenInputFile(path1).ValueOrDie();
    std::unique_ptr<arrow::adapters::orc::ORCFileReader> reader =
        arrow::adapters::orc::ORCFileReader::Open(input1, pool).ValueOrDie();

    // Read entire file as a single Arrow table
    auto maybe_table = reader->Read();
    std::shared_ptr<arrow::Table> table1 = maybe_table.ValueOrDie();

    // Open Parquet file reader
    std::unique_ptr<parquet::arrow::FileReader> arrow_reader;
    st = graphar::util::OpenParquetArrowReader(path2, pool, &arrow_reader);

    // Read entire file as a single Arrow table
    auto maybe_table2 = ReadParquetTable(arrow_reader.get());
    REQUIRE(maybe_table2.ok());
    auto table2 = maybe_table2.ValueOrDie();

    REQUIRE(table1->GetColumnByName("firstName")->ToString() ==
            table2->GetColumnByName("firstName")->ToString());
    REQUIRE(table1->GetColumnByName("lastName")->ToString() ==
            table2->GetColumnByName("lastName")->ToString());
    REQUIRE(table1->GetColumnByName("gender")->ToString() ==
            table2->GetColumnByName("gender")->ToString());
  }
#endif
  SECTION("TestIndexColumnOfEachChunk") {
    const IdType chunk_size = vertex_info_parquet->GetChunkSize();
    const IdType start_chunk_index = 3;
    const IdType length = 2 * chunk_size + 1;
    REQUIRE(length <= table->num_rows());
    REQUIRE(
        writer->WriteTable(table->Slice(0, length), start_chunk_index).ok());
    auto pg = vertex_info_parquet->GetPropertyGroup("id");
    REQUIRE(
        writer->WriteTable(table->Slice(0, length), pg, start_chunk_index + 3)
            .ok());

    // both overloads number the rows on from the chunk they start at
    for (IdType start : {start_chunk_index, start_chunk_index + 3}) {
      for (IdType row = 0; row < length; row += chunk_size) {
        const IdType chunk_index = start + row / chunk_size;
        std::unique_ptr<parquet::arrow::FileReader> chunk_reader;
        REQUIRE(graphar::util::OpenParquetArrowReader(
                    "/tmp/vertex/person/id/chunk" + std::to_string(chunk_index),
                    arrow::default_memory_pool(), &chunk_reader)
                    .ok());
        auto maybe_chunk = ReadParquetTable(chunk_reader.get());
        REQUIRE(maybe_chunk.ok());
        auto index =
            (*maybe_chunk)->GetColumnByName(GeneralParams::kVertexIndexCol);
        REQUIRE(index != nullptr);
        REQUIRE(index->length() == std::min(chunk_size, length - row));
        for (int64_t i = 0; i < index->length(); i++) {
          auto value = std::static_pointer_cast<arrow::Int64Scalar>(
              index->GetScalar(i).ValueOrDie());
          REQUIRE(value->value == chunk_index * chunk_size + i);
        }
      }
    }
  }
  SECTION("TestVertexPropertyWriterWithOption") {
    // csv file
    // Construct the writer
    std::string vertex_meta_file_csv =
        test_data_dir + "/ldbc_sample/csv/" + "person.vertex.yml";
    auto vertex_meta_csv = Yaml::LoadFile(vertex_meta_file_csv).value();
    auto vertex_info_csv = VertexInfo::Load(vertex_meta_csv).value();
    auto csv_options = WriterOptions::CSVOptionBuilder();
    auto wopt = csv_options.build();
    csv_options.include_header(true);
    csv_options.delimiter('|');
    auto maybe_writer =
        VertexPropertyWriter::Make(vertex_info_csv, "/tmp/option/", wopt);
    REQUIRE(!maybe_writer.has_error());
    auto writer = maybe_writer.value();
    REQUIRE(writer->WriteTable(table, 0).ok());
    // read csv file
    auto parse_options = arrow::csv::ParseOptions::Defaults();
    parse_options.delimiter = '|';
    std::shared_ptr<arrow::io::InputStream> chunk0_input =
        fs->OpenInputStream(
              "/tmp/option/vertex/person/firstName_lastName_gender/chunk0")
            .ValueOrDie();
    auto read_options = arrow::csv::ReadOptions::Defaults();
    auto csv_reader =
        arrow::csv::TableReader::Make(arrow::io::default_io_context(),
                                      chunk0_input, read_options, parse_options,
                                      arrow::csv::ConvertOptions::Defaults())
            .ValueOrDie();
    auto maybe_table = csv_reader->Read();
    REQUIRE(maybe_table.ok());
    std::shared_ptr<arrow::Table> csv_table = *maybe_table;
    REQUIRE(csv_table->num_rows() == vertex_info_csv->GetChunkSize());
    REQUIRE(csv_table->num_columns() ==
            static_cast<int>(vertex_info_csv->GetPropertyGroup("firstName")
                                 ->GetProperties()
                                 .size()) +
                1);
    // type parquet, no option: ZSTD
    maybe_writer =
        VertexPropertyWriter::Make(vertex_info_parquet, "/tmp/no_option/");
    REQUIRE(!maybe_writer.has_error());
    REQUIRE(maybe_writer.value()->WriteTable(table, 0).ok());
    std::unique_ptr<parquet::arrow::FileReader> no_option_reader;
    REQUIRE(graphar::util::OpenParquetArrowReader(
                "/tmp/no_option/vertex/person/firstName_lastName_gender/chunk0",
                arrow::default_memory_pool(), &no_option_reader)
                .ok());
    REQUIRE(no_option_reader->parquet_reader()
                ->metadata()
                ->RowGroup(0)
                ->ColumnChunk(0)
                ->compression() == parquet::Compression::ZSTD);
    // type parquet
    auto options_parquet_Builder = WriterOptions::ParquetOptionBuilder(wopt);
    options_parquet_Builder.compression(arrow::Compression::type::UNCOMPRESSED);
    options_parquet_Builder.enable_statistics(false);
    parquet::SortingColumn sc;
    sc.column_idx = 1;
    std::vector<::parquet::SortingColumn> columns = {sc};
    options_parquet_Builder.sorting_columns(columns)
        .enable_store_decimal_as_integer(true)
        .max_row_group_length(10);
    wopt = options_parquet_Builder.build();
    maybe_writer =
        VertexPropertyWriter::Make(vertex_info_parquet, "/tmp/option/", wopt);
    REQUIRE(!maybe_writer.has_error());
    writer = maybe_writer.value();
    REQUIRE(writer->WriteTable(table, 0).ok());
    // read parquet file
    std::string parquet_file =
        "/tmp/option/vertex/person/firstName_lastName_gender/chunk0";
    std::unique_ptr<parquet::arrow::FileReader> parquet_reader;
    auto st = graphar::util::OpenParquetArrowReader(
        parquet_file, arrow::default_memory_pool(), &parquet_reader);
    REQUIRE(st.ok());
    auto maybe_parquet_table = ReadParquetTable(parquet_reader.get());
    REQUIRE(maybe_parquet_table.ok());
    auto parquet_table = maybe_parquet_table.ValueOrDie();
    auto parquet_metadata = parquet_reader->parquet_reader()->metadata();
    auto row_group_meta = parquet_metadata->RowGroup(0);
    auto col_meta = row_group_meta->ColumnChunk(0);
    REQUIRE(row_group_meta->sorting_columns().size() == 1);
    REQUIRE(row_group_meta->sorting_columns()[0].column_idx == 1);
    REQUIRE(col_meta->compression() == parquet::Compression::UNCOMPRESSED);
    REQUIRE(!col_meta->statistics());
    REQUIRE(parquet_table->num_rows() == vertex_info_parquet->GetChunkSize());
    REQUIRE(parquet_metadata->num_row_groups() ==
            parquet_table->num_rows() / 10);
    REQUIRE(parquet_table->num_columns() ==
            static_cast<int>(vertex_info_parquet->GetPropertyGroup("firstName")
                                 ->GetProperties()
                                 .size() +
                             1));
#ifdef ARROW_ORC
    std::string vertex_meta_file_orc =
        test_data_dir + "/ldbc_sample/orc/" + "person.vertex.yml";
    auto vertex_meta_orc = Yaml::LoadFile(vertex_meta_file_orc).value();
    auto vertex_info_orc = VertexInfo::Load(vertex_meta_orc).value();
    auto optionsOrcBuilder = WriterOptions::ORCOptionBuilder(wopt);
    optionsOrcBuilder.compression(arrow::Compression::type::ZSTD);
    wopt = optionsOrcBuilder.build();
    maybe_writer =
        VertexPropertyWriter::Make(vertex_info_orc, "/tmp/option/", wopt);
    REQUIRE(!maybe_writer.has_error());
    writer = maybe_writer.value();
    REQUIRE(writer->WriteTable(table, 0).ok());
    auto fs1 = arrow::fs::FileSystemFromUriOrPath(
                   "/tmp/option/vertex/person/firstName_lastName_gender/chunk0")
                   .ValueOrDie();
    std::shared_ptr<arrow::io::RandomAccessFile> input1 =
        fs1->OpenInputFile(
               "/tmp/option/vertex/person/firstName_lastName_gender/chunk0")
            .ValueOrDie();
    arrow::MemoryPool* pool = arrow::default_memory_pool();
    std::unique_ptr<arrow::adapters::orc::ORCFileReader> reader =
        arrow::adapters::orc::ORCFileReader::Open(input1, pool).ValueOrDie();
    // Read entire file as a single Arrow table
    maybe_table = reader->Read();
    std::shared_ptr<arrow::Table> table1 = maybe_table.ValueOrDie();
    REQUIRE(reader->GetCompression() == parquet::Compression::ZSTD);
    REQUIRE(table1->num_rows() == vertex_info_parquet->GetChunkSize());
    REQUIRE(table1->num_columns() ==
            static_cast<int>(vertex_info_parquet->GetPropertyGroup("firstName")
                                 ->GetProperties()
                                 .size()) +
                1);
#endif
  }
}
TEST_CASE_METHOD(GlobalFixture, "TestEdgeChunkWriter") {
  arrow::Status st;
  arrow::MemoryPool* pool = arrow::default_memory_pool();
  std::string path = test_data_dir +
                     "/ldbc_sample/parquet/edge/person_knows_person/"
                     "unordered_by_source/adj_list/part0/chunk0";
  std::unique_ptr<parquet::arrow::FileReader> arrow_reader;
  st = graphar::util::OpenParquetArrowReader(path, pool, &arrow_reader);
  // Read entire file as a single Arrow table
  auto maybe_table = ReadParquetTable(arrow_reader.get());
  REQUIRE(maybe_table.ok());

  std::shared_ptr<arrow::Table> table =
      maybe_table.ValueOrDie()
          ->RenameColumns(
              {GeneralParams::kSrcIndexCol, GeneralParams::kDstIndexCol})
          .ValueOrDie();
  std::cout << table->schema()->ToString() << std::endl;
  std::cout << table->num_rows() << ' ' << table->num_columns() << std::endl;
  // Construct the writer
  std::string edge_meta_file_csv =
      test_data_dir + "/ldbc_sample/csv/" + "person_knows_person.edge.yml";
  auto edge_meta_csv = Yaml::LoadFile(edge_meta_file_csv).value();
  auto edge_info_csv = EdgeInfo::Load(edge_meta_csv).value();
  auto adj_list_type = AdjListType::ordered_by_source;

  SECTION("TestEdgeChunkWriterLastOffsetChunk") {
    // edges of vertex chunk 9, which holds the vertices 900 to 902
    arrow::Int64Builder src_builder, dst_builder;
    REQUIRE(src_builder.AppendValues({900, 900, 901, 902}).ok());
    REQUIRE(dst_builder.AppendValues({0, 1, 2, 3}).ok());
    auto edges = arrow::Table::Make(
        arrow::schema(
            {arrow::field(GeneralParams::kSrcIndexCol, arrow::int64()),
             arrow::field(GeneralParams::kDstIndexCol, arrow::int64())}),
        {src_builder.Finish().ValueOrDie(), dst_builder.Finish().ValueOrDie()});
    auto read_offsets = [](const std::string& prefix) {
      auto fs = arrow::fs::FileSystemFromUriOrPath(prefix).ValueOrDie();
      auto input = fs->OpenInputStream(prefix +
                                       "edge/person_knows_person/"
                                       "ordered_by_source/offset/chunk9")
                       .ValueOrDie();
      auto parse_options = arrow::csv::ParseOptions::Defaults();
      parse_options.delimiter = '|';
      auto table = arrow::csv::TableReader::Make(
                       arrow::io::default_io_context(), input,
                       arrow::csv::ReadOptions::Defaults(), parse_options,
                       arrow::csv::ConvertOptions::Defaults())
                       .ValueOrDie()
                       ->Read()
                       .ValueOrDie();
      return std::static_pointer_cast<arrow::Int64Array>(
          table->column(0)->chunk(0));
    };

    // with the vertex count: one offset per vertex + 1
    auto writer =
        EdgeChunkWriter::Make(edge_info_csv, "/tmp/last_offset/", adj_list_type)
            .value();
    REQUIRE(writer->WriteVerticesNum(903).ok());
    REQUIRE(writer->SortAndWriteAdjListTable(edges, 9, 0).ok());
    auto offsets = read_offsets("/tmp/last_offset/");
    REQUIRE(offsets->length() == 4);
    for (int64_t i = 0; i < 4; i++) {
      REQUIRE(offsets->Value(i) == std::vector<int64_t>{0, 2, 3, 4}[i]);
    }

    // without it: padded to the whole vertex chunk, as before
    writer = EdgeChunkWriter::Make(edge_info_csv, "/tmp/padded_offset/",
                                   adj_list_type)
                 .value();
    REQUIRE(writer->SortAndWriteAdjListTable(edges, 9, 0).ok());
    REQUIRE(read_offsets("/tmp/padded_offset/")->length() == 101);
  }

  SECTION("TestEdgeChunkWriterWithoutOption") {
    auto maybe_writer =
        EdgeChunkWriter::Make(edge_info_csv, "/tmp/", adj_list_type);
    REQUIRE(!maybe_writer.has_error());
    auto writer = maybe_writer.value();

    // Get & set validate level
    REQUIRE(writer->GetValidateLevel() == ValidateLevel::no_validate);
    writer->SetValidateLevel(ValidateLevel::strong_validate);
    REQUIRE(writer->GetValidateLevel() == ValidateLevel::strong_validate);

    // Valid cases
    // Write adj list of vertex chunk 0 to files
    REQUIRE(writer->SortAndWriteAdjListTable(table, 0, 0).ok());
    // Write number of edges for vertex chunk 0
    REQUIRE(writer->WriteEdgesNum(0, table->num_rows()).ok());
    // Write number of vertices
    REQUIRE(writer->WriteVerticesNum(903).ok());

    auto fs = arrow::fs::FileSystemFromUriOrPath("/tmp/edge/").ValueOrDie();
    // Check the number of edges
    std::shared_ptr<arrow::io::InputStream> input2 =
        fs->OpenInputStream(
              "/tmp/edge/person_knows_person/ordered_by_source/edge_count0")
            .ValueOrDie();
    auto edge_num = input2->Read(sizeof(IdType)).ValueOrDie();
    const IdType* edge_num_ptr =
        reinterpret_cast<const IdType*>(edge_num->data());
    REQUIRE((*edge_num_ptr) == table->num_rows());

    // Check the number of vertices
    std::shared_ptr<arrow::io::InputStream> input3 =
        fs->OpenInputStream(
              "/tmp/edge/person_knows_person/ordered_by_source/vertex_count")
            .ValueOrDie();
    auto vertex_num = input3->Read(sizeof(IdType)).ValueOrDie();
    const auto* vertex_num_ptr =
        reinterpret_cast<const IdType*>(vertex_num->data());
    REQUIRE((*vertex_num_ptr) == 903);

    // Invalid cases
    // Invalid count or index
    REQUIRE(writer->WriteEdgesNum(-1, 0).IsIndexError());
    REQUIRE(writer->WriteEdgesNum(0, -1).IsIndexError());
    REQUIRE(writer->WriteVerticesNum(-1).IsIndexError());
    // Out of range
    REQUIRE(writer->WriteOffsetChunk(table, 0).IsInvalid());
    // Invalid chunk id
    REQUIRE(writer->WriteAdjListChunk(table, -1, 0).IsIndexError());
    REQUIRE(writer->WriteAdjListChunk(table, 0, -1).IsIndexError());
    // Invalid adj list type
    auto invalid_adj_list_type = AdjListType::unordered_by_dest;
    auto maybe_writer2 =
        EdgeChunkWriter::Make(edge_info_csv, "/tmp/", invalid_adj_list_type);
    REQUIRE(maybe_writer2.has_error());
    // Invalid property group
    Property p1("invalid_property", int32(), false);
    auto pg1 = CreatePropertyGroup({p1}, FileType::CSV);
    REQUIRE(writer->WritePropertyChunk(table, pg1, 0, 0).IsKeyError());
    // Property not found in table
    auto pg2 = edge_info_csv->GetPropertyGroup("creationDate");
    REQUIRE(writer->WritePropertyChunk(table, pg2, 0, 0).IsInvalid());
    // Required columns not found
    std::shared_ptr<arrow::Table> tmp_table =
        table->RenameColumns({"creationDate", "tmp_property"}).ValueOrDie();
    REQUIRE(writer->WriteAdjListChunk(tmp_table, 0, 0).IsInvalid());
    // Invalid data type
    REQUIRE(writer->WritePropertyChunk(tmp_table, pg2, 0, 0).IsTypeError());
  }
  SECTION("TestEdgeChunkWriterWithOption") {
    WriterOptions::CSVOptionBuilder csv_options_builder;
    csv_options_builder.include_header(true).delimiter('|');
    auto maybe_writer =
        EdgeChunkWriter::Make(edge_info_csv, "/tmp/option/", adj_list_type,
                              csv_options_builder.build());
    REQUIRE(!maybe_writer.has_error());
    auto writer = maybe_writer.value();

    // Valid: Write adj list with options
    auto write_status = writer->SortAndWriteAdjListTable(table, 0, 0);
    INFO(write_status.message());
    REQUIRE(write_status.ok());
    // Valid: Write edge count
    REQUIRE(writer->WriteEdgesNum(0, table->num_rows()).ok());
    // Valid: Write vertex count
    REQUIRE(writer->WriteVerticesNum(903).ok());

    // Read back CSV file and check delimiter/header
    auto parse_options = arrow::csv::ParseOptions::Defaults();
    parse_options.delimiter = '|';
    auto read_options = arrow::csv::ReadOptions::Defaults();
    auto fs = arrow::fs::FileSystemFromUriOrPath("/tmp/option/").ValueOrDie();
    std::shared_ptr<arrow::io::InputStream> chunk0_input =
        fs->OpenInputStream(
              "/tmp/option/edge/person_knows_person/ordered_by_source/adj_list/"
              "part0/chunk0")
            .ValueOrDie();
    auto csv_reader =
        arrow::csv::TableReader::Make(arrow::io::default_io_context(),
                                      chunk0_input, read_options, parse_options,
                                      arrow::csv::ConvertOptions::Defaults())
            .ValueOrDie();
    auto maybe_table2 = csv_reader->Read();
    REQUIRE(maybe_table2.ok());
    std::shared_ptr<arrow::Table> csv_table = *maybe_table2;
    REQUIRE(csv_table->num_rows() ==
            std::min(edge_info_csv->GetChunkSize(), table->num_rows()));
    REQUIRE(csv_table->num_columns() == table->num_columns());

    // Parquet option
    std::string edge_meta_file_parquet = test_data_dir +
                                         "/ldbc_sample/parquet/" +
                                         "person_knows_person.edge.yml";
    auto edge_meta_parquet = Yaml::LoadFile(edge_meta_file_parquet).value();
    auto edge_info_parquet = EdgeInfo::Load(edge_meta_parquet).value();
    auto optionsBuilderParquet = WriterOptions::ParquetOptionBuilder();
    optionsBuilderParquet.compression(arrow::Compression::type::UNCOMPRESSED);
    optionsBuilderParquet.enable_statistics(false);
    optionsBuilderParquet.enable_store_decimal_as_integer(true);
    optionsBuilderParquet.max_row_group_length(10);
    auto maybe_parquet_writer =
        EdgeChunkWriter::Make(edge_info_parquet, "/tmp/option/", adj_list_type,
                              optionsBuilderParquet.build());
    REQUIRE(!maybe_parquet_writer.has_error());
    auto parquet_writer = maybe_parquet_writer.value();
    REQUIRE(parquet_writer->SortAndWriteAdjListTable(table, 0, 0).ok());
    std::string parquet_file =
        "/tmp/option/edge/person_knows_person/ordered_by_source/adj_list/part0/"
        "chunk0";
    std::unique_ptr<parquet::arrow::FileReader> parquet_reader;
    auto st = graphar::util::OpenParquetArrowReader(
        parquet_file, arrow::default_memory_pool(), &parquet_reader);
    REQUIRE(st.ok());
    auto maybe_parquet_table = ReadParquetTable(parquet_reader.get());
    REQUIRE(maybe_parquet_table.ok());
    auto parquet_table = maybe_parquet_table.ValueOrDie();
    auto parquet_metadata = parquet_reader->parquet_reader()->metadata();
    auto row_group_meta = parquet_metadata->RowGroup(0);
    auto col_meta = row_group_meta->ColumnChunk(0);
    REQUIRE(col_meta->compression() == parquet::Compression::UNCOMPRESSED);
    REQUIRE(!col_meta->statistics());
    REQUIRE(parquet_table->num_rows() ==
            std::min(table->num_rows(), edge_info_parquet->GetChunkSize()));
    REQUIRE(parquet_metadata->num_row_groups() ==
            parquet_table->num_rows() / 10 + 1);
    REQUIRE(parquet_table->num_columns() ==
            static_cast<int>(table->num_columns()));

#ifdef ARROW_ORC
    // ORC option
    std::string edge_meta_file_orc =
        test_data_dir + "/ldbc_sample/orc/" + "person_knows_person.edge.yml";
    auto edge_meta_orc = Yaml::LoadFile(edge_meta_file_orc).value();
    auto edge_info_orc = EdgeInfo::Load(edge_meta_orc).value();
    auto optionsBuilderOrc = WriterOptions::ORCOptionBuilder();
    optionsBuilderOrc.compression(arrow::Compression::type::ZSTD);
    auto maybe_orc_writer =
        EdgeChunkWriter::Make(edge_info_orc, "/tmp/option/", adj_list_type,
                              optionsBuilderOrc.build());
    REQUIRE(!maybe_orc_writer.has_error());
    auto orc_writer = maybe_orc_writer.value();
    REQUIRE(orc_writer->SortAndWriteAdjListTable(table, 0, 0).ok());
    auto orc_fs = arrow::fs::FileSystemFromUriOrPath(
                      "/tmp/option/edge/person_knows_person/ordered_by_source/"
                      "adj_list/part0/chunk0")
                      .ValueOrDie();
    std::shared_ptr<arrow::io::RandomAccessFile> orc_input =
        orc_fs
            ->OpenInputFile(
                "/tmp/option/edge/person_knows_person/ordered_by_source/"
                "adj_list/part0/chunk0")
            .ValueOrDie();
    arrow::MemoryPool* pool = arrow::default_memory_pool();
    std::unique_ptr<arrow::adapters::orc::ORCFileReader> orc_reader =
        arrow::adapters::orc::ORCFileReader::Open(orc_input, pool).ValueOrDie();
    auto maybe_orc_table = orc_reader->Read();
    REQUIRE(maybe_orc_table.ok());
    std::shared_ptr<arrow::Table> orc_table = *maybe_orc_table;
    REQUIRE(orc_reader->GetCompression() == parquet::Compression::ZSTD);
    REQUIRE(orc_table->num_rows() == table->num_rows());
    REQUIRE(orc_table->num_columns() == table->num_columns());
#endif
  }
}
TEST_CASE("TestSortedEdgeOrderIsDeterministic") {
  const std::string prefix = "/tmp/sorted_edge_order/";
  std::filesystem::remove_all(prefix);
  const IdType vertex_num = 8, edge_num = 20000;
  auto adj_list_type =
      GENERATE(AdjListType::ordered_by_source, AdjListType::ordered_by_dest);
  CAPTURE(AdjListTypeToString(adj_list_type));
  auto property_group =
      CreatePropertyGroup({Property("row", int64())}, FileType::PARQUET);
  auto edge_info = CreateEdgeInfo(
      "person", "knows", "person", edge_num, vertex_num, vertex_num, true,
      {CreateAdjacentList(adj_list_type, FileType::PARQUET)}, {property_group},
      "edge/", InfoVersion::Parse("gar/v1").value());

  std::vector<std::array<int64_t, 3>> rows;
  for (int64_t row = 0; row < edge_num; ++row) {
    rows.push_back({row * 7919 % vertex_num, row * row % 5, row});
  }
  auto expected = rows;
  const bool by_source = adj_list_type == AdjListType::ordered_by_source;
  std::stable_sort(expected.begin(), expected.end(),
                   [by_source](const auto& a, const auto& b) {
                     return by_source
                                ? std::tie(a[0], a[1]) < std::tie(b[0], b[1])
                                : std::tie(a[1], a[0]) < std::tie(b[1], b[0]);
                   });

  SECTION("EdgeChunkWriter") {
    arrow::Int64Builder builders[3];
    for (const auto& row : rows) {
      for (int column = 0; column < 3; ++column) {
        REQUIRE(builders[column].Append(row[column]).ok());
      }
    }
    auto table = arrow::Table::Make(
        arrow::schema(
            {arrow::field(GeneralParams::kSrcIndexCol, arrow::int64()),
             arrow::field(GeneralParams::kDstIndexCol, arrow::int64()),
             arrow::field("row", arrow::int64())}),
        {builders[0].Finish().ValueOrDie(), builders[1].Finish().ValueOrDie(),
         builders[2].Finish().ValueOrDie()});
    table =
        arrow::ConcatenateTables({table->Slice(0, 7000), table->Slice(7000)})
            .ValueOrDie();
    auto writer =
        EdgeChunkWriter::Make(edge_info, prefix, adj_list_type).value();
    REQUIRE(writer->SortAndWriteAdjListTable(table, 0, 0).ok());
    REQUIRE(
        writer->SortAndWritePropertyTable(table, property_group, 0, 0).ok());
  }

  SECTION("EdgesBuilder") {
    auto builder = builder::EdgesBuilder::Make(edge_info, prefix, adj_list_type,
                                               vertex_num)
                       .value();
    for (const auto& row : rows) {
      builder::Edge edge(row[0], row[1]);
      edge.AddProperty("row", row[2]);
      REQUIRE(builder->AddEdge(edge).ok());
    }
    REQUIRE(builder->Dump().ok());
  }

  auto fs = FileSystemFromUriOrPath(prefix).value();
  auto adj_list =
      fs->ReadFileToTable(
            prefix + edge_info->GetAdjListFilePath(0, 0, adj_list_type).value(),
            FileType::PARQUET)
          .value();
  auto properties =
      fs->ReadFileToTable(prefix + edge_info
                                       ->GetPropertyFilePath(
                                           property_group, adj_list_type, 0, 0)
                                       .value(),
                          FileType::PARQUET)
          .value();
  REQUIRE(adj_list->num_rows() == edge_num);
  REQUIRE(properties->num_rows() == edge_num);
  auto values = [](const std::shared_ptr<arrow::Table>& table,
                   const std::string& name) {
    std::vector<int64_t> result;
    for (const auto& chunk : table->GetColumnByName(name)->chunks()) {
      auto array = std::static_pointer_cast<arrow::Int64Array>(chunk);
      for (int64_t i = 0; i < array->length(); ++i) {
        result.push_back(array->Value(i));
      }
    }
    return result;
  };
  auto sources = values(adj_list, GeneralParams::kSrcIndexCol);
  auto destinations = values(adj_list, GeneralParams::kDstIndexCol);
  auto row_ids = values(properties, "row");
  std::vector<std::array<int64_t, 3>> actual;
  for (int64_t i = 0; i < edge_num; ++i) {
    actual.push_back({sources[i], destinations[i], row_ids[i]});
  }
  const bool in_expected_order = actual == expected;
  REQUIRE(in_expected_order);
}

TEST_CASE("TestSortPropertiesWithOneEndpointColumn") {
  const std::string prefix = "/tmp/sorted_edge_one_endpoint/";
  std::filesystem::remove_all(prefix);
  auto property_group =
      CreatePropertyGroup({Property("row", int64())}, FileType::PARQUET);
  auto edge_info = CreateEdgeInfo(
      "person", "knows", "person", 8, 4, 4, true,
      {CreateAdjacentList(AdjListType::ordered_by_source, FileType::PARQUET)},
      {property_group}, "edge/", InfoVersion::Parse("gar/v1").value());
  arrow::Int64Builder source_builder, row_builder, expected_builder;
  REQUIRE(source_builder.AppendValues({2, 0, 2, 0}).ok());
  REQUIRE(row_builder.AppendValues({0, 1, 2, 3}).ok());
  REQUIRE(expected_builder.AppendValues({1, 3, 0, 2}).ok());
  auto table = arrow::Table::Make(
      arrow::schema({arrow::field(GeneralParams::kSrcIndexCol, arrow::int64()),
                     arrow::field("row", arrow::int64())}),
      {source_builder.Finish().ValueOrDie(),
       row_builder.Finish().ValueOrDie()});
  auto writer =
      EdgeChunkWriter::Make(edge_info, prefix, AdjListType::ordered_by_source)
          .value();
  REQUIRE(writer->SortAndWritePropertyTable(table, property_group, 0, 0).ok());

  auto path = edge_info->GetPropertyFilePath(
      property_group, AdjListType::ordered_by_source, 0, 0);
  auto written = FileSystemFromUriOrPath(prefix)
                     .value()
                     ->ReadFileToTable(prefix + path.value(), FileType::PARQUET)
                     .value();
  arrow::ChunkedArray expected(expected_builder.Finish().ValueOrDie());
  REQUIRE(written->GetColumnByName("row")->Equals(expected));
}

namespace {

struct TempDirGuard {
  std::string path;
  explicit TempDirGuard(std::string dir) : path(std::move(dir)) {
    std::filesystem::remove_all(path);
  }
  ~TempDirGuard() {
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
  }
};

std::vector<parquet::Encoding::type> DataPageEncodings(
    const parquet::ColumnChunkMetaData& col) {
  std::vector<parquet::Encoding::type> encodings;
  for (const auto& stat : col.encoding_stats()) {
    if ((stat.page_type == parquet::PageType::DATA_PAGE ||
         stat.page_type == parquet::PageType::DATA_PAGE_V2) &&
        stat.count > 0) {
      encodings.push_back(stat.encoding);
    }
  }
  return encodings;
}

void RequireColumnEncoding(const std::string& path,
                           const std::string& column_name,
                           bool expected_has_dict,
                           parquet::Encoding::type expected_encoding,
                           parquet::Compression::type expected_compression =
                               parquet::Compression::ZSTD) {
  std::unique_ptr<parquet::arrow::FileReader> reader;
  REQUIRE(
      util::OpenParquetArrowReader(path, arrow::default_memory_pool(), &reader)
          .ok());
  const auto metadata = reader->parquet_reader()->metadata();
  REQUIRE(metadata->num_row_groups() >= 1);
  const auto* schema = metadata->schema();
  int col_idx = -1;
  for (int i = 0; i < schema->num_columns(); ++i) {
    if (schema->Column(i)->name() == column_name) {
      col_idx = i;
      break;
    }
  }
  REQUIRE(col_idx != -1);
  const auto col_meta = metadata->RowGroup(0)->ColumnChunk(col_idx);
  REQUIRE(col_meta->compression() == expected_compression);
  REQUIRE(col_meta->has_dictionary_page() == expected_has_dict);
  REQUIRE(DataPageEncodings(*col_meta) ==
          std::vector<parquet::Encoding::type>{expected_encoding});
}

}  // namespace

TEST_CASE("TestParquetDefaultColumnEncodings") {
  const std::string base_prefix = "/tmp/test_parquet_default_encodings/";
  TempDirGuard cleanup(base_prefix);

  auto vertex_pg_mixed =
      CreatePropertyGroup({Property("id", int64(), /*is_primary=*/true),
                           Property("gender", string(), /*is_primary=*/false)},
                          FileType::PARQUET);
  auto vertex_pg_str_pk = CreatePropertyGroup(
      {Property("code", string(), /*is_primary=*/true)}, FileType::PARQUET);
  auto vertex_info =
      CreateVertexInfo("person", 100, {vertex_pg_mixed, vertex_pg_str_pk}, {},
                       "vertex/person/", InfoVersion::Parse("gar/v1").value());

  arrow::Int64Builder id_builder;
  arrow::StringBuilder gender_builder, code_builder;
  for (int64_t i = 0; i < 16; ++i) {
    REQUIRE(id_builder.Append(1000 + i * 7).ok());
    REQUIRE(gender_builder.Append(i % 2 == 0 ? "female" : "male").ok());
    REQUIRE(code_builder.Append("pk_" + std::to_string(i)).ok());
  }
  auto vertex_table = arrow::Table::Make(
      arrow::schema({arrow::field("id", arrow::int64()),
                     arrow::field("gender", arrow::utf8()),
                     arrow::field("code", arrow::utf8())}),
      {id_builder.Finish().ValueOrDie(), gender_builder.Finish().ValueOrDie(),
       code_builder.Finish().ValueOrDie()});

  auto edge_pg =
      CreatePropertyGroup({Property("edge_id", int64(), /*is_primary=*/true),
                           Property("tag", string(), /*is_primary=*/false)},
                          FileType::PARQUET);
  auto edge_info = CreateEdgeInfo(
      "person", "knows", "person", 100, 16, 16, true,
      {CreateAdjacentList(AdjListType::ordered_by_source, FileType::PARQUET)},
      {edge_pg}, "edge/person_knows_person/",
      InfoVersion::Parse("gar/v1").value());

  arrow::Int64Builder src_builder, dst_builder, edge_id_builder;
  arrow::StringBuilder tag_builder;
  for (int64_t i = 0; i < 16; ++i) {
    REQUIRE(src_builder.Append(i / 2).ok());
    REQUIRE(dst_builder.Append(i % 2 == 0 ? i / 2 : i / 2 + 8).ok());
    REQUIRE(edge_id_builder.Append(5000 + i).ok());
    REQUIRE(tag_builder.Append(i % 2 == 0 ? "friend" : "colleague").ok());
  }
  auto edge_table = arrow::Table::Make(
      arrow::schema({arrow::field(GeneralParams::kSrcIndexCol, arrow::int64()),
                     arrow::field(GeneralParams::kDstIndexCol, arrow::int64()),
                     arrow::field("edge_id", arrow::int64()),
                     arrow::field("tag", arrow::utf8())}),
      {src_builder.Finish().ValueOrDie(), dst_builder.Finish().ValueOrDie(),
       edge_id_builder.Finish().ValueOrDie(),
       tag_builder.Finish().ValueOrDie()});

  SECTION("Vertex default encodings and round-trip read") {
    const std::string prefix = base_prefix + "vertex_default/";
    auto writer = VertexPropertyWriter::Make(vertex_info, prefix).value();
    REQUIRE(writer->WriteTable(vertex_table, 0).ok());
    REQUIRE(writer->WriteVerticesNum(vertex_table->num_rows()).ok());

    const std::string mixed_path =
        prefix + vertex_info->GetFilePath(vertex_pg_mixed, 0).value();
    RequireColumnEncoding(mixed_path, GeneralParams::kVertexIndexCol, false,
                          parquet::Encoding::DELTA_BINARY_PACKED);
    RequireColumnEncoding(mixed_path, "id", false, parquet::Encoding::PLAIN);
    RequireColumnEncoding(mixed_path, "gender", true,
                          parquet::Encoding::RLE_DICTIONARY);

    const std::string str_pk_path =
        prefix + vertex_info->GetFilePath(vertex_pg_str_pk, 0).value();
    RequireColumnEncoding(str_pk_path, GeneralParams::kVertexIndexCol, false,
                          parquet::Encoding::DELTA_BINARY_PACKED);
    RequireColumnEncoding(str_pk_path, "code", false, parquet::Encoding::PLAIN);

    auto mixed_reader = VertexPropertyArrowChunkReader::Make(
                            vertex_info, vertex_pg_mixed, prefix)
                            .value();
    auto read_mixed = mixed_reader->GetChunk().value();
    REQUIRE(read_mixed->num_rows() == 16);
    auto vidx = std::static_pointer_cast<arrow::Int64Array>(
        read_mixed->GetColumnByName(GeneralParams::kVertexIndexCol)->chunk(0));
    auto ids = std::static_pointer_cast<arrow::Int64Array>(
        read_mixed->GetColumnByName("id")->chunk(0));
    auto genders = std::static_pointer_cast<arrow::LargeStringArray>(
        read_mixed->GetColumnByName("gender")->chunk(0));
    for (int64_t i = 0; i < 16; ++i) {
      REQUIRE(vidx->Value(i) == i);
      REQUIRE(ids->Value(i) == 1000 + i * 7);
      REQUIRE(genders->GetString(i) == (i % 2 == 0 ? "female" : "male"));
    }

    auto str_pk_reader = VertexPropertyArrowChunkReader::Make(
                             vertex_info, vertex_pg_str_pk, prefix)
                             .value();
    auto read_str_pk = str_pk_reader->GetChunk().value();
    auto codes = std::static_pointer_cast<arrow::LargeStringArray>(
        read_str_pk->GetColumnByName("code")->chunk(0));
    for (int64_t i = 0; i < 16; ++i) {
      REQUIRE(codes->GetString(i) == "pk_" + std::to_string(i));
    }
  }

  SECTION("Edge default encodings and round-trip read") {
    const std::string prefix = base_prefix + "edge_default/";
    auto writer =
        EdgeChunkWriter::Make(edge_info, prefix, AdjListType::ordered_by_source)
            .value();
    REQUIRE(writer->WriteVerticesNum(16).ok());
    REQUIRE(writer->SortAndWriteTable(edge_table, 0, 0).ok());
    REQUIRE(writer->WriteEdgesNum(0, edge_table->num_rows()).ok());

    const std::string offset_path =
        prefix +
        edge_info->GetAdjListOffsetFilePath(0, AdjListType::ordered_by_source)
            .value();
    RequireColumnEncoding(offset_path, GeneralParams::kOffsetCol, false,
                          parquet::Encoding::DELTA_BINARY_PACKED);

    const std::string adj_path =
        prefix +
        edge_info->GetAdjListFilePath(0, 0, AdjListType::ordered_by_source)
            .value();
    RequireColumnEncoding(adj_path, GeneralParams::kSrcIndexCol, false,
                          parquet::Encoding::DELTA_BINARY_PACKED);
    RequireColumnEncoding(adj_path, GeneralParams::kDstIndexCol, false,
                          parquet::Encoding::DELTA_BINARY_PACKED);

    const std::string prop_path =
        prefix +
        edge_info
            ->GetPropertyFilePath(edge_pg, AdjListType::ordered_by_source, 0, 0)
            .value();
    RequireColumnEncoding(prop_path, "edge_id", false,
                          parquet::Encoding::PLAIN);
    RequireColumnEncoding(prop_path, "tag", true,
                          parquet::Encoding::RLE_DICTIONARY);

    auto offset_reader = AdjListOffsetArrowChunkReader::Make(
                             edge_info, AdjListType::ordered_by_source, prefix)
                             .value();
    auto offsets = std::static_pointer_cast<arrow::Int64Array>(
        offset_reader->GetChunk().value());
    REQUIRE(offsets->length() == 17);
    REQUIRE(offsets->Value(0) == 0);
    REQUIRE(offsets->Value(8) == 16);
    REQUIRE(offsets->Value(16) == 16);

    auto adj_reader = AdjListArrowChunkReader::Make(
                          edge_info, AdjListType::ordered_by_source, prefix)
                          .value();
    auto read_adj = adj_reader->GetChunk().value();
    auto expected_adj = arrow::Table::Make(
        arrow::schema(
            {arrow::field(GeneralParams::kSrcIndexCol, arrow::int64(), false),
             arrow::field(GeneralParams::kDstIndexCol, arrow::int64(), false)}),
        {edge_table->GetColumnByName(GeneralParams::kSrcIndexCol),
         edge_table->GetColumnByName(GeneralParams::kDstIndexCol)});
    REQUIRE(read_adj->Equals(*expected_adj));

    auto prop_reader =
        AdjListPropertyArrowChunkReader::Make(
            edge_info, edge_pg, AdjListType::ordered_by_source, prefix)
            .value();
    auto read_prop = prop_reader->GetChunk().value();
    REQUIRE(read_prop->GetColumnByName("edge_id")->Equals(
        edge_table->GetColumnByName("edge_id")));
    auto read_tags = std::static_pointer_cast<arrow::LargeStringArray>(
        read_prop->GetColumnByName("tag")->chunk(0));
    REQUIRE(read_tags->length() == 16);
    for (int64_t i = 0; i < 16; ++i) {
      REQUIRE(read_tags->GetString(i) == (i % 2 == 0 ? "friend" : "colleague"));
    }
  }

  SECTION("Explicit column_encoding overrides defaults") {
    const std::string prefix = base_prefix + "column_encoding_override/";
    auto opts =
        WriterOptions::ParquetOptionBuilder()
            .compression(arrow::Compression::LZ4)
            .column_encoding(
                {{GeneralParams::kVertexIndexCol, parquet::Encoding::PLAIN},
                 {"id", parquet::Encoding::DELTA_BINARY_PACKED},
                 {GeneralParams::kSrcIndexCol, parquet::Encoding::PLAIN}})
            .build();

    auto v_writer =
        VertexPropertyWriter::Make(vertex_info, prefix, opts).value();
    REQUIRE(v_writer->WriteTable(vertex_table, 0).ok());
    const std::string mixed_path =
        prefix + vertex_info->GetFilePath(vertex_pg_mixed, 0).value();
    RequireColumnEncoding(mixed_path, GeneralParams::kVertexIndexCol, false,
                          parquet::Encoding::PLAIN, parquet::Compression::LZ4);
    RequireColumnEncoding(mixed_path, "id", false,
                          parquet::Encoding::DELTA_BINARY_PACKED,
                          parquet::Compression::LZ4);
    RequireColumnEncoding(mixed_path, "gender", true,
                          parquet::Encoding::RLE_DICTIONARY,
                          parquet::Compression::LZ4);

    auto e_writer = EdgeChunkWriter::Make(edge_info, prefix,
                                          AdjListType::ordered_by_source, opts)
                        .value();
    REQUIRE(e_writer->SortAndWriteTable(edge_table, 0, 0).ok());
    const std::string adj_path =
        prefix +
        edge_info->GetAdjListFilePath(0, 0, AdjListType::ordered_by_source)
            .value();
    RequireColumnEncoding(adj_path, GeneralParams::kSrcIndexCol, false,
                          parquet::Encoding::PLAIN, parquet::Compression::LZ4);
    RequireColumnEncoding(adj_path, GeneralParams::kDstIndexCol, false,
                          parquet::Encoding::DELTA_BINARY_PACKED,
                          parquet::Compression::LZ4);
    const std::string offset_path =
        prefix +
        edge_info->GetAdjListOffsetFilePath(0, AdjListType::ordered_by_source)
            .value();
    RequireColumnEncoding(offset_path, GeneralParams::kOffsetCol, false,
                          parquet::Encoding::DELTA_BINARY_PACKED,
                          parquet::Compression::LZ4);
  }

  SECTION("Explicit enable_dictionary overrides defaults") {
    const std::string prefix_off = base_prefix + "dict_off/";
    auto opts_off =
        WriterOptions::ParquetOptionBuilder().enable_dictionary(false).build();
    auto v_writer_off =
        VertexPropertyWriter::Make(vertex_info, prefix_off, opts_off).value();
    REQUIRE(v_writer_off->WriteTable(vertex_table, 0).ok());
    const std::string mixed_off =
        prefix_off + vertex_info->GetFilePath(vertex_pg_mixed, 0).value();
    RequireColumnEncoding(mixed_off, GeneralParams::kVertexIndexCol, false,
                          parquet::Encoding::DELTA_BINARY_PACKED);
    RequireColumnEncoding(mixed_off, "id", false, parquet::Encoding::PLAIN);
    RequireColumnEncoding(mixed_off, "gender", false, parquet::Encoding::PLAIN);

    const std::string prefix_on = base_prefix + "dict_on/";
    auto opts_on =
        WriterOptions::ParquetOptionBuilder().enable_dictionary(true).build();
    auto v_writer_on =
        VertexPropertyWriter::Make(vertex_info, prefix_on, opts_on).value();
    REQUIRE(v_writer_on->WriteTable(vertex_table, 0).ok());
    const std::string mixed_on =
        prefix_on + vertex_info->GetFilePath(vertex_pg_mixed, 0).value();
    RequireColumnEncoding(mixed_on, GeneralParams::kVertexIndexCol, true,
                          parquet::Encoding::RLE_DICTIONARY);
    RequireColumnEncoding(mixed_on, "id", true,
                          parquet::Encoding::RLE_DICTIONARY);
    RequireColumnEncoding(mixed_on, "gender", true,
                          parquet::Encoding::RLE_DICTIONARY);
  }
}

TEST_CASE("TestEdgeIndexColumnsAreRequired") {
  const std::string prefix = "/tmp/edge_required_columns/";
  TempDirGuard cleanup(prefix);

  auto property_group =
      CreatePropertyGroup({Property("note", string())}, FileType::PARQUET);
  auto edge_info = CreateEdgeInfo(
      "person", "knows", "person", 2, 4, 4, true,
      {CreateAdjacentList(AdjListType::ordered_by_source, FileType::PARQUET)},
      {property_group}, "edge/", InfoVersion::Parse("gar/v1").value());

  auto assert_required_parquet_columns =
      [](const std::string& file_path,
         const std::vector<std::string>& expected_names) {
        std::unique_ptr<parquet::arrow::FileReader> reader;
        REQUIRE(graphar::util::OpenParquetArrowReader(
                    file_path, arrow::default_memory_pool(), &reader)
                    .ok());
        const auto* pq_schema = reader->parquet_reader()->metadata()->schema();
        REQUIRE(pq_schema->num_columns() ==
                static_cast<int>(expected_names.size()));
        for (int i = 0; i < pq_schema->num_columns(); ++i) {
          const auto* col = pq_schema->Column(i);
          REQUIRE(col->name() == expected_names[i]);
          REQUIRE(col->schema_node()->is_required());
          REQUIRE(col->max_definition_level() == 0);
        }
        auto table = ReadParquetTable(reader.get()).ValueOrDie();
        REQUIRE(table->num_columns() ==
                static_cast<int>(expected_names.size()));
        for (int i = 0; i < table->num_columns(); ++i) {
          REQUIRE(table->schema()->field(i)->name() == expected_names[i]);
          REQUIRE_FALSE(table->schema()->field(i)->nullable());
          REQUIRE(table->schema()->field(i)->type()->id() ==
                  arrow::Type::INT64);
        }
        return table;
      };

  SECTION("SortAndWriteTable normalizes nullable input columns") {
    arrow::Int64Builder src_builder, dst_builder;
    arrow::StringBuilder note_builder;
    REQUIRE(src_builder.AppendValues({2, 0, 1}).ok());
    REQUIRE(dst_builder.AppendValues({3, 1, 2}).ok());
    REQUIRE(note_builder.Append("a").ok());
    REQUIRE(note_builder.AppendNull().ok());
    REQUIRE(note_builder.Append("c").ok());
    // Default Arrow fields are nullable=true.
    auto table = arrow::Table::Make(
        arrow::schema(
            {arrow::field(GeneralParams::kSrcIndexCol, arrow::int64()),
             arrow::field(GeneralParams::kDstIndexCol, arrow::int64()),
             arrow::field("note", arrow::utf8())}),
        {src_builder.Finish().ValueOrDie(), dst_builder.Finish().ValueOrDie(),
         note_builder.Finish().ValueOrDie()});

    auto writer =
        EdgeChunkWriter::Make(edge_info, prefix, AdjListType::ordered_by_source)
            .value();
    REQUIRE(writer->WriteVerticesNum(4).ok());
    REQUIRE(writer->WriteEdgesNum(0, table->num_rows()).ok());
    REQUIRE(writer->SortAndWriteTable(table, 0, 0).ok());

    auto offset_path =
        prefix +
        edge_info->GetAdjListOffsetFilePath(0, AdjListType::ordered_by_source)
            .value();
    assert_required_parquet_columns(offset_path, {GeneralParams::kOffsetCol});

    for (IdType chunk = 0; chunk < 2; ++chunk) {
      auto adj_path = prefix + edge_info
                                   ->GetAdjListFilePath(
                                       0, chunk, AdjListType::ordered_by_source)
                                   .value();
      assert_required_parquet_columns(
          adj_path, {GeneralParams::kSrcIndexCol, GeneralParams::kDstIndexCol});
    }

    // Property columns keep their nullability and values.
    auto prop_path =
        prefix + edge_info
                     ->GetPropertyFilePath(property_group,
                                           AdjListType::ordered_by_source, 0, 0)
                     .value();
    std::unique_ptr<parquet::arrow::FileReader> prop_reader;
    REQUIRE(graphar::util::OpenParquetArrowReader(
                prop_path, arrow::default_memory_pool(), &prop_reader)
                .ok());
    REQUIRE(prop_reader->parquet_reader()
                ->metadata()
                ->schema()
                ->Column(0)
                ->schema_node()
                ->is_optional());

    // Readers still read required offset and adj list columns.
    auto offset_reader = AdjListOffsetArrowChunkReader::Make(
                             edge_info, AdjListType::ordered_by_source, prefix)
                             .value();
    auto offsets = std::static_pointer_cast<arrow::Int64Array>(
        offset_reader->GetChunk().value());
    REQUIRE(offsets->length() == 5);
    REQUIRE(offsets->Value(0) == 0);
    REQUIRE(offsets->Value(1) == 1);
    REQUIRE(offsets->Value(2) == 2);
    REQUIRE(offsets->Value(3) == 3);
    REQUIRE(offsets->Value(4) == 3);

    auto adj_reader = AdjListArrowChunkReader::Make(
                          edge_info, AdjListType::ordered_by_source, prefix)
                          .value();
    auto neighbors = adj_reader->GetNeighbors({0, 1, 2, 3}).value();
    REQUIRE(neighbors == std::vector<std::vector<IdType>>{{1}, {2}, {3}, {}});
  }

  SECTION("Direct WriteOffsetChunk and WriteAdjListChunk with sliced bitmap") {
    // Slicing past a leading null leaves a non-null validity bitmap with
    // null_count() == 0; writing as non-nullable must still succeed.
    arrow::Int64Builder src_builder, dst_builder, offset_builder;
    REQUIRE(src_builder.AppendNull().ok());
    REQUIRE(src_builder.AppendValues({0, 1}).ok());
    REQUIRE(dst_builder.AppendNull().ok());
    REQUIRE(dst_builder.AppendValues({2, 3}).ok());
    REQUIRE(offset_builder.AppendNull().ok());
    REQUIRE(offset_builder.AppendValues({0, 1, 2, 2, 2}).ok());
    auto src_arr = src_builder.Finish().ValueOrDie()->Slice(1);
    auto dst_arr = dst_builder.Finish().ValueOrDie()->Slice(1);
    auto offset_arr = offset_builder.Finish().ValueOrDie()->Slice(1);
    REQUIRE(src_arr->null_count() == 0);
    REQUIRE(src_arr->null_bitmap() != nullptr);

    auto adj_table = arrow::Table::Make(
        arrow::schema(
            {arrow::field(GeneralParams::kSrcIndexCol, arrow::int64()),
             arrow::field(GeneralParams::kDstIndexCol, arrow::int64())}),
        {src_arr, dst_arr});
    auto offset_table = arrow::Table::Make(
        arrow::schema(
            {arrow::field(GeneralParams::kOffsetCol, arrow::int64())}),
        {offset_arr});

    auto writer =
        EdgeChunkWriter::Make(edge_info, prefix, AdjListType::ordered_by_source)
            .value();
    REQUIRE(writer->WriteOffsetChunk(offset_table, 0).ok());
    REQUIRE(writer->WriteAdjListChunk(adj_table, 0, 0).ok());

    auto offset_path =
        prefix +
        edge_info->GetAdjListOffsetFilePath(0, AdjListType::ordered_by_source)
            .value();
    auto read_offset = assert_required_parquet_columns(
        offset_path, {GeneralParams::kOffsetCol});
    REQUIRE(read_offset->num_rows() == 5);
    auto read_offset_arr = std::static_pointer_cast<arrow::Int64Array>(
        read_offset->column(0)->chunk(0));
    REQUIRE(read_offset_arr->Value(0) == 0);
    REQUIRE(read_offset_arr->Value(1) == 1);
    REQUIRE(read_offset_arr->Value(2) == 2);
    REQUIRE(read_offset_arr->Value(4) == 2);

    auto adj_path =
        prefix +
        edge_info->GetAdjListFilePath(0, 0, AdjListType::ordered_by_source)
            .value();
    auto read_adj = assert_required_parquet_columns(
        adj_path, {GeneralParams::kSrcIndexCol, GeneralParams::kDstIndexCol});
    REQUIRE(read_adj->num_rows() == 2);
    auto read_src_arr = std::static_pointer_cast<arrow::Int64Array>(
        read_adj->column(0)->chunk(0));
    auto read_dst_arr = std::static_pointer_cast<arrow::Int64Array>(
        read_adj->column(1)->chunk(0));
    REQUIRE(read_src_arr->Value(0) == 0);
    REQUIRE(read_src_arr->Value(1) == 1);
    REQUIRE(read_dst_arr->Value(0) == 2);
    REQUIRE(read_dst_arr->Value(1) == 3);
  }

  SECTION("Reject nulls in offset, src, and dst columns") {
    auto validate_level =
        GENERATE(ValidateLevel::no_validate, ValidateLevel::strong_validate);
    CAPTURE(validate_level);

    auto writer =
        EdgeChunkWriter::Make(edge_info, prefix, AdjListType::ordered_by_source,
                              validate_level)
            .value();

    // Null in _graphArOffset
    arrow::Int64Builder bad_offset_builder;
    REQUIRE(bad_offset_builder.Append(0).ok());
    REQUIRE(bad_offset_builder.AppendNull().ok());
    auto bad_offset_table = arrow::Table::Make(
        arrow::schema(
            {arrow::field(GeneralParams::kOffsetCol, arrow::int64())}),
        {bad_offset_builder.Finish().ValueOrDie()});
    REQUIRE(writer->WriteOffsetChunk(bad_offset_table, 0).IsInvalid());
    auto offset_path =
        prefix +
        edge_info->GetAdjListOffsetFilePath(0, AdjListType::ordered_by_source)
            .value();
    REQUIRE_FALSE(std::filesystem::exists(offset_path));

    // Null in _graphArSrcIndex
    arrow::Int64Builder bad_src_builder, good_dst_builder;
    REQUIRE(bad_src_builder.Append(0).ok());
    REQUIRE(bad_src_builder.AppendNull().ok());
    REQUIRE(good_dst_builder.AppendValues({1, 2}).ok());
    auto bad_src_table = arrow::Table::Make(
        arrow::schema(
            {arrow::field(GeneralParams::kSrcIndexCol, arrow::int64()),
             arrow::field(GeneralParams::kDstIndexCol, arrow::int64())}),
        {bad_src_builder.Finish().ValueOrDie(),
         good_dst_builder.Finish().ValueOrDie()});
    REQUIRE(writer->WriteAdjListChunk(bad_src_table, 0, 0).IsInvalid());
    REQUIRE(writer->SortAndWriteAdjListTable(bad_src_table, 0, 0).IsInvalid());
    REQUIRE_FALSE(std::filesystem::exists(offset_path));

    // Null in _graphArDstIndex (single chunk and second chunk of a table)
    arrow::Int64Builder good_src_builder, bad_dst_builder;
    arrow::StringBuilder note_builder;
    REQUIRE(good_src_builder.AppendValues({0, 1, 2}).ok());
    REQUIRE(bad_dst_builder.AppendValues({1, 2}).ok());
    REQUIRE(bad_dst_builder.AppendNull().ok());
    REQUIRE(note_builder.AppendValues({"a", "b", "c"}).ok());
    auto bad_dst_table = arrow::Table::Make(
        arrow::schema(
            {arrow::field(GeneralParams::kSrcIndexCol, arrow::int64()),
             arrow::field(GeneralParams::kDstIndexCol, arrow::int64()),
             arrow::field("note", arrow::utf8())}),
        {good_src_builder.Finish().ValueOrDie(),
         bad_dst_builder.Finish().ValueOrDie(),
         note_builder.Finish().ValueOrDie()});
    REQUIRE(writer->WriteAdjListChunk(bad_dst_table->Slice(1, 2), 0, 0)
                .IsInvalid());
    REQUIRE(writer->WriteAdjListTable(bad_dst_table, 0, 0).IsInvalid());
    REQUIRE(writer->WriteTable(bad_dst_table, 0, 0).IsInvalid());
    REQUIRE(writer->SortAndWriteAdjListTable(bad_dst_table, 0, 0).IsInvalid());
    REQUIRE(writer->SortAndWriteTable(bad_dst_table, 0, 0).IsInvalid());
    auto adj_path =
        prefix +
        edge_info->GetAdjListFilePath(0, 0, AdjListType::ordered_by_source)
            .value();
    auto prop_path =
        prefix + edge_info
                     ->GetPropertyFilePath(property_group,
                                           AdjListType::ordered_by_source, 0, 0)
                     .value();
    REQUIRE_FALSE(std::filesystem::exists(adj_path));
    REQUIRE_FALSE(std::filesystem::exists(prop_path));
    REQUIRE_FALSE(std::filesystem::exists(offset_path));
  }
}

}  // namespace graphar
