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

#include <time.h>
#include <any>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <sstream>
#include <string>
#include <unordered_map>

#include "arrow/api.h"
#include "arrow/csv/api.h"
#include "arrow/filesystem/api.h"
#include "arrow/io/api.h"
#include "arrow/stl.h"
#include "arrow/util/uri.h"
#include "graphar/util.h"
#include "parquet/arrow/reader.h"
#include "parquet/arrow/writer.h"

#include "./util.h"
#include "graphar/api/high_level_writer.h"

#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

namespace graphar {
TEST_CASE_METHOD(GlobalFixture, "Test_vertices_builder") {
  std::cout << "Test vertex builder" << std::endl;

  // construct vertex builder
  std::string vertex_meta_file =
      test_data_dir + "/ldbc_sample/parquet/" + "person.vertex.yml";
  auto vertex_meta = Yaml::LoadFile(vertex_meta_file).value();
  auto vertex_info = VertexInfo::Load(vertex_meta).value();
  IdType start_index = 0;
  auto maybe_builder =
      builder::VerticesBuilder::Make(vertex_info, "/tmp/", start_index);
  REQUIRE(!maybe_builder.has_error());
  auto builder = maybe_builder.value();

  // get & set writer options
  WriterOptions::ParquetOptionBuilder parquetOptionBuilder;
  parquetOptionBuilder.compression(arrow::Compression::LZ4);
  builder->SetWriterOptions(parquetOptionBuilder.build());
  REQUIRE(builder->GetWriterOptions() != nullptr);

  // get & set validate level
  REQUIRE(builder->GetValidateLevel() == ValidateLevel::no_validate);
  builder->SetValidateLevel(ValidateLevel::strong_validate);
  REQUIRE(builder->GetValidateLevel() == ValidateLevel::strong_validate);

  // vertex id and payload state are tracked independently
  builder::Vertex empty_vertex;
  REQUIRE_FALSE(empty_vertex.HasId());
  REQUIRE(empty_vertex.Empty());
  REQUIRE_THROWS_AS(empty_vertex.GetId(), std::bad_optional_access);
  empty_vertex.SetId(42);
  REQUIRE(empty_vertex.HasId());
  REQUIRE(empty_vertex.GetId() == 42);
  REQUIRE(empty_vertex.Empty());
  empty_vertex.AddProperty("id", int64_t{42});
  REQUIRE_FALSE(empty_vertex.Empty());

  // check different validate levels
  builder::Vertex v;
  v.AddProperty("id", "id_of_string");
  REQUIRE(builder->AddVertex(v, 0, ValidateLevel::no_validate).ok());
  REQUIRE(builder->AddVertex(v, 0, ValidateLevel::weak_validate).ok());
  auto st = builder->AddVertex(v, -2, ValidateLevel::weak_validate);
  REQUIRE(
      builder->AddVertex(v, -2, ValidateLevel::weak_validate).IsIndexError());
  REQUIRE(
      builder->AddVertex(v, 0, ValidateLevel::strong_validate).IsTypeError());
  v.AddProperty("invalid_name", "invalid_value");
  REQUIRE(builder->AddVertex(v, 0).IsKeyError());

  // clear vertices
  builder->Clear();
  REQUIRE(builder->GetNum() == 0);

  builder::Vertex indexed_vertex(7);
  REQUIRE(indexed_vertex.HasId());
  REQUIRE(indexed_vertex.GetId() == 7);
  REQUIRE(indexed_vertex.Empty());

  SECTION("nonzero start vertex index") {
    const IdType nonzero_start_index = vertex_info->GetChunkSize();
    auto nonzero_builder =
        builder::VerticesBuilder::Make(vertex_info, "/tmp/nonzero/",
                                       nonzero_start_index)
            .value();
    nonzero_builder->SetValidateLevel(ValidateLevel::weak_validate);

    builder::Vertex auto_indexed_vertex;
    auto_indexed_vertex.AddProperty("id", int64_t{10});
    REQUIRE(nonzero_builder->AddVertex(auto_indexed_vertex).ok());
    REQUIRE(auto_indexed_vertex.GetId() == nonzero_start_index);

    builder::Vertex explicitly_indexed_vertex;
    explicitly_indexed_vertex.AddProperty("id", int64_t{11});
    REQUIRE(nonzero_builder
                ->AddVertex(explicitly_indexed_vertex, nonzero_start_index + 1)
                .ok());
    REQUIRE(explicitly_indexed_vertex.GetId() == nonzero_start_index + 1);
    REQUIRE(nonzero_builder->Dump().ok());

    auto nonzero_chunk =
        "/tmp/nonzero/vertex/person/id/chunk" +
        std::to_string(nonzero_start_index / vertex_info->GetChunkSize());
    std::unique_ptr<parquet::arrow::FileReader> nonzero_reader;
    REQUIRE(graphar::util::OpenParquetArrowReader(
                nonzero_chunk, arrow::default_memory_pool(), &nonzero_reader)
                .ok());
    auto maybe_nonzero_table = ReadParquetTable(nonzero_reader.get());
    REQUIRE(maybe_nonzero_table.ok());
    auto nonzero_table = maybe_nonzero_table.ValueOrDie();
    REQUIRE(nonzero_table->num_rows() == 2);
    auto vertex_index_array = std::static_pointer_cast<arrow::Int64Array>(
        nonzero_table->GetColumnByName("_graphArVertexIndex")->chunk(0));
    REQUIRE(vertex_index_array->Value(0) == nonzero_start_index);
    REQUIRE(vertex_index_array->Value(1) == nonzero_start_index + 1);

    auto no_validate_builder =
        builder::VerticesBuilder::Make(vertex_info, "/tmp/nonzero-no-validate/",
                                       nonzero_start_index)
            .value();
    builder::Vertex below_start_vertex;
    below_start_vertex.AddProperty("id", int64_t{9});
    REQUIRE(
        no_validate_builder->AddVertex(below_start_vertex, 5).IsIndexError());
    REQUIRE_FALSE(below_start_vertex.HasId());
    REQUIRE(no_validate_builder->GetNum() == 0);

    auto unaligned_builder = builder::VerticesBuilder::Make(
                                 vertex_info, "/tmp/unaligned-no-validate/",
                                 nonzero_start_index + 50)
                                 .value();
    builder::Vertex unaligned_vertex;
    unaligned_vertex.AddProperty("id", int64_t{10});
    REQUIRE(unaligned_builder->AddVertex(unaligned_vertex).IsIndexError());
    REQUIRE_FALSE(unaligned_vertex.HasId());
    REQUIRE(unaligned_builder->GetNum() == 0);

    auto negative_start_builder =
        builder::VerticesBuilder::Make(
            vertex_info, "/tmp/negative-no-validate/", -nonzero_start_index)
            .value();
    builder::Vertex negative_start_vertex;
    negative_start_vertex.AddProperty("id", int64_t{10});
    REQUIRE(negative_start_builder->AddVertex(negative_start_vertex)
                .IsIndexError());
    REQUIRE_FALSE(negative_start_vertex.HasId());
    REQUIRE(negative_start_builder->GetNum() == 0);
  }

  // add vertices
  std::ifstream fp(test_data_dir + "/ldbc_sample/person_0_0.csv");
  std::string line;
  getline(fp, line);
  int m = 4;
  std::vector<std::string> names;
  std::istringstream readstr(line);
  for (int i = 0; i < m; i++) {
    std::string name;
    getline(readstr, name, '|');
    names.push_back(name);
  }

  int lines = 0;
  while (getline(fp, line)) {
    lines++;
    std::string val;
    std::istringstream readstr(line);
    builder::Vertex v;
    for (int i = 0; i < m; i++) {
      getline(readstr, val, '|');
      if (i == 0) {
        int64_t x = 0;
        for (size_t j = 0; j < val.length(); j++) {
          x = x * 10 + val[j] - '0';
        }
        v.AddProperty(names[i], x);
      } else {
        v.AddProperty(names[i], val);
      }
    }
    REQUIRE(builder->AddVertex(v).ok());
  }

  // check the number of vertices in builder
  REQUIRE(builder->GetNum() == lines);

  // add property column
  std::vector<std::any> int_values(builder->GetNum());
  std::vector<std::any> string_values(builder->GetNum());
  for (IdType i = 0; i < builder->GetNum(); i++) {
    int_values[i] = i + 10;
    string_values[i] = std::to_string(i);
  }

  REQUIRE(builder->AddPropertyColumn("id", int_values).ok());
  REQUIRE(builder->AddPropertyColumn("firstName", string_values).ok());

  int_values.push_back(100);
  string_values.push_back("test");

  REQUIRE(builder->AddPropertyColumn("id", int_values).IsInvalid());
  REQUIRE(builder->AddPropertyColumn("firstName", string_values).IsInvalid());

  // dump to files
  REQUIRE(builder->Dump().ok());

  // can not add new vertices after dumping
  REQUIRE(builder->AddVertex(v).IsInvalid());

  // check the number of vertices dumped
  auto fs = arrow::fs::FileSystemFromUriOrPath(test_data_dir).ValueOrDie();
  auto input =
      fs->OpenInputStream("/tmp/vertex/person/vertex_count").ValueOrDie();
  auto num = input->Read(sizeof(IdType)).ValueOrDie();
  const IdType* ptr = reinterpret_cast<const IdType*>(num->data());
  REQUIRE((*ptr) == start_index + builder->GetNum());
  // check parquet file compression
  auto parquet_file = "/tmp/vertex/person/id/chunk0";
  std::unique_ptr<parquet::arrow::FileReader> parquet_reader;
  REQUIRE(graphar::util::OpenParquetArrowReader(
              parquet_file, arrow::default_memory_pool(), &parquet_reader)
              .ok());
  auto maybe_parquet_table = ReadParquetTable(parquet_reader.get());
  REQUIRE(maybe_parquet_table.ok());
  auto parquet_table = maybe_parquet_table.ValueOrDie();
  auto parquet_metadata = parquet_reader->parquet_reader()->metadata();
  auto row_group_meta = parquet_metadata->RowGroup(0);
  auto col_meta = row_group_meta->ColumnChunk(0);
  REQUIRE(col_meta->compression() == parquet::Compression::LZ4);

  // check that properties were added correctly
  auto name_file = "/tmp/vertex/person/firstName_lastName_gender/chunk0";

  std::unique_ptr<parquet::arrow::FileReader> name_reader;

  REQUIRE(graphar::util::OpenParquetArrowReader(
              name_file, arrow::default_memory_pool(), &name_reader)
              .ok());

  auto id_col = parquet_table->GetColumnByName("id");

  auto maybe_name_table = ReadParquetTable(name_reader.get());
  REQUIRE(maybe_name_table.ok());
  auto name_table = maybe_name_table.ValueOrDie();
  auto name_col = name_table->GetColumnByName("firstName");

  REQUIRE(name_col != nullptr);
  REQUIRE(id_col != nullptr);

  REQUIRE(id_col->type()->id() == arrow::Type::INT64);
  auto id_array = std::static_pointer_cast<arrow::Int64Array>(id_col->chunk(0));
  auto name_array =
      std::static_pointer_cast<arrow::StringArray>(name_col->chunk(0));

  for (IdType i = 0; i < id_array->length(); i++) {
    REQUIRE(id_array->Value(i) == i + 10);
  }
  for (IdType i = 0; i < name_array->length(); i++) {
    REQUIRE(name_array->GetString(i) == std::to_string(i));
  }
}

TEST_CASE_METHOD(GlobalFixture, "test_vertices_builder_out_of_order_property") {
  std::cout << "Test vertices builder out-of-order property column"
            << std::endl;

  std::string vertex_meta_file =
      test_data_dir + "/ldbc_sample/parquet/person.vertex.yml";
  auto vertex_meta = Yaml::LoadFile(vertex_meta_file).value();
  auto vertex_info = VertexInfo::Load(vertex_meta).value();

  auto maybe_builder =
      builder::VerticesBuilder::Make(vertex_info, "/tmp/out-of-order/", 0);
  REQUIRE(!maybe_builder.has_error());
  auto builder = maybe_builder.value();

  // insert vertex with id 1 first, then vertex with id 0 (out of order)
  builder::Vertex v1;
  REQUIRE(builder->AddVertex(v1, 1).ok());
  builder::Vertex v0;
  REQUIRE(builder->AddVertex(v0, 0).ok());

  // batch-add a numeric property (reusing the int64 "id" column as a stand-in
  // for "score") in insertion order: values[0] -> first inserted vertex (id 1),
  // values[1] -> second inserted vertex (id 0).
  std::vector<std::any> values = {int64_t{101}, int64_t{100}};
  REQUIRE(builder->AddPropertyColumn("id", values).ok());

  REQUIRE(builder->Dump().ok());

  // read back the dumped "id" property chunk
  auto parquet_file = "/tmp/out-of-order/vertex/person/id/chunk0";
  std::unique_ptr<parquet::arrow::FileReader> reader;
  REQUIRE(graphar::util::OpenParquetArrowReader(
              parquet_file, arrow::default_memory_pool(), &reader)
              .ok());
  auto maybe_table = ReadParquetTable(reader.get());
  REQUIRE(maybe_table.ok());
  auto table = maybe_table.ValueOrDie();

  auto index_col = table->GetColumnByName("_graphArVertexIndex");
  REQUIRE(index_col != nullptr);
  auto index_array =
      std::static_pointer_cast<arrow::Int64Array>(index_col->chunk(0));
  REQUIRE(index_array->length() == 2);
  REQUIRE(index_array->Value(0) == 0);
  REQUIRE(index_array->Value(1) == 1);

  auto id_col = table->GetColumnByName("id");
  REQUIRE(id_col != nullptr);
  auto id_array = std::static_pointer_cast<arrow::Int64Array>(id_col->chunk(0));
  REQUIRE(id_array->length() == 2);
  // the property must follow the vertex id, not the out-of-order insertion:
  // id 0 -> 100, id 1 -> 101
  REQUIRE(id_array->Value(0) == 100);
  REQUIRE(id_array->Value(1) == 101);
}

TEST_CASE_METHOD(GlobalFixture, "test_edges_builder") {
  std::cout << "Test edge builder" << std::endl;
  // construct edge builder
  std::string edge_meta_file =
      test_data_dir + "/ldbc_sample/parquet/" + "person_knows_person.edge.yml";
  auto edge_meta = Yaml::LoadFile(edge_meta_file).value();
  auto edge_info = EdgeInfo::Load(edge_meta).value();
  auto vertices_num = 903;
  auto maybe_builder = builder::EdgesBuilder::Make(
      edge_info, "/tmp/", AdjListType::ordered_by_dest, vertices_num);
  REQUIRE(!maybe_builder.has_error());
  auto builder = maybe_builder.value();

  // get & set writer options
  WriterOptions::ParquetOptionBuilder parquetOptionBuilder;
  parquetOptionBuilder.compression(arrow::Compression::LZ4);
  builder->SetWriterOptions(parquetOptionBuilder.build());
  REQUIRE(builder->GetWriterOptions() != nullptr);

  // get & set validate level
  REQUIRE(builder->GetValidateLevel() == ValidateLevel::no_validate);
  builder->SetValidateLevel(ValidateLevel::strong_validate);
  REQUIRE(builder->GetValidateLevel() == ValidateLevel::strong_validate);

  // check different validate levels
  builder::Edge e(0, 1);
  e.AddProperty("creationDate", 2020);
  REQUIRE(builder->AddEdge(e, ValidateLevel::no_validate).ok());
  REQUIRE(builder->AddEdge(e, ValidateLevel::weak_validate).ok());
  REQUIRE(builder->AddEdge(e, ValidateLevel::strong_validate).IsTypeError());
  e.AddProperty("invalid_name", "invalid_value");
  REQUIRE(builder->AddEdge(e).IsKeyError());

  // clear edges
  builder->Clear();
  REQUIRE(builder->GetNum() == 0);

  // add edges
  std::ifstream fp(test_data_dir + "/ldbc_sample/person_knows_person_0_0.csv");
  std::string line;
  getline(fp, line);
  std::vector<std::string> names;
  std::istringstream readstr(line);
  std::map<std::string, int64_t> mapping;
  int64_t cnt = 0, lines = 0;

  while (getline(fp, line)) {
    lines++;
    std::string val;
    std::istringstream readstr(line);
    int64_t s = 0, d = 0;
    for (int i = 0; i < 3; i++) {
      getline(readstr, val, '|');
      if (i == 0) {
        if (mapping.find(val) == mapping.end()) {
          mapping[val] = cnt++;
        }
        s = mapping[val];
      } else if (i == 1) {
        if (mapping.find(val) == mapping.end()) {
          mapping[val] = cnt++;
        }
        d = mapping[val];
      } else {
        builder::Edge e(s, d);
        e.AddProperty("creationDate", val);
        REQUIRE(builder->AddEdge(e).ok());
      }
    }
  }

  // check the number of edges in builder
  REQUIRE(builder->GetNum() == lines);

  // add property column via vector
  std::vector<std::any> string_values(builder->GetNum(),
                                      std::string("test_edge"));

  REQUIRE(builder->AddPropertyColumn("creationDate", string_values).ok());

  string_values.push_back(std::string("test"));

  REQUIRE(
      builder->AddPropertyColumn("creationDate", string_values).IsInvalid());

  // add property column via (src, dst) map
  {
    // build a new builder for map-based test
    auto maybe_builder2 = builder::EdgesBuilder::Make(
        edge_info, "/tmp/", AdjListType::ordered_by_dest, vertices_num);
    REQUIRE(!maybe_builder2.has_error());
    auto builder2 = maybe_builder2.value();

    // add a few edges manually
    REQUIRE(builder2->AddEdge(builder::Edge(0, 1)).ok());
    REQUIRE(builder2->AddEdge(builder::Edge(0, 2)).ok());
    REQUIRE(builder2->AddEdge(builder::Edge(1, 3)).ok());
    REQUIRE(builder2->AddEdge(builder::Edge(2, 4)).ok());

    // build map: (src, dst) -> value
    std::unordered_map<std::pair<IdType, IdType>, std::any, builder::PairIdHash>
        value_map;
    value_map[{0, 1}] = std::string("edge_0_1");
    value_map[{0, 2}] = std::string("edge_0_2");
    value_map[{1, 3}] = std::string("edge_1_3");
    // deliberately omit (2, 4) to test null handling

    REQUIRE(builder2->AddPropertyColumn("creationDate", value_map).ok());
    REQUIRE(builder2->Dump().ok());

    // the offset chunk has one row per vertex + 1, also the last one
    for (auto [chunk, rows] : {std::pair{0, 101}, std::pair{9, 4}}) {
      std::unique_ptr<parquet::arrow::FileReader> offset_reader;
      REQUIRE(graphar::util::OpenParquetArrowReader(
                  "/tmp/edge/person_knows_person/ordered_by_dest/offset/chunk" +
                      std::to_string(chunk),
                  arrow::default_memory_pool(), &offset_reader)
                  .ok());
      auto offset_table = ReadParquetTable(offset_reader.get()).ValueOrDie();
      REQUIRE(offset_table->num_rows() == rows);
    }

    // verify: read back and check
    auto parquet_file =
        "/tmp/edge/person_knows_person/ordered_by_dest/creationDate/part0/"
        "chunk0";
    std::unique_ptr<parquet::arrow::FileReader> reader;
    REQUIRE(graphar::util::OpenParquetArrowReader(
                parquet_file, arrow::default_memory_pool(), &reader)
                .ok());
    auto maybe_table = ReadParquetTable(reader.get());
    REQUIRE(maybe_table.ok());
    auto table = maybe_table.ValueOrDie();
    auto col = table->GetColumnByName("creationDate");
    REQUIRE(col != nullptr);
    auto arr = std::static_pointer_cast<arrow::StringArray>(col->chunk(0));
    REQUIRE(arr->length() == 4);

    // Check that the mapped edges have the correct values
    bool found_0_1 = false, found_0_2 = false, found_1_3 = false;
    for (int i = 0; i < arr->length(); i++) {
      if (arr->IsValid(i)) {
        std::string val = arr->GetString(i);
        if (val == "edge_0_1")
          found_0_1 = true;
        if (val == "edge_0_2")
          found_0_2 = true;
        if (val == "edge_1_3")
          found_1_3 = true;
      }
    }
    REQUIRE(found_0_1);
    REQUIRE(found_0_2);
    REQUIRE(found_1_3);
  }

  // dump to files
  REQUIRE(builder->Dump().ok());

  // can not add new edges after dumping
  REQUIRE(builder->AddEdge(e).IsInvalid());

  // check the number of vertices dumped
  auto fs = arrow::fs::FileSystemFromUriOrPath(test_data_dir).ValueOrDie();
  auto input =
      fs->OpenInputStream(
            "/tmp/edge/person_knows_person/ordered_by_dest/vertex_count")
          .ValueOrDie();
  auto num = input->Read(sizeof(IdType)).ValueOrDie();
  const IdType* ptr = reinterpret_cast<const IdType*>(num->data());
  REQUIRE((*ptr) == vertices_num);

  // check parquet file compression
  auto parquet_file =
      "/tmp/edge/person_knows_person/ordered_by_dest/creationDate/part0/chunk0";
  std::unique_ptr<parquet::arrow::FileReader> parquet_reader;
  REQUIRE(graphar::util::OpenParquetArrowReader(
              parquet_file, arrow::default_memory_pool(), &parquet_reader)
              .ok());
  auto maybe_parquet_table = ReadParquetTable(parquet_reader.get());
  REQUIRE(maybe_parquet_table.ok());
  auto parquet_table = maybe_parquet_table.ValueOrDie();
  auto parquet_metadata = parquet_reader->parquet_reader()->metadata();
  auto row_group_meta = parquet_metadata->RowGroup(0);
  auto col_meta = row_group_meta->ColumnChunk(0);
  REQUIRE(col_meta->compression() == parquet::Compression::LZ4);
  // check that properties were added correctly

  auto date_col = parquet_table->GetColumnByName("creationDate");

  REQUIRE(date_col != nullptr);

  auto string_array =
      std::static_pointer_cast<arrow::StringArray>(date_col->chunk(0));

  for (IdType i = 0; i < string_array->length(); i++) {
    REQUIRE(string_array->GetString(i) == "test_edge");
  }
}

TEST_CASE("TestEdgesBuilderVertexIdRange") {
  auto adj_list_type = GENERATE(
      AdjListType::ordered_by_source, AdjListType::ordered_by_dest,
      AdjListType::unordered_by_source, AdjListType::unordered_by_dest);
  CAPTURE(AdjListTypeToString(adj_list_type));
  const bool by_source = adj_list_type == AdjListType::ordered_by_source ||
                         adj_list_type == AdjListType::unordered_by_source;
  auto edge_info = CreateEdgeInfo(
      "person", "knows", "person", 1024, 100, 100, true,
      {CreateAdjacentList(adj_list_type, FileType::PARQUET)},
      {CreatePropertyGroup({Property("row", int64())}, FileType::PARQUET)},
      "edge/", InfoVersion::Parse("gar/v1").value());
  // id is on the partitioned side; the other side is out of range on purpose,
  // as it must not be checked
  auto make_edge = [by_source](IdType id) {
    return by_source ? builder::Edge(id, 5000) : builder::Edge(5000, id);
  };
  auto builder = builder::EdgesBuilder::Make(
                     edge_info, "/tmp/edges_builder_vertex_id_range/",
                     adj_list_type, 903, ValidateLevel::strong_validate)
                     .value();

  REQUIRE(builder->AddEdge(make_edge(0)).ok());
  REQUIRE(builder->AddEdge(make_edge(902)).ok());
  REQUIRE(builder->AddEdge(make_edge(903)).IsIndexError());
  REQUIRE(builder->AddEdge(make_edge(-1)).IsIndexError());
  REQUIRE(builder->GetNum() == 2);
  REQUIRE(builder->Dump().ok());

  builder->Clear();
  builder->SetValidateLevel(ValidateLevel::weak_validate);
  REQUIRE(builder->AddEdge(make_edge(903)).ok());
  REQUIRE(builder->AddEdge(make_edge(-1)).ok());
  builder->SetValidateLevel(ValidateLevel::no_validate);
  REQUIRE(builder->AddEdge(make_edge(903)).ok());
  REQUIRE(builder->AddEdge(make_edge(903), ValidateLevel::strong_validate)
              .IsIndexError());

  // Dump() still checks an edge that was added with a weaker level
  builder->Clear();
  builder->SetValidateLevel(ValidateLevel::strong_validate);
  REQUIRE(builder->AddEdge(make_edge(903), ValidateLevel::no_validate).ok());
  REQUIRE(builder->Dump().IsIndexError());
}

TEST_CASE("TestEdgesBuilderDumpFailure") {
  auto adj_list_type = GENERATE(
      AdjListType::ordered_by_source, AdjListType::ordered_by_dest,
      AdjListType::unordered_by_source, AdjListType::unordered_by_dest);
  CAPTURE(AdjListTypeToString(adj_list_type));
  const std::string prefix = "/tmp/edges_builder_dump_failure/";
  std::filesystem::remove_all(prefix);
  auto edge_info =
      CreateEdgeInfo("person", "knows", "person", 1024, 100, 100, true,
                     {CreateAdjacentList(adj_list_type, FileType::PARQUET)}, {},
                     "edge/", InfoVersion::Parse("gar/v1").value());
  auto builder =
      builder::EdgesBuilder::Make(edge_info, prefix, adj_list_type, 903,
                                  ValidateLevel::strong_validate)
          .value();
  REQUIRE(builder->AddEdge(builder::Edge(0, 0)).ok());

  SECTION("a bad id is found before any file is written") {
    REQUIRE(
        builder->AddEdge(builder::Edge(903, 903), ValidateLevel::no_validate)
            .ok());
    REQUIRE(builder->Dump().IsIndexError());
    REQUIRE(!std::filesystem::exists(
        prefix + edge_info->GetVerticesNumFilePath(adj_list_type).value()));
  }

  SECTION("a failed write can be retried") {
    REQUIRE(builder->AddEdge(builder::Edge(902, 902)).ok());
    // a directory in place of the last chunk makes writing it fail
    auto last_chunk =
        prefix + edge_info->GetAdjListFilePath(9, 0, adj_list_type).value();
    std::filesystem::create_directories(last_chunk);
    REQUIRE(!builder->Dump().ok());
    std::filesystem::remove_all(last_chunk);
    REQUIRE(builder->Dump().ok());

    std::ifstream file(
        prefix + edge_info->GetEdgesNumFilePath(0, adj_list_type).value(),
        std::ios::binary);
    int64_t edge_num = -1;
    file.read(reinterpret_cast<char*>(&edge_num), sizeof(edge_num));
    REQUIRE(edge_num == 1);
  }
}

}  // namespace graphar
