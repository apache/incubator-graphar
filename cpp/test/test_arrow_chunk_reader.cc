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

#include <cstdlib>
#include <filesystem>
#include <fstream>

#include "arrow/api.h"

#include <catch2/catch_test_macros.hpp>
#include "./util.h"
#include "graphar/api/arrow_reader.h"
#include "graphar/reader_util.h"
#include "parquet/arrow/writer.h"

namespace graphar {

TEST_CASE_METHOD(GlobalFixture, "ArrowChunkReader") {
  // read file and construct graph info
  std::string path =
      test_data_dir + "/ldbc_sample/parquet/ldbc_sample.graph.yml";
  std::string src_type = "person", edge_type = "knows", dst_type = "person";
  std::string vertex_property_name = "id";
  std::vector<std::string> vertex_property_names = {"firstName", "gender"};
  std::string edge_property_name = "creationDate";
  auto maybe_graph_info = GraphInfo::Load(path);
  REQUIRE(maybe_graph_info.status().ok());
  auto graph_info = maybe_graph_info.value();
  auto vertex_info = graph_info->GetVertexInfo(src_type);
  REQUIRE(vertex_info != nullptr);
  auto v_pg = vertex_info->GetPropertyGroup(vertex_property_name);
  REQUIRE(v_pg != nullptr);
  auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
  REQUIRE(edge_info != nullptr);
  auto e_pg = edge_info->GetPropertyGroup(edge_property_name);
  REQUIRE(e_pg != nullptr);

  SECTION("VertexPropertyArrowChunkReader through propertyGroup") {
    auto maybe_reader =
        VertexPropertyArrowChunkReader::Make(graph_info, src_type, v_pg);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    REQUIRE(reader->GetChunkNum() == 10);

    SECTION("Basics") {
      auto result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 100);
      std::cout << table->num_columns() << std::endl;
      std::cout << v_pg->GetProperties().size() << std::endl;
      REQUIRE(table->num_columns() ==
              static_cast<int>(v_pg->GetProperties().size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);

      // seek
      REQUIRE(reader->seek(100).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() ==
              static_cast<int>(v_pg->GetProperties().size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(reader->next_chunk().ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() ==
              static_cast<int>(v_pg->GetProperties().size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(reader->seek(900).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 3);
      REQUIRE(table->num_columns() ==
              static_cast<int>(v_pg->GetProperties().size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(reader->GetChunkNum() == 10);
      REQUIRE(reader->next_chunk().IsIndexError());

      REQUIRE(reader->seek(1024).IsIndexError());
    }

    SECTION("GetChunkV2") {
      auto result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 100);
      std::cout << table->num_columns() << std::endl;
      std::cout << v_pg->GetProperties().size() << std::endl;
      REQUIRE(table->num_columns() ==
              static_cast<int>(v_pg->GetProperties().size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);

      // seek
      REQUIRE(reader->seek(100).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() ==
              static_cast<int>(v_pg->GetProperties().size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(reader->next_chunk().ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() ==
              static_cast<int>(v_pg->GetProperties().size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(reader->seek(900).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 3);
      REQUIRE(table->num_columns() ==
              static_cast<int>(v_pg->GetProperties().size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(reader->GetChunkNum() == 10);
      REQUIRE(reader->next_chunk().IsIndexError());

      REQUIRE(reader->seek(1024).IsIndexError());
    }
    SECTION("Auto select GetChunkVersion") {
      auto v_pg_name = vertex_info->GetPropertyGroup("firstName");
      auto maybe_reader_auto_select =
          VertexPropertyArrowChunkReader::Make(graph_info, src_type, v_pg_name);
      REQUIRE(maybe_reader_auto_select.status().ok());
      auto reader_auto_select = maybe_reader_auto_select.value();
      // VERSION V2
      auto result = reader_auto_select->GetChunk();
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() ==
              static_cast<int>(v_pg_name->GetProperties().size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      // VERSION V1
      auto filter = graphar::_Equal(graphar::_Property("gender"),
                                    graphar::_Literal("female"));
      reader_auto_select->Filter(filter);
      reader_auto_select->next_chunk();
      result = reader_auto_select->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 48);
      REQUIRE(table->num_columns() ==
              static_cast<int>(v_pg_name->GetProperties().size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
    }

    SECTION("CastDataType") {
      std::string prefix = test_data_dir + "/modern_graph/";
      std::string vertex_info_path = prefix + "person.vertex.yml";
      std::cout << "Vertex info path: " << vertex_info_path << std::endl;
      auto fs = FileSystemFromUriOrPath(prefix).value();
      auto yaml_content =
          fs->ReadFileToValue<std::string>(vertex_info_path).value();
      std::cout << yaml_content << std::endl;
      auto maybe_vertex_info = VertexInfo::Load(yaml_content);
      REQUIRE(maybe_vertex_info.status().ok());
      auto vertex_info = maybe_vertex_info.value();
      std::cout << vertex_info->Dump().value() << std::endl;
      auto pg = vertex_info->GetPropertyGroup("id");
      REQUIRE(pg != nullptr);
      REQUIRE(pg->GetProperties().size() == 1);
      auto origin_property = pg->GetProperties()[0];
      REQUIRE(origin_property.type->Equals(int64()));

      // change to int32_t
      Property new_property("id", int32(), origin_property.is_primary,
                            origin_property.is_nullable);
      auto new_pg = CreatePropertyGroup({new_property}, pg->GetFileType(),
                                        pg->GetPrefix());
      auto maybe_reader =
          VertexPropertyArrowChunkReader::Make(vertex_info, new_pg, prefix);
      REQUIRE(maybe_reader.status().ok());
      auto reader = maybe_reader.value();
      auto result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->schema()->GetFieldByName("id")->type()->id() ==
              arrow::Type::INT32);
    }

    SECTION("CastDataType with column not in schema") {
      std::string prefix = test_data_dir + "/modern_graph/";
      auto fs = FileSystemFromUriOrPath(prefix).value();
      auto yaml_content =
          fs->ReadFileToValue<std::string>(prefix + "person.vertex.yml")
              .value();
      auto vertex_info = VertexInfo::Load(yaml_content).value();
      auto pg = vertex_info->GetPropertyGroup("name");
      REQUIRE(pg != nullptr);

      // the chunk file also contains "age", which is not in the schema
      // GraphAr string maps to arrow large_utf8
      Property new_property("name", string());
      auto new_pg = CreatePropertyGroup({new_property}, pg->GetFileType(),
                                        pg->GetPrefix());
      auto maybe_reader =
          VertexPropertyArrowChunkReader::Make(vertex_info, new_pg, prefix);
      REQUIRE(maybe_reader.status().ok());
      auto result = maybe_reader.value()->GetChunk(GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->schema()->GetFieldByName("name")->type()->id() ==
              arrow::Type::LARGE_STRING);
      REQUIRE(table->schema()->GetFieldByName("age") != nullptr);
    }

    SECTION("CastDataType with uncastable column") {
      std::string prefix = test_data_dir + "/modern_graph/";
      auto fs = FileSystemFromUriOrPath(prefix).value();
      auto yaml_content =
          fs->ReadFileToValue<std::string>(prefix + "person.vertex.yml")
              .value();
      auto vertex_info = VertexInfo::Load(yaml_content).value();
      auto pg = vertex_info->GetPropertyGroup("name");
      REQUIRE(pg != nullptr);

      // string can not be cast to list<string>
      Property new_property("name", string(), false, true, Cardinality::LIST);
      Property age_property("age", int64());
      auto new_pg = CreatePropertyGroup({new_property, age_property},
                                        pg->GetFileType(), pg->GetPrefix());
      auto maybe_reader =
          VertexPropertyArrowChunkReader::Make(vertex_info, new_pg, prefix);
      REQUIRE(maybe_reader.status().ok());
      auto result = maybe_reader.value()->GetChunk(GetChunkVersion::V1);
      REQUIRE(result.has_error());
      REQUIRE(result.status().IsTypeError());
    }

    SECTION("PropertyPushDown") {
      std::string filter_property = "gender";
      auto filter_pg = graph_info->GetVertexInfo(src_type)->GetPropertyGroup(
          filter_property);
      auto filter = _Equal(_Property(filter_property), _Literal("female"));
      std::vector<std::string> expected_cols;
      expected_cols.push_back("firstName");
      expected_cols.push_back("lastName");
      // print reader result
      auto walkReader =
          [&](std::shared_ptr<VertexPropertyArrowChunkReader>& reader) {
            int idx = 0, sum = 0;
            std::shared_ptr<arrow::Table> table;

            do {
              auto result = reader->GetChunk(graphar::GetChunkVersion::V1);
              REQUIRE(!result.has_error());
              table = result.value();
              std::cout << "Chunk: " << idx << ",\tNums: " << table->num_rows()
                        << '\n';
              idx++;
              sum += table->num_rows();
            } while (!reader->next_chunk().IsIndexError());
            REQUIRE(idx == reader->GetChunkNum());
            REQUIRE(table->num_columns() ==
                    static_cast<int>(expected_cols.size()));

            std::cout << "Total Nums: " << sum << "/"
                      << reader->GetChunkNum() * vertex_info->GetChunkSize()
                      << '\n';
            std::cout << "Column Nums: " << table->num_columns() << "\n";
            std::cout << "Column Names: ";
            for (int i = 0; i < table->num_columns(); i++) {
              REQUIRE(table->ColumnNames()[i] == expected_cols[i]);
              std::cout << "`" << table->ColumnNames()[i] << "` ";
            }
            std::cout << "\n\n";
          };

      SECTION("pushdown by helper function") {
        std::cout << "Vertex property pushdown by helper function:\n";
        // construct push down options
        util::FilterOptions options;
        options.filter = filter;
        options.columns = expected_cols;
        auto pg = graph_info->GetVertexInfo(src_type)->GetPropertyGroup(
            filter_property);
        auto maybe_reader = VertexPropertyArrowChunkReader::Make(
            graph_info, src_type, pg, options);
        REQUIRE(maybe_reader.status().ok());
        walkReader(maybe_reader.value());
      }

      SECTION("pushdown by function Filter() & Select()") {
        std::cout << "Vertex property pushdown by Filter() & Select():\n";
        auto pg = graph_info->GetVertexInfo(src_type)->GetPropertyGroup(
            filter_property);
        auto maybe_reader =
            VertexPropertyArrowChunkReader::Make(graph_info, src_type, pg);
        REQUIRE(maybe_reader.status().ok());
        auto reader = maybe_reader.value();
        reader->Filter(filter);
        reader->Select(expected_cols);
        walkReader(reader);
      }

      SECTION("pushdown property that don't exist") {
        std::cout << "Vertex property pushdown property that don't exist:\n";
        auto filter = _Equal(_Property("id"), _Literal(933));
        util::FilterOptions options;
        options.filter = filter;
        options.columns = expected_cols;
        auto maybe_reader = VertexPropertyArrowChunkReader::Make(
            graph_info, src_type, filter_pg, options);
        REQUIRE(maybe_reader.status().ok());
        auto reader = maybe_reader.value();
        auto result = reader->GetChunk(graphar::GetChunkVersion::V1);
        REQUIRE(result.error().IsInvalid());
        std::cerr << result.error().message() << std::endl;
      }

      SECTION("pushdown column that don't exist") {
        std::cout << "Vertex property pushdown column that don't exist:\n";
        auto filter = _Literal(true);
        std::vector<std::string> expected_cols_2;
        expected_cols_2.push_back("id");
        util::FilterOptions options;
        options.filter = filter;
        options.columns = expected_cols_2;
        auto maybe_reader = VertexPropertyArrowChunkReader::Make(
            graph_info, src_type, filter_pg, options);
        REQUIRE(maybe_reader.status().ok());
        auto reader = maybe_reader.value();
        auto result = reader->GetChunk(graphar::GetChunkVersion::V1);
        REQUIRE(result.error().IsInvalid());
        std::cerr << result.error().message() << std::endl;
      }
    }

    SECTION("Make from graph info and property group") {
      auto maybe_reader =
          VertexPropertyArrowChunkReader::Make(graph_info, src_type, v_pg);
      REQUIRE(maybe_reader.status().ok());
      auto reader = maybe_reader.value();
      REQUIRE(reader->GetChunkNum() == 10);
    }

    SECTION("Make from vertex info and property group") {
      auto maybe_reader = VertexPropertyArrowChunkReader::Make(
          vertex_info, v_pg, graph_info->GetPrefix());
      REQUIRE(maybe_reader.status().ok());
      auto reader = maybe_reader.value();
      REQUIRE(reader->GetChunkNum() == 10);
    }
  }

  SECTION("VertexPropertyArrowChunkReader through propertyNames") {
    auto maybe_reader = VertexPropertyArrowChunkReader::Make(
        graph_info, src_type, vertex_property_names, SelectType::PROPERTIES);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    REQUIRE(reader->GetChunkNum() == 10);

    SECTION("Basics") {
      auto result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 100);
      std::cout << table->num_columns() << std::endl;
      std::cout << vertex_property_names.size() << std::endl;
      REQUIRE(table->num_columns() ==
              static_cast<int>(vertex_property_names.size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      for (auto pn : vertex_property_names) {
        REQUIRE(table->GetColumnByName(pn) != nullptr);
      }
      // seek
      REQUIRE(reader->seek(100).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() ==
              static_cast<int>(vertex_property_names.size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      for (auto pn : vertex_property_names) {
        REQUIRE(table->GetColumnByName(pn) != nullptr);
      }
      REQUIRE(reader->next_chunk().ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() ==
              static_cast<int>(vertex_property_names.size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      for (auto pn : vertex_property_names) {
        REQUIRE(table->GetColumnByName(pn) != nullptr);
      }
      REQUIRE(reader->seek(900).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 3);
      REQUIRE(table->num_columns() ==
              static_cast<int>(vertex_property_names.size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      for (auto pn : vertex_property_names) {
        REQUIRE(table->GetColumnByName(pn) != nullptr);
      }
      REQUIRE(reader->GetChunkNum() == 10);
      REQUIRE(reader->next_chunk().IsIndexError());

      REQUIRE(reader->seek(1024).IsIndexError());
    }
    SECTION("VertexPropertyArrowChunkReader through propertyNames V2") {
      auto result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 100);
      std::cout << table->num_columns() << std::endl;
      std::cout << vertex_property_names.size() << std::endl;
      REQUIRE(table->num_columns() ==
              static_cast<int>(vertex_property_names.size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      for (auto pn : vertex_property_names) {
        REQUIRE(table->GetColumnByName(pn) != nullptr);
      }
      // seek
      REQUIRE(reader->seek(100).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() ==
              static_cast<int>(vertex_property_names.size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      for (auto pn : vertex_property_names) {
        REQUIRE(table->GetColumnByName(pn) != nullptr);
      }
      REQUIRE(reader->next_chunk().ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() ==
              static_cast<int>(vertex_property_names.size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      for (auto pn : vertex_property_names) {
        REQUIRE(table->GetColumnByName(pn) != nullptr);
      }
      REQUIRE(reader->seek(900).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 3);
      REQUIRE(table->num_columns() ==
              static_cast<int>(vertex_property_names.size()) + 1);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      for (auto pn : vertex_property_names) {
        REQUIRE(table->GetColumnByName(pn) != nullptr);
      }
      REQUIRE(reader->GetChunkNum() == 10);
      REQUIRE(reader->next_chunk().IsIndexError());

      REQUIRE(reader->seek(1024).IsIndexError());
    }
    SECTION("VertexPropertyArrowChunkReader through One propertyName") {
      std::string vertex_property_name = "firstName";
      auto maybe_reader = VertexPropertyArrowChunkReader::Make(
          graph_info, src_type, vertex_property_name);
      REQUIRE(maybe_reader.status().ok());
      auto reader = maybe_reader.value();
      REQUIRE(reader->GetChunkNum() == 10);

      auto result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 100);
      std::cout << table->num_columns() << std::endl;
      REQUIRE(table->num_columns() == 2);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(table->GetColumnByName(vertex_property_name) != nullptr);

      // seek
      REQUIRE(reader->seek(100).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() == 2);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(table->GetColumnByName(vertex_property_name) != nullptr);
      REQUIRE(reader->next_chunk().ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() == 2);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(table->GetColumnByName(vertex_property_name) != nullptr);
      REQUIRE(reader->seek(900).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 3);
      REQUIRE(table->num_columns() == 2);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(table->GetColumnByName(vertex_property_name) != nullptr);
      REQUIRE(reader->GetChunkNum() == 10);
      REQUIRE(reader->next_chunk().IsIndexError());

      REQUIRE(reader->seek(1024).IsIndexError());
    }
    SECTION("VertexPropertyArrowChunkReader through One propertyName (V2)") {
      std::string vertex_property_name = "firstName";
      auto maybe_reader = VertexPropertyArrowChunkReader::Make(
          graph_info, src_type, vertex_property_name);
      REQUIRE(maybe_reader.status().ok());
      auto reader = maybe_reader.value();
      REQUIRE(reader->GetChunkNum() == 10);

      auto result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 100);
      std::cout << table->num_columns() << std::endl;
      REQUIRE(table->num_columns() == 2);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(table->GetColumnByName(vertex_property_name) != nullptr);

      // seek
      REQUIRE(reader->seek(100).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() == 2);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(table->GetColumnByName(vertex_property_name) != nullptr);
      REQUIRE(reader->next_chunk().ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->num_columns() == 2);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(table->GetColumnByName(vertex_property_name) != nullptr);
      REQUIRE(reader->seek(900).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 3);
      REQUIRE(table->num_columns() == 2);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(table->GetColumnByName(vertex_property_name) != nullptr);
      REQUIRE(reader->GetChunkNum() == 10);
      REQUIRE(reader->next_chunk().IsIndexError());

      REQUIRE(reader->seek(1024).IsIndexError());
    }
    SECTION("properties don't in this same propertyGroup") {
      std::cout << "properties don't in this same propertyGroup:\n";

      std::vector<std::string> select_col = {"id", "gender"};
      auto maybe_reader = VertexPropertyArrowChunkReader::Make(
          graph_info, src_type, select_col, SelectType::PROPERTIES);
      REQUIRE(maybe_reader.error().IsInvalid());
      std::cerr << maybe_reader.error().message() << std::endl;
    }

    SECTION("PropertyPushDown") {
      std::string filter_property = "gender";
      auto filter = _Equal(_Property(filter_property), _Literal("female"));
      std::vector<std::string> expected_cols;
      expected_cols.push_back("firstName");
      expected_cols.push_back("lastName");

      SECTION("pushdown column not all in select columns (V1)") {
        std::vector<std::string> select_col = {"firstName"};
        std::cout << "pushdown column not all in select columns:\n";
        std::vector<std::string> expected_cols = {"firstName", "gender"};
        util::FilterOptions options;
        options.columns = expected_cols;
        auto maybe_reader = VertexPropertyArrowChunkReader::Make(
            graph_info, src_type, select_col, SelectType::PROPERTIES, options);
        REQUIRE(maybe_reader.status().ok());
        auto reader = maybe_reader.value();
        auto result = reader->GetChunk(graphar::GetChunkVersion::V1);
        REQUIRE(result.error().IsInvalid());
        std::cerr << result.error().message() << std::endl;
      }

      SECTION("pushdown column not in select columns (V2)") {
        std::vector<std::string> select_col = {"lastName", "gender"};
        std::cout << "pushdown column not in select columns:\n";
        std::vector<std::string> expected_cols = {"firstName"};
        util::FilterOptions options;
        options.columns = expected_cols;
        auto maybe_reader = VertexPropertyArrowChunkReader::Make(
            graph_info, src_type, select_col, SelectType::PROPERTIES, options);
        REQUIRE(maybe_reader.status().ok());
        auto reader = maybe_reader.value();
        auto result = reader->GetChunk(graphar::GetChunkVersion::V2);
        REQUIRE(result.error().IsInvalid());
        std::cerr << result.error().message() << std::endl;
      }
    }
  }

  SECTION("AdjListArrowChunkReader") {
    auto maybe_reader =
        AdjListArrowChunkReader::Make(graph_info, src_type, edge_type, dst_type,
                                      AdjListType::ordered_by_source);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    SECTION("Basics") {
      auto result = reader->GetChunk();
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 667);

      // seek
      REQUIRE(reader->seek(100).ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 567);
      REQUIRE(reader->GetRowNumOfChunk() == 667);
      REQUIRE(reader->next_chunk().ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 644);
      REQUIRE(reader->seek(1024).IsIndexError());

      // seek src & dst
      REQUIRE(reader->seek_src(100).ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 644);
      REQUIRE(!reader->seek_dst(100).ok());

      REQUIRE(reader->seek_src(900).ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 4);

      REQUIRE(reader->next_chunk().IsIndexError());
    }

    SECTION("Make from edge info") {
      auto maybe_reader = AdjListArrowChunkReader::Make(
          edge_info, AdjListType::ordered_by_source, graph_info->GetPrefix());
      REQUIRE(maybe_reader.status().ok());
    }

    SECTION("set start vertex chunk index by seek_chunk_index") {
      auto maybe_reader = AdjListArrowChunkReader::Make(
          graph_info, src_type, edge_type, dst_type,
          AdjListType::ordered_by_source);
      auto reader = maybe_reader.value();
      // check reader start from vertex chunk 0
      auto result = reader->GetChunk();
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 667);
      // set start vertex chunk index to 1
      reader->seek_chunk_index(1);
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 644);
    }
  }

  SECTION("AdjListPropertyArrowChunkReader") {
    auto maybe_reader = AdjListPropertyArrowChunkReader::Make(
        graph_info, src_type, edge_type, dst_type, edge_property_name,
        AdjListType::ordered_by_source);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();

    SECTION("Basics") {
      auto result = reader->GetChunk();
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 667);

      // seek
      REQUIRE(reader->seek(100).ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 567);
      REQUIRE(reader->next_chunk().ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 644);
      REQUIRE(reader->seek(1024).IsIndexError());

      // seek src & dst
      REQUIRE(reader->seek_src(100).ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 644);
      REQUIRE(!reader->seek_dst(100).ok());

      REQUIRE(reader->seek_src(900).ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 4);

      REQUIRE(reader->next_chunk().IsIndexError());
    }

    SECTION("PropertyPushDown") {
      // construct pushdown options
      auto expr1 = _LessThan(_Literal("2012-06-02T04:30:44.526+0000"),
                             _Property(edge_property_name));
      auto expr2 =
          _Equal(_Property(edge_property_name), _Property(edge_property_name));
      auto filter = _And(expr1, expr2);

      std::vector<std::string> expected_cols;
      expected_cols.push_back("creationDate");

      util::FilterOptions options;
      options.filter = filter;
      options.columns = expected_cols;

      // print reader result
      auto walkReader =
          [&](std::shared_ptr<AdjListPropertyArrowChunkReader>& reader) {
            int idx = 0, sum = 0;
            std::shared_ptr<arrow::Table> table;

            do {
              auto result = reader->GetChunk();
              REQUIRE(!result.has_error());
              table = result.value();
              std::cout << "Chunk: " << idx << ",\tNums: " << table->num_rows()
                        << "/" << edge_info->GetChunkSize() << '\n';
              idx++;
              sum += table->num_rows();
            } while (!reader->next_chunk().IsIndexError());
            REQUIRE(table->num_columns() ==
                    static_cast<int>(expected_cols.size()));

            std::cout << "Total Nums: " << sum << "/"
                      << idx * edge_info->GetChunkSize() << '\n';
            std::cout << "Column Nums: " << table->num_columns() << "\n";
            std::cout << "Column Names: ";
            for (int i = 0; i < table->num_columns(); i++) {
              REQUIRE(table->ColumnNames()[i] == expected_cols[i]);
              std::cout << "`" << table->ColumnNames()[i] << "` ";
            }
            std::cout << "\n\n";
          };

      SECTION("pushdown by helper function") {
        std::cout << "Adj list property pushdown by helper function: \n";
        auto maybe_reader = AdjListPropertyArrowChunkReader::Make(
            graph_info, src_type, edge_type, dst_type, edge_property_name,
            AdjListType::ordered_by_source, options);
        REQUIRE(maybe_reader.status().ok());
        auto reader = maybe_reader.value();
        walkReader(reader);
      }

      SECTION("pushdown by function Filter() & Select()") {
        std::cout << "Adj list property pushdown by Filter() & Select():"
                  << std::endl;
        auto maybe_reader = AdjListPropertyArrowChunkReader::Make(
            graph_info, src_type, edge_type, dst_type, edge_property_name,
            AdjListType::ordered_by_source);
        REQUIRE(maybe_reader.status().ok());
        auto reader = maybe_reader.value();
        reader->Filter(filter);
        reader->Select(expected_cols);
        walkReader(reader);
      }
    }

    SECTION("set start vertex chunk index by seek_chunk_index") {
      auto maybe_reader = AdjListPropertyArrowChunkReader::Make(
          graph_info, src_type, edge_type, dst_type, edge_property_name,
          AdjListType::ordered_by_source);
      REQUIRE(maybe_reader.status().ok());
      auto reader = maybe_reader.value();
      // check reader start from vertex chunk 0
      auto result = reader->GetChunk();
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 667);
      // set start vertex chunk index to 1
      reader->seek_chunk_index(1);
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 644);
    }
  }

  SECTION("AdjListOffsetArrowChunkReader") {
    auto maybe_reader = AdjListOffsetArrowChunkReader::Make(
        graph_info, src_type, edge_type, dst_type,
        AdjListType::ordered_by_source);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    auto result = reader->GetChunk();
    REQUIRE(!result.has_error());
    auto array = result.value();
    REQUIRE(array->length() == 101);
    REQUIRE(reader->next_chunk().ok());
    result = reader->GetChunk();
    REQUIRE(!result.has_error());
    array = result.value();
    REQUIRE(array->length() == 101);

    // seek
    REQUIRE(reader->seek(900).ok());
    result = reader->GetChunk();
    REQUIRE(!result.has_error());
    array = result.value();
    REQUIRE(array->length() == 4);
    REQUIRE(reader->next_chunk().IsIndexError());
    REQUIRE(reader->seek(1024).IsIndexError());
  }
}

TEST_CASE_METHOD(GlobalFixture, "MultiRowGroupOffsetTest") {
  // copy the sample graph and rewrite the offset files of the edges with
  // small row groups, so that the offset column is read as several chunks
  namespace fs = std::filesystem;
  std::string src_dir = test_data_dir + "/ldbc_sample/parquet";
  fs::path dst_dir = fs::temp_directory_path() / "gar_multi_row_group_offset";
  fs::remove_all(dst_dir);
  fs::copy(src_dir, dst_dir, fs::copy_options::recursive);
  const int64_t kRowGroupLength = 7;
  fs::path offset_dir =
      dst_dir / "edge/person_knows_person/ordered_by_source/offset";
  for (const auto& entry : fs::directory_iterator(offset_dir)) {
    std::string file_path = entry.path().string();
    std::unique_ptr<parquet::arrow::FileReader> parquet_reader;
    REQUIRE(util::OpenParquetArrowReader(
                file_path, arrow::default_memory_pool(), &parquet_reader)
                .ok());
    auto maybe_table = ReadParquetTable(parquet_reader.get());
    REQUIRE(maybe_table.ok());
    auto table = maybe_table.ValueOrDie();
    parquet_reader.reset();
    auto maybe_output = arrow::io::FileOutputStream::Open(file_path);
    REQUIRE(maybe_output.ok());
    auto output = maybe_output.ValueOrDie();
    REQUIRE(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(),
                                       output, kRowGroupLength)
                .ok());
    REQUIRE(output->Close().ok());
  }

  std::string src_type = "person", edge_type = "knows", dst_type = "person";
  auto expected_graph_info =
      GraphInfo::Load(src_dir + "/ldbc_sample.graph.yml").value();
  auto graph_info =
      GraphInfo::Load((dst_dir / "ldbc_sample.graph.yml").string()).value();
  auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
  REQUIRE(edge_info != nullptr);

  SECTION("AdjListOffsetArrowChunkReader") {
    auto expected_reader = AdjListOffsetArrowChunkReader::Make(
                               expected_graph_info, src_type, edge_type,
                               dst_type, AdjListType::ordered_by_source)
                               .value();
    auto reader = AdjListOffsetArrowChunkReader::Make(
                      graph_info, src_type, edge_type, dst_type,
                      AdjListType::ordered_by_source)
                      .value();
    // the first chunk (after seeking into the middle of the file as well)
    for (IdType seek_id : {0, 3, 10}) {
      REQUIRE(expected_reader->seek(seek_id).ok());
      REQUIRE(reader->seek(seek_id).ok());
      auto expected = expected_reader->GetChunk().value();
      auto array = reader->GetChunk().value();
      REQUIRE(array->length() == 101 - seek_id);
      REQUIRE(array->Equals(*expected));
    }
    // all the other chunks
    while (expected_reader->next_chunk().ok()) {
      REQUIRE(reader->next_chunk().ok());
      auto expected = expected_reader->GetChunk().value();
      auto array = reader->GetChunk().value();
      REQUIRE(array->Equals(*expected));
    }
    REQUIRE(reader->next_chunk().IsIndexError());
  }

  SECTION("GetAdjListOffsetOfVertex") {
    auto expected_edge_info =
        expected_graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
    // check all the vertices, including the ones whose begin and end offsets
    // lie in different row groups
    for (IdType vid = 0; vid < 903; ++vid) {
      auto expected = util::GetAdjListOffsetOfVertex(
          expected_edge_info, expected_graph_info->GetPrefix(),
          AdjListType::ordered_by_source, vid);
      auto result =
          util::GetAdjListOffsetOfVertex(edge_info, graph_info->GetPrefix(),
                                         AdjListType::ordered_by_source, vid);
      REQUIRE(expected.status().ok());
      REQUIRE(result.status().ok());
      REQUIRE(result.value() == expected.value());
    }
  }

  fs::remove_all(dst_dir);
}

TEST_CASE_METHOD(GlobalFixture, "EmptyChunkTest") {
  // read file and construct graph info
  std::string path = test_data_dir + "/neo4j/MovieGraph.graph.yml";
  std::string src_type = "Person", edge_type = "REVIEWED", dst_type = "Movie";
  std::string edge_property_name = "rating";
  auto maybe_graph_info = GraphInfo::Load(path);
  REQUIRE(maybe_graph_info.status().ok());
  auto graph_info = maybe_graph_info.value();

  SECTION("AdjListArrowChunkReader") {
    auto maybe_reader =
        AdjListArrowChunkReader::Make(graph_info, src_type, edge_type, dst_type,
                                      AdjListType::ordered_by_source);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    auto result = reader->GetChunk();
    REQUIRE(!result.has_error());
    // the edge chunk is empty, should return nullptr
    REQUIRE(result.value() == nullptr);
  }

  SECTION("AdjListPropertyArrowChunkReader") {
    auto maybe_reader = AdjListPropertyArrowChunkReader::Make(
        graph_info, src_type, edge_type, dst_type, edge_property_name,
        AdjListType::ordered_by_source);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    auto result = reader->GetChunk();
    REQUIRE(!result.has_error());
    // the edge chunk is empty, should return nullptr
    REQUIRE(result.value() == nullptr);
  }
}

TEST_CASE_METHOD(GlobalFixture, "JSON_TEST") {
  // read file and construct graph info
  std::string path = test_data_dir + "/ldbc_sample/json/LdbcSample.graph.yml";
  std::string src_type = "Person", edge_type = "Knows", dst_type = "Person";
  std::string vertex_property_name = "id";
  std::string edge_property_name = "creationDate";
  auto maybe_graph_info = GraphInfo::Load(path);
  REQUIRE(maybe_graph_info.status().ok());
  auto graph_info = maybe_graph_info.value();
  auto vertex_info = graph_info->GetVertexInfo(src_type);
  REQUIRE(vertex_info != nullptr);
  auto v_pg = vertex_info->GetPropertyGroup(vertex_property_name);
  REQUIRE(v_pg != nullptr);
  auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
  REQUIRE(edge_info != nullptr);
  auto e_pg = edge_info->GetPropertyGroup(edge_property_name);
  REQUIRE(e_pg != nullptr);

  SECTION("VertexPropertyArrowChunkReader") {
    auto maybe_reader =
        VertexPropertyArrowChunkReader::Make(graph_info, src_type, v_pg);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    REQUIRE(reader->GetChunkNum() == 10);

    SECTION("Basics") {
      auto result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      auto table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);

      // seek
      REQUIRE(reader->seek(100).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(reader->next_chunk().ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 100);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(reader->seek(900).ok());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 3);
      REQUIRE(table->GetColumnByName(GeneralParams::kVertexIndexCol) !=
              nullptr);
      REQUIRE(reader->GetChunkNum() == 10);
      REQUIRE(reader->next_chunk().IsIndexError());

      REQUIRE(reader->seek(1024).IsIndexError());
    }
  }
}
TEST_CASE_METHOD(GlobalFixture, "DefaultChunkReadOfCsvVertexProperties") {
  auto graph_info =
      GraphInfo::Load(test_data_dir + "/ldbc_sample/csv/ldbc_sample.graph.yml")
          .value();
  auto group =
      graph_info->GetVertexInfo("person")->GetPropertyGroup("firstName");
  REQUIRE(group->GetFileType() == FileType::CSV);

  for (auto version : {GetChunkVersion::AUTO, GetChunkVersion::V2}) {
    auto reader =
        VertexPropertyArrowChunkReader::Make(graph_info, "person", group)
            .value();
    auto result = reader->GetChunk(version);
    REQUIRE(result.status().ok());
    REQUIRE(result.value()->num_rows() == 100);
    REQUIRE(result.value()->GetColumnByName("firstName") != nullptr);
  }
}

TEST_CASE("CsvChunkReadWithPropertyTypes") {
  namespace fs = std::filesystem;
  const std::string prefix =
      (fs::temp_directory_path() / "gar_csv_property_types").string() + "/";
  fs::remove_all(prefix);
  const IdType chunk_size = 200001;
  auto version = InfoVersion::Parse("gar/v1").value();
  auto string_group = CreatePropertyGroup(
      {Property("code", string()), Property("ratio", string()),
       Property("flag", string())},
      FileType::CSV);
  auto int_group =
      CreatePropertyGroup({Property("score", int32())}, FileType::CSV);
  auto time_group =
      CreatePropertyGroup({Property("created", timestamp())}, FileType::CSV);
  auto vertex_info = CreateVertexInfo("item", chunk_size,
                                      {string_group, int_group, time_group}, {},
                                      "vertex/item/", version);
  auto write_file = [&](const std::string& path, const std::string& content) {
    fs::create_directories(fs::path(prefix + path).parent_path());
    std::ofstream(prefix + path) << content;
  };
  auto file_system = FileSystemFromUriOrPath(prefix).value();
  REQUIRE(file_system
              ->WriteValueToFile<IdType>(
                  chunk_size,
                  prefix + vertex_info->GetVerticesNumFilePath().value())
              .ok());

  SECTION("string values that look like numbers or booleans") {
    write_file(vertex_info->GetFilePath(string_group, 0).value(),
               "_graphArVertexIndex,code,ratio,flag\n"
               "0,007,1.10,TRUE\n"
               "1,008,2.50,FALSE\n");
    for (auto chunk_version : {GetChunkVersion::V1, GetChunkVersion::AUTO}) {
      auto reader = VertexPropertyArrowChunkReader::Make(vertex_info,
                                                         string_group, prefix)
                        .value();
      auto result = reader->GetChunk(chunk_version);
      REQUIRE(result.status().ok());
      auto table = result.value();
      REQUIRE(table->num_rows() == 2);
      std::vector<std::pair<std::string, std::vector<std::string>>> expected = {
          {"code", {"007", "008"}},
          {"ratio", {"1.10", "2.50"}},
          {"flag", {"TRUE", "FALSE"}}};
      for (const auto& [name, values] : expected) {
        auto column = table->GetColumnByName(name);
        REQUIRE(column != nullptr);
        REQUIRE(column->type()->Equals(arrow::large_utf8()));
        for (size_t i = 0; i < values.size(); ++i) {
          auto scalar = std::static_pointer_cast<arrow::LargeStringScalar>(
              column->GetScalar(i).ValueOrDie());
          REQUIRE(scalar->value->ToString() == values[i]);
        }
      }
    }
  }

  SECTION("int32 values after a long run of empty values") {
    std::string content = "_graphArVertexIndex,score\n";
    for (IdType i = 0; i + 1 < chunk_size; ++i) {
      content += std::to_string(i) + ",\n";
    }
    content += std::to_string(chunk_size - 1) + ",42\n";
    write_file(vertex_info->GetFilePath(int_group, 0).value(), content);
    auto reader =
        VertexPropertyArrowChunkReader::Make(vertex_info, int_group, prefix)
            .value();
    auto result = reader->GetChunk(GetChunkVersion::V1);
    REQUIRE(result.status().ok());
    auto table = result.value();
    REQUIRE(table->num_rows() == chunk_size);
    auto column = table->GetColumnByName("score");
    REQUIRE(column != nullptr);
    REQUIRE(column->type()->Equals(arrow::int32()));
    REQUIRE(column->null_count() == chunk_size - 1);
    auto last = column->GetScalar(chunk_size - 1).ValueOrDie();
    REQUIRE(last->Equals(arrow::Int32Scalar(42)));
  }

  SECTION("timestamp values with a zone offset") {
    write_file(vertex_info->GetFilePath(time_group, 0).value(),
               "_graphArVertexIndex,created\n"
               "0,2020-02-29T10:00:00Z\n"
               "1,2020-02-29T12:30:00+02:00\n");
    for (auto chunk_version : {GetChunkVersion::V1, GetChunkVersion::AUTO}) {
      auto reader =
          VertexPropertyArrowChunkReader::Make(vertex_info, time_group, prefix)
              .value();
      auto result = reader->GetChunk(chunk_version);
      REQUIRE(result.status().ok());
      auto table = result.value();
      REQUIRE(table->num_rows() == 2);
      auto column = table->GetColumnByName("created");
      REQUIRE(column != nullptr);
      auto type = arrow::timestamp(arrow::TimeUnit::MILLI);
      REQUIRE(column->type()->Equals(type));
      std::vector<int64_t> expected = {1582970400000, 1582972200000};
      for (size_t i = 0; i < expected.size(); ++i) {
        auto scalar = column->GetScalar(i).ValueOrDie();
        REQUIRE(scalar->Equals(arrow::TimestampScalar(expected[i], type)));
      }
    }
  }
}

}  // namespace graphar
