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

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <numeric>
#include <utility>
#include <vector>

#include "arrow/api.h"

#include <catch2/catch_test_macros.hpp>
#include "./util.h"
#include "graphar/api/arrow_reader.h"
#include "graphar/api/high_level_reader.h"
#include "graphar/general_params.h"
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

      // ldbc_sample has 903 person vertices with 100 vertices per chunk, so
      // vertex ids in [903, 1000) are within the last chunk but out of range.
      // Out-of-range seeks must fail without changing the current position.
      REQUIRE(reader->seek(1024).IsIndexError());
      REQUIRE(reader->seek(903).IsIndexError());
      REQUIRE(reader->seek(999).IsIndexError());
      // negative vertex id is out of range
      REQUIRE(reader->seek(-1).IsIndexError());
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 3);

      REQUIRE(reader->next_chunk().IsIndexError());
      // The failed next_chunk() leaves the reader where it was.
      result = reader->GetChunk(graphar::GetChunkVersion::V1);
      REQUIRE(!result.has_error());
      REQUIRE(result.value()->num_rows() == 3);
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

      REQUIRE(reader->seek(1024).IsIndexError());
      REQUIRE(reader->seek(903).IsIndexError());
      REQUIRE(reader->seek(999).IsIndexError());
      REQUIRE(reader->seek(-1).IsIndexError());
      result = reader->GetChunk(graphar::GetChunkVersion::V2);
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 3);

      REQUIRE(reader->next_chunk().IsIndexError());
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

      SECTION("Select() applies to every GetChunkVersion") {
        for (auto version :
             {graphar::GetChunkVersion::V1, graphar::GetChunkVersion::V2,
              graphar::GetChunkVersion::AUTO}) {
          auto maybe_reader = VertexPropertyArrowChunkReader::Make(
              graph_info, src_type, filter_pg);
          REQUIRE(maybe_reader.status().ok());
          auto reader = maybe_reader.value();
          reader->Select(expected_cols);
          auto result = reader->GetChunk(version);
          REQUIRE(!result.has_error());
          REQUIRE(result.value()->num_rows() == vertex_info->GetChunkSize());
          REQUIRE(result.value()->ColumnNames() == expected_cols);

          // "id" is in another property group
          std::vector<std::string> other_group_cols = {"id"};
          maybe_reader = VertexPropertyArrowChunkReader::Make(
              graph_info, src_type, filter_pg);
          REQUIRE(maybe_reader.status().ok());
          reader = maybe_reader.value();
          reader->Select(other_group_cols);
          auto error = reader->GetChunk(version).error();
          REQUIRE(error.IsInvalid());
          REQUIRE(error.message().find(
                      "id in the columns does not match the property group") !=
                  std::string::npos);
        }
      }

      SECTION("Filter() applies to every GetChunkVersion") {
        std::cout << "Vertex property Filter() with every GetChunkVersion:\n";
        auto pg = graph_info->GetVertexInfo(src_type)->GetPropertyGroup(
            filter_property);
        auto read_with_filter = [&](graphar::GetChunkVersion version) {
          auto maybe_reader =
              VertexPropertyArrowChunkReader::Make(graph_info, src_type, pg);
          REQUIRE(maybe_reader.status().ok());
          auto reader = maybe_reader.value();
          reader->Filter(filter);
          auto result = reader->GetChunk(version);
          REQUIRE(!result.has_error());
          return result.value();
        };

        auto expected = read_with_filter(graphar::GetChunkVersion::V1);
        auto actual_v2 = read_with_filter(graphar::GetChunkVersion::V2);
        auto actual_auto = read_with_filter(graphar::GetChunkVersion::AUTO);

        std::cout << "Chunk size (rows without filter): "
                  << vertex_info->GetChunkSize() << '\n';
        std::cout << "Expected rows (V1): " << expected->num_rows() << '\n';
        std::cout << "Actual rows (V2): " << actual_v2->num_rows() << '\n';
        std::cout << "Actual rows (AUTO): " << actual_auto->num_rows() << '\n';

        REQUIRE(actual_auto->num_rows() == expected->num_rows());
        REQUIRE(actual_v2->num_rows() == expected->num_rows());
      }

      SECTION("Filter() and Select() invalidate the cached chunk") {
        auto male_filter = _Equal(_Property(filter_property), _Literal("male"));
        auto make_reader = [&]() {
          auto maybe_reader = VertexPropertyArrowChunkReader::Make(
              graph_info, src_type, filter_pg);
          REQUIRE(maybe_reader.status().ok());
          return maybe_reader.value();
        };

        for (auto version :
             {graphar::GetChunkVersion::V1, graphar::GetChunkVersion::V2,
              graphar::GetChunkVersion::AUTO}) {
          auto reader = make_reader();
          reader->Filter(filter);
          auto first = reader->GetChunk(version);
          REQUIRE(!first.has_error());

          reader->Filter(male_filter);
          auto second = reader->GetChunk(version);
          REQUIRE(!second.has_error());
          auto expected_reader = make_reader();
          expected_reader->Filter(male_filter);
          auto expected = expected_reader->GetChunk(version);
          REQUIRE(!expected.has_error());
          REQUIRE(second.value()->Equals(*expected.value()));
          REQUIRE(!second.value()->Equals(*first.value()));

          reader->Filter(nullptr);
          auto unfiltered = reader->GetChunk(version);
          REQUIRE(!unfiltered.has_error());
          REQUIRE(unfiltered.value()->num_rows() ==
                  vertex_info->GetChunkSize());

          reader->Select(expected_cols);
          auto selected = reader->GetChunk(version);
          REQUIRE(!selected.has_error());
          REQUIRE(selected.value()->ColumnNames() == expected_cols);
        }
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
      // A seek out of range fails and leaves the reader where it was.
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      auto table_before_failed_seek = result.value();
      REQUIRE(reader->seek(1024).IsIndexError());
      REQUIRE(reader->seek(1 << 30).IsIndexError());
      REQUIRE(reader->seek(-1).IsIndexError());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      REQUIRE(result.value()->num_rows() ==
              table_before_failed_seek->num_rows());
      REQUIRE(result.value()->Equals(*table_before_failed_seek));

      // seek src & dst
      REQUIRE(reader->seek_src(100).ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 644);
      REQUIRE(!reader->seek_dst(100).ok());
      REQUIRE(reader->seek_src(-1).IsIndexError());

      REQUIRE(reader->seek_src(900).ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 4);

      // The failed next_chunk() leaves the reader where it was.
      REQUIRE(reader->next_chunk().IsIndexError());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      REQUIRE(result.value()->num_rows() == 4);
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
      // Invalid positions are rejected and leave the reader where it is.
      REQUIRE(reader->seek_chunk_index(100).IsIndexError());
      REQUIRE(reader->seek_chunk_index(-1).IsIndexError());
      REQUIRE(reader->seek_chunk_index(1, 100).IsIndexError());
      REQUIRE(reader->seek_chunk_index(1, -1).IsIndexError());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      REQUIRE(result.value()->num_rows() == 644);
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
      // A seek out of range fails and leaves the reader where it was.
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      auto table_before_failed_seek = result.value();
      REQUIRE(reader->seek(1024).IsIndexError());
      REQUIRE(reader->seek(1 << 30).IsIndexError());
      REQUIRE(reader->seek(-1).IsIndexError());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      REQUIRE(result.value()->num_rows() ==
              table_before_failed_seek->num_rows());
      REQUIRE(result.value()->Equals(*table_before_failed_seek));

      // seek src & dst
      REQUIRE(reader->seek_src(100).ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 644);
      REQUIRE(!reader->seek_dst(100).ok());
      REQUIRE(reader->seek_src(-1).IsIndexError());
      REQUIRE(reader->seek_src(1000).IsIndexError());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      REQUIRE(result.value()->Equals(*table));

      REQUIRE(reader->seek_src(900).ok());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      table = result.value();
      REQUIRE(table->num_rows() == 4);

      // The failed next_chunk() leaves the reader where it was.
      REQUIRE(reader->next_chunk().IsIndexError());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      REQUIRE(result.value()->num_rows() == 4);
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
      // Invalid positions are rejected and leave the reader where it is.
      REQUIRE(reader->seek_chunk_index(100).IsIndexError());
      REQUIRE(reader->seek_chunk_index(-1).IsIndexError());
      REQUIRE(reader->seek_chunk_index(1, 100).IsIndexError());
      REQUIRE(reader->seek_chunk_index(1, -1).IsIndexError());
      result = reader->GetChunk();
      REQUIRE(!result.has_error());
      REQUIRE(result.value()->Equals(*table));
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
    // Seeks out of range fail and leave the reader where it is.
    REQUIRE(reader->seek(1024).IsIndexError());
    REQUIRE(reader->seek(-1).IsIndexError());
    result = reader->GetChunk();
    REQUIRE(!result.has_error());
    REQUIRE(result.value()->length() == 4);
    // The failed next_chunk() leaves the reader where it was.
    REQUIRE(reader->next_chunk().IsIndexError());
    result = reader->GetChunk();
    REQUIRE(!result.has_error());
    REQUIRE(result.value()->length() == 4);
  }
}

TEST_CASE_METHOD(GlobalFixture, "AdjListPropertyArrowChunkReaderOptions") {
  auto maybe_graph_info =
      GraphInfo::Load(test_data_dir + "/neo4j/MovieGraph.graph.yml");
  REQUIRE(maybe_graph_info.status().ok());
  auto graph_info = maybe_graph_info.value();
  std::string src_type = "Person", edge_type = "REVIEWED", dst_type = "Movie";
  auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
  REQUIRE(edge_info != nullptr);
  auto property_group = edge_info->GetPropertyGroup("rating");
  REQUIRE(property_group != nullptr);

  auto make_reader = [&]() {
    auto maybe_reader = AdjListPropertyArrowChunkReader::Make(
        edge_info, property_group, AdjListType::ordered_by_source,
        graph_info->GetPrefix());
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    REQUIRE(reader->seek_chunk_index(1, 0).ok());
    return reader;
  };

  SECTION("Select() invalidates the cached chunk") {
    auto reader = make_reader();
    auto full = reader->GetChunk();
    REQUIRE(!full.has_error());
    REQUIRE(full.value() != nullptr);
    REQUIRE(full.value()->num_columns() == 2);

    std::vector<std::string> selected_cols = {"summary"};
    reader->Select(selected_cols);
    auto selected = reader->GetChunk();
    REQUIRE(!selected.has_error());
    REQUIRE(selected.value()->ColumnNames() == selected_cols);
  }

  SECTION("Filter() invalidates the cached chunk") {
    auto reader = make_reader();
    auto all_rows = reader->GetChunk();
    REQUIRE(!all_rows.has_error());
    REQUIRE(all_rows.value() != nullptr);
    REQUIRE(all_rows.value()->num_rows() > 0);

    auto greater = _GreaterThan(_Property("rating"), _Literal(int64_t{3}));
    reader->Filter(greater);
    auto filtered = reader->GetChunk();
    REQUIRE(!filtered.has_error());
    auto expected_reader = make_reader();
    expected_reader->Filter(greater);
    auto expected = expected_reader->GetChunk();
    REQUIRE(!expected.has_error());
    REQUIRE(filtered.value()->Equals(*expected.value()));

    auto less = _LessThan(_Property("rating"), _Literal(int64_t{3}));
    reader->Filter(less);
    auto other = reader->GetChunk();
    REQUIRE(!other.has_error());
    REQUIRE(!other.value()->Equals(*filtered.value()));
  }
}

TEST_CASE_METHOD(GlobalFixture, "VertexDegrees") {
  std::string path =
      test_data_dir + "/ldbc_sample/parquet/ldbc_sample.graph.yml";
  std::string src_type = "person", edge_type = "knows", dst_type = "person";
  const IdType vertex_num = 903;
  const IdType edge_num = 6626;
  auto maybe_graph_info = GraphInfo::Load(path);
  REQUIRE(maybe_graph_info.status().ok());
  auto graph_info = maybe_graph_info.value();
  auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
  REQUIRE(edge_info != nullptr);
  const std::string& prefix = graph_info->GetPrefix();

  // compute the expected degrees from the adjacency list
  std::vector<IdType> expected_out(static_cast<size_t>(vertex_num), 0);
  std::vector<IdType> expected_in(static_cast<size_t>(vertex_num), 0);
  auto maybe_edges =
      EdgesCollection::Make(graph_info, src_type, edge_type, dst_type,
                            AdjListType::ordered_by_source);
  REQUIRE(maybe_edges.status().ok());
  auto edges = maybe_edges.value();
  for (auto it = edges->begin(); it != edges->end(); ++it) {
    auto src = it.source();
    auto dst = it.destination();
    REQUIRE(src >= 0);
    REQUIRE(src < vertex_num);
    REQUIRE(dst >= 0);
    REQUIRE(dst < vertex_num);
    expected_out[static_cast<size_t>(src)]++;
    expected_in[static_cast<size_t>(dst)]++;
  }

  SECTION("GetVertexDegrees for ordered_by_source") {
    auto maybe_degrees = util::GetVertexDegrees(
        edge_info, prefix, AdjListType::ordered_by_source, 0, vertex_num);
    REQUIRE(maybe_degrees.status().ok());
    auto degrees = maybe_degrees.value();
    REQUIRE(degrees == expected_out);
    REQUIRE(degrees[297] == 53);
    REQUIRE(std::accumulate(degrees.begin(), degrees.end(), IdType{0}) ==
            edge_num);
  }

  SECTION("GetVertexDegrees for ordered_by_dest") {
    auto maybe_degrees = util::GetVertexDegrees(
        edge_info, prefix, AdjListType::ordered_by_dest, 0, vertex_num);
    REQUIRE(maybe_degrees.status().ok());
    auto degrees = maybe_degrees.value();
    REQUIRE(degrees == expected_in);
    REQUIRE(std::accumulate(degrees.begin(), degrees.end(), IdType{0}) ==
            edge_num);
  }

  SECTION("GetVertexDegrees for a range of vertices") {
    auto maybe_full = util::GetVertexDegrees(
        edge_info, prefix, AdjListType::ordered_by_source, 0, vertex_num);
    REQUIRE(maybe_full.status().ok());
    const auto& full = maybe_full.value();
    std::vector<std::pair<IdType, IdType>> ranges = {
        {0, 0},     {10, 10},   {0, 1},     {99, 101}, {95, 205},
        {100, 200}, {897, 903}, {900, 903}, {903, 903}};
    for (const auto& range : ranges) {
      auto maybe_degrees = util::GetVertexDegrees(
          edge_info, prefix, AdjListType::ordered_by_source, range.first,
          range.second);
      REQUIRE(maybe_degrees.status().ok());
      std::vector<IdType> expected(full.begin() + range.first,
                                   full.begin() + range.second);
      REQUIRE(maybe_degrees.value() == expected);
    }

    auto maybe_in_degrees = util::GetVertexDegrees(
        edge_info, prefix, AdjListType::ordered_by_dest, 95, 205);
    REQUIRE(maybe_in_degrees.status().ok());
    REQUIRE(maybe_in_degrees.value() ==
            std::vector<IdType>(expected_in.begin() + 95,
                                expected_in.begin() + 205));
  }

  SECTION("GetVertexDegrees rejects invalid ranges") {
    REQUIRE(util::GetVertexDegrees(edge_info, prefix,
                                   AdjListType::ordered_by_source, -1, 2)
                .status()
                .IsInvalid());
    REQUIRE(util::GetVertexDegrees(edge_info, prefix,
                                   AdjListType::ordered_by_source, 5, 4)
                .status()
                .IsInvalid());
    REQUIRE(util::GetVertexDegrees(edge_info, prefix,
                                   AdjListType::ordered_by_source, 0,
                                   vertex_num + 1)
                .status()
                .IsIndexError());
    REQUIRE(util::GetVertexDegrees(edge_info, prefix,
                                   AdjListType::ordered_by_source, vertex_num,
                                   vertex_num + 1)
                .status()
                .IsIndexError());
    REQUIRE(util::GetVertexDegrees(edge_info, prefix,
                                   AdjListType::unordered_by_source, 0, 10)
                .status()
                .IsInvalid());
  }

  SECTION("AdjListOffsetArrowChunkReader degrees") {
    auto maybe_reader = AdjListOffsetArrowChunkReader::Make(
        graph_info, src_type, edge_type, dst_type,
        AdjListType::ordered_by_source);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();

    auto maybe_degrees = reader->GetDegrees(0, vertex_num);
    REQUIRE(maybe_degrees.status().ok());
    REQUIRE(maybe_degrees.value() == expected_out);

    auto maybe_degree = reader->GetDegree(297);
    REQUIRE(maybe_degree.status().ok());
    REQUIRE(maybe_degree.value() == 53);

    auto maybe_range = reader->GetDegrees(95, 205);
    REQUIRE(maybe_range.status().ok());
    REQUIRE(maybe_range.value() ==
            std::vector<IdType>(expected_out.begin() + 95,
                                expected_out.begin() + 205));

    auto maybe_empty = reader->GetDegrees(vertex_num, vertex_num);
    REQUIRE(maybe_empty.status().ok());
    REQUIRE(maybe_empty.value().empty());

    REQUIRE(reader->GetDegrees(-1, 2).status().IsInvalid());
    REQUIRE(reader->GetDegrees(5, 4).status().IsInvalid());
    REQUIRE(reader->GetDegrees(0, vertex_num + 1).status().IsIndexError());
    REQUIRE(reader->GetDegree(-1).status().IsInvalid());
    REQUIRE(reader->GetDegree(vertex_num).status().IsIndexError());

    auto maybe_last = reader->GetDegree(vertex_num - 1);
    REQUIRE(maybe_last.status().ok());
    REQUIRE(maybe_last.value() == expected_out[vertex_num - 1]);

    auto maybe_dest_reader = AdjListOffsetArrowChunkReader::Make(
        graph_info, src_type, edge_type, dst_type,
        AdjListType::ordered_by_dest);
    REQUIRE(maybe_dest_reader.status().ok());
    auto dest_reader = maybe_dest_reader.value();
    auto maybe_in_degrees = dest_reader->GetDegrees(0, vertex_num);
    REQUIRE(maybe_in_degrees.status().ok());
    REQUIRE(maybe_in_degrees.value() == expected_in);
    auto maybe_in_degree = dest_reader->GetDegree(297);
    REQUIRE(maybe_in_degree.status().ok());
    REQUIRE(maybe_in_degree.value() == expected_in[297]);
  }
}

TEST_CASE_METHOD(GlobalFixture, "VertexDegreesWithDamagedAdjList") {
  namespace fs = std::filesystem;
  std::string src_dir = test_data_dir + "/ldbc_sample/parquet";
  fs::path dst_dir = fs::temp_directory_path() / "gar_damaged_adj_list";
  fs::remove_all(dst_dir);
  fs::copy(src_dir, dst_dir, fs::copy_options::recursive);

  // damage every adjacency list file of the edge type
  int damaged_files = 0;
  for (const auto& layout :
       fs::directory_iterator(dst_dir / "edge/person_knows_person")) {
    if (!layout.is_directory()) {
      continue;
    }
    fs::path adj_list_dir = layout.path() / "adj_list";
    if (!fs::exists(adj_list_dir)) {
      continue;
    }
    for (const auto& entry : fs::recursive_directory_iterator(adj_list_dir)) {
      if (!entry.is_regular_file()) {
        continue;
      }
      std::ofstream out(entry.path(), std::ios::binary | std::ios::trunc);
      REQUIRE(out.good());
      out << "damaged adjacency list file";
      out.close();
      REQUIRE(out.good());
      ++damaged_files;
    }
  }
  REQUIRE(damaged_files > 0);

  std::string src_type = "person", edge_type = "knows", dst_type = "person";
  auto maybe_graph_info =
      GraphInfo::Load((dst_dir / "ldbc_sample.graph.yml").string());
  REQUIRE(maybe_graph_info.status().ok());
  auto graph_info = maybe_graph_info.value();
  auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
  REQUIRE(edge_info != nullptr);

  auto maybe_expected_graph_info =
      GraphInfo::Load(src_dir + "/ldbc_sample.graph.yml");
  REQUIRE(maybe_expected_graph_info.status().ok());
  auto expected_graph_info = maybe_expected_graph_info.value();
  auto expected_edge_info =
      expected_graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
  REQUIRE(expected_edge_info != nullptr);

  for (auto adj_list_type :
       {AdjListType::ordered_by_source, AdjListType::ordered_by_dest}) {
    auto expected = util::GetVertexDegrees(expected_edge_info,
                                           expected_graph_info->GetPrefix(),
                                           adj_list_type, 0, 903);
    REQUIRE(expected.status().ok());
    auto result = util::GetVertexDegrees(edge_info, graph_info->GetPrefix(),
                                         adj_list_type, 0, 903);
    REQUIRE(result.status().ok());
    REQUIRE(result.value() == expected.value());
    REQUIRE(std::accumulate(result.value().begin(), result.value().end(),
                            IdType{0}) == 6626);
  }

  auto maybe_reader = AdjListOffsetArrowChunkReader::Make(
      graph_info, src_type, edge_type, dst_type,
      AdjListType::ordered_by_source);
  REQUIRE(maybe_reader.status().ok());
  auto maybe_degrees = maybe_reader.value()->GetDegrees(0, 903);
  REQUIRE(maybe_degrees.status().ok());
  REQUIRE(std::accumulate(maybe_degrees.value().begin(),
                          maybe_degrees.value().end(), IdType{0}) == 6626);
  REQUIRE(maybe_degrees.value()[297] == 53);

  fs::remove_all(dst_dir);
}

namespace {

// Compute the expected neighbor lists in adjacency order by scanning all the
// edges of the given layout.
std::vector<std::vector<IdType>> ComputeExpectedNeighbors(
    const std::shared_ptr<GraphInfo>& graph_info, const std::string& src_type,
    const std::string& edge_type, const std::string& dst_type,
    AdjListType adj_list_type, IdType vertex_num) {
  std::vector<std::vector<IdType>> expected(static_cast<size_t>(vertex_num));
  auto maybe_edges = EdgesCollection::Make(graph_info, src_type, edge_type,
                                           dst_type, adj_list_type);
  REQUIRE(maybe_edges.status().ok());
  auto edges = maybe_edges.value();
  for (auto it = edges->begin(); it != edges->end(); ++it) {
    auto src = it.source();
    auto dst = it.destination();
    REQUIRE(src >= 0);
    REQUIRE(src < vertex_num);
    REQUIRE(dst >= 0);
    REQUIRE(dst < vertex_num);
    if (adj_list_type == AdjListType::ordered_by_source) {
      expected[static_cast<size_t>(src)].push_back(dst);
    } else {
      expected[static_cast<size_t>(dst)].push_back(src);
    }
  }
  return expected;
}

IdType CountNeighbors(const std::vector<std::vector<IdType>>& neighbors) {
  IdType total = 0;
  for (const auto& list : neighbors) {
    total += static_cast<IdType>(list.size());
  }
  return total;
}

// Overwrite a file with garbage so that any attempt to read it fails.
void DamageFile(const std::filesystem::path& file_path) {
  std::ofstream out(file_path, std::ios::binary | std::ios::trunc);
  REQUIRE(out.good());
  out << "damaged file";
  out.close();
  REQUIRE(out.good());
}

// Rewrite a Parquet file with the given row group length.
void RewriteParquetRowGroups(const std::string& file_path,
                             int64_t row_group_length) {
  std::unique_ptr<parquet::arrow::FileReader> parquet_reader;
  REQUIRE(util::OpenParquetArrowReader(file_path, arrow::default_memory_pool(),
                                       &parquet_reader)
              .ok());
  auto maybe_table = ReadParquetTable(parquet_reader.get());
  REQUIRE(maybe_table.ok());
  auto table = maybe_table.ValueOrDie();
  parquet_reader.reset();
  auto maybe_output = arrow::io::FileOutputStream::Open(file_path);
  REQUIRE(maybe_output.ok());
  auto output = maybe_output.ValueOrDie();
  REQUIRE(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(),
                                     output, row_group_length)
              .ok());
  REQUIRE(output->Close().ok());
}

// Rewrite an int64 column of a Parquet file, keeping the rows that fall in
// keep_row_ranges and replacing all the other values with corrupt_value.
void CorruptParquetInt64Column(
    const std::string& file_path, const std::string& column_name,
    const std::vector<std::pair<IdType, IdType>>& keep_row_ranges,
    IdType corrupt_value) {
  std::unique_ptr<parquet::arrow::FileReader> parquet_reader;
  REQUIRE(util::OpenParquetArrowReader(file_path, arrow::default_memory_pool(),
                                       &parquet_reader)
              .ok());
  auto maybe_table = ReadParquetTable(parquet_reader.get());
  REQUIRE(maybe_table.ok());
  auto table = maybe_table.ValueOrDie();
  parquet_reader.reset();
  int column_index = table->schema()->GetFieldIndex(column_name);
  REQUIRE(column_index >= 0);
  auto maybe_column = util::CombineChunkedArray(table->column(column_index));
  REQUIRE(maybe_column.status().ok());
  auto column =
      std::static_pointer_cast<arrow::Int64Array>(maybe_column.value());
  arrow::Int64Builder builder;
  for (IdType row = 0; row < column->length(); ++row) {
    bool keep = false;
    for (const auto& range : keep_row_ranges) {
      if (row >= range.first && row < range.second) {
        keep = true;
        break;
      }
    }
    REQUIRE(builder.Append(keep ? column->Value(row) : corrupt_value).ok());
  }
  std::shared_ptr<arrow::Array> corrupted;
  REQUIRE(builder.Finish(&corrupted).ok());
  std::vector<std::shared_ptr<arrow::Field>> fields;
  std::vector<std::shared_ptr<arrow::ChunkedArray>> columns;
  for (int i = 0; i < table->num_columns(); ++i) {
    fields.push_back(table->schema()->field(i));
    if (i == column_index) {
      columns.push_back(std::make_shared<arrow::ChunkedArray>(corrupted));
    } else {
      columns.push_back(table->column(i));
    }
  }
  auto corrupted_table = arrow::Table::Make(arrow::schema(fields), columns);
  auto maybe_output = arrow::io::FileOutputStream::Open(file_path);
  REQUIRE(maybe_output.ok());
  auto output = maybe_output.ValueOrDie();
  int64_t chunk_size = std::max<int64_t>(corrupted_table->num_rows(), 1);
  REQUIRE(parquet::arrow::WriteTable(*corrupted_table,
                                     arrow::default_memory_pool(), output,
                                     chunk_size)
              .ok());
  REQUIRE(output->Close().ok());
}

}  // namespace

TEST_CASE_METHOD(GlobalFixture, "VertexNeighbors") {
  std::string path =
      test_data_dir + "/ldbc_sample/parquet/ldbc_sample.graph.yml";
  std::string src_type = "person", edge_type = "knows", dst_type = "person";
  const IdType vertex_num = 903;
  const IdType edge_num = 6626;
  auto maybe_graph_info = GraphInfo::Load(path);
  REQUIRE(maybe_graph_info.status().ok());
  auto graph_info = maybe_graph_info.value();
  auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
  REQUIRE(edge_info != nullptr);
  const std::string& prefix = graph_info->GetPrefix();

  // compute the expected neighbors in adjacency order by scanning the
  // adjacency lists
  auto expected_out =
      ComputeExpectedNeighbors(graph_info, src_type, edge_type, dst_type,
                               AdjListType::ordered_by_source, vertex_num);
  auto expected_in =
      ComputeExpectedNeighbors(graph_info, src_type, edge_type, dst_type,
                               AdjListType::ordered_by_dest, vertex_num);
  REQUIRE(expected_out[297].size() == 53);
  REQUIRE(expected_out[200].empty());
  REQUIRE(CountNeighbors(expected_out) == edge_num);
  REQUIRE(CountNeighbors(expected_in) == edge_num);

  std::vector<IdType> frontier = {297, 5,   6,   7,   200, 150,
                                  151, 297, 902, 300, 301};

  SECTION("GetVertexNeighbors for ordered_by_source") {
    auto maybe_neighbors = util::GetVertexNeighbors(
        edge_info, prefix, AdjListType::ordered_by_source, frontier);
    REQUIRE(maybe_neighbors.status().ok());
    auto neighbors = maybe_neighbors.value();
    REQUIRE(neighbors.size() == frontier.size());
    for (size_t i = 0; i < frontier.size(); ++i) {
      REQUIRE(neighbors[i] == expected_out[static_cast<size_t>(frontier[i])]);
    }
    // a vertex asked twice gets its complete answer at both positions
    REQUIRE(neighbors[0].size() == 53);
    REQUIRE(neighbors[7] == neighbors[0]);
    REQUIRE(neighbors[4].empty());

    std::vector<IdType> all_vids(static_cast<size_t>(vertex_num));
    std::iota(all_vids.begin(), all_vids.end(), IdType{0});
    auto maybe_all = util::GetVertexNeighbors(
        edge_info, prefix, AdjListType::ordered_by_source, all_vids);
    REQUIRE(maybe_all.status().ok());
    REQUIRE(maybe_all.value() == expected_out);
    REQUIRE(CountNeighbors(maybe_all.value()) == edge_num);

    auto maybe_empty = util::GetVertexNeighbors(
        edge_info, prefix, AdjListType::ordered_by_source, {});
    REQUIRE(maybe_empty.status().ok());
    REQUIRE(maybe_empty.value().empty());
    // an empty request reads no file
    auto maybe_no_read =
        util::GetVertexNeighbors(edge_info, "/path/that/does/not/exist",
                                 AdjListType::ordered_by_source, {});
    REQUIRE(maybe_no_read.status().ok());
    REQUIRE(maybe_no_read.value().empty());

    REQUIRE(util::GetVertexNeighbors(edge_info, prefix,
                                     AdjListType::ordered_by_source, {1, -1})
                .status()
                .IsInvalid());
    REQUIRE(util::GetVertexNeighbors(edge_info, prefix,
                                     AdjListType::ordered_by_source,
                                     {1, vertex_num})
                .status()
                .IsIndexError());
    REQUIRE(util::GetVertexNeighbors(edge_info, prefix,
                                     AdjListType::unordered_by_source, {0, 1})
                .status()
                .IsInvalid());
    REQUIRE(util::GetVertexNeighbors(nullptr, prefix,
                                     AdjListType::ordered_by_source, {0})
                .status()
                .IsInvalid());
  }

  SECTION("GetVertexNeighbors for ordered_by_dest") {
    auto maybe_neighbors = util::GetVertexNeighbors(
        edge_info, prefix, AdjListType::ordered_by_dest, frontier);
    REQUIRE(maybe_neighbors.status().ok());
    auto neighbors = maybe_neighbors.value();
    REQUIRE(neighbors.size() == frontier.size());
    for (size_t i = 0; i < frontier.size(); ++i) {
      REQUIRE(neighbors[i] == expected_in[static_cast<size_t>(frontier[i])]);
    }
    REQUIRE(neighbors[7] == neighbors[0]);

    std::vector<IdType> all_vids(static_cast<size_t>(vertex_num));
    std::iota(all_vids.begin(), all_vids.end(), IdType{0});
    auto maybe_all = util::GetVertexNeighbors(
        edge_info, prefix, AdjListType::ordered_by_dest, all_vids);
    REQUIRE(maybe_all.status().ok());
    REQUIRE(maybe_all.value() == expected_in);
    REQUIRE(CountNeighbors(maybe_all.value()) == edge_num);

    REQUIRE(util::GetVertexNeighbors(edge_info, prefix,
                                     AdjListType::ordered_by_dest, {vertex_num})
                .status()
                .IsIndexError());
  }

  SECTION("AdjListArrowChunkReader neighbors") {
    auto maybe_reader =
        AdjListArrowChunkReader::Make(graph_info, src_type, edge_type, dst_type,
                                      AdjListType::ordered_by_source);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    std::vector<IdType> vids = {301, 0, 297, 200, 301};
    auto maybe_neighbors = reader->GetNeighbors(vids);
    REQUIRE(maybe_neighbors.status().ok());
    auto neighbors = maybe_neighbors.value();
    REQUIRE(neighbors.size() == vids.size());
    for (size_t i = 0; i < vids.size(); ++i) {
      REQUIRE(neighbors[i] == expected_out[static_cast<size_t>(vids[i])]);
    }
    REQUIRE(neighbors[0] == neighbors[4]);
    REQUIRE(neighbors[2].size() == 53);

    auto maybe_empty = reader->GetNeighbors({});
    REQUIRE(maybe_empty.status().ok());
    REQUIRE(maybe_empty.value().empty());
    REQUIRE(reader->GetNeighbors({-1}).status().IsInvalid());
    REQUIRE(reader->GetNeighbors({vertex_num}).status().IsIndexError());

    auto maybe_dest_reader =
        AdjListArrowChunkReader::Make(graph_info, src_type, edge_type, dst_type,
                                      AdjListType::ordered_by_dest);
    REQUIRE(maybe_dest_reader.status().ok());
    auto dest_reader = maybe_dest_reader.value();
    std::vector<IdType> dest_vids = {297, 902, 0, 297};
    auto maybe_in = dest_reader->GetNeighbors(dest_vids);
    REQUIRE(maybe_in.status().ok());
    auto in_neighbors = maybe_in.value();
    REQUIRE(in_neighbors.size() == dest_vids.size());
    for (size_t i = 0; i < dest_vids.size(); ++i) {
      REQUIRE(in_neighbors[i] ==
              expected_in[static_cast<size_t>(dest_vids[i])]);
    }
    REQUIRE(in_neighbors[0] == in_neighbors[3]);
  }
}

TEST_CASE_METHOD(GlobalFixture, "VertexNeighborsWithDamagedFiles") {
  namespace fs = std::filesystem;
  std::string src_dir = test_data_dir + "/ldbc_sample/parquet";
  fs::path dst_dir = fs::temp_directory_path() / "gar_damaged_neighbors";
  fs::remove_all(dst_dir);
  fs::copy(src_dir, dst_dir, fs::copy_options::recursive);

  std::string src_type = "person", edge_type = "knows", dst_type = "person";
  const IdType vertex_num = 903;
  const fs::path edge_dir = dst_dir / "edge/person_knows_person";
  auto clean_graph_info =
      GraphInfo::Load(src_dir + "/ldbc_sample.graph.yml").value();
  auto clean_edge_info =
      clean_graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
  REQUIRE(clean_edge_info != nullptr);
  const std::string clean_prefix = clean_graph_info->GetPrefix();
  auto expected_out =
      ComputeExpectedNeighbors(clean_graph_info, src_type, edge_type, dst_type,
                               AdjListType::ordered_by_source, vertex_num);
  auto expected_in =
      ComputeExpectedNeighbors(clean_graph_info, src_type, edge_type, dst_type,
                               AdjListType::ordered_by_dest, vertex_num);
  REQUIRE(expected_out[297].size() == 53);
  REQUIRE(expected_out[200].empty());

  SECTION("reads only the requested offset rows and adjacency chunks") {
    const fs::path layout_dir = edge_dir / "ordered_by_source";
    for (const auto& entry : fs::recursive_directory_iterator(layout_dir)) {
      if (!entry.is_regular_file()) {
        continue;
      }
      std::string relative =
          fs::relative(entry.path(), layout_dir).generic_string();
      if (relative == "vertex_count") {
        continue;
      }
      if (relative == "offset/chunk2") {
        CorruptParquetInt64Column(entry.path().string(),
                                  GeneralParams::kOffsetCol, {{97, 99}}, -1);
      } else if (relative == "adj_list/part2/chunk0") {
        CorruptParquetInt64Column(entry.path().string(),
                                  GeneralParams::kDstIndexCol, {{1008, 1024}},
                                  -1);
      } else if (relative == "adj_list/part2/chunk1") {
        CorruptParquetInt64Column(entry.path().string(),
                                  GeneralParams::kDstIndexCol, {{0, 37}}, -1);
      } else {
        DamageFile(entry.path());
      }
    }
    // damage the layouts that must not be opened as well
    for (const auto& layout : {"ordered_by_dest", "unordered_by_source"}) {
      for (const auto& entry :
           fs::recursive_directory_iterator(edge_dir / layout)) {
        if (entry.is_regular_file()) {
          DamageFile(entry.path());
        }
      }
    }

    auto graph_info =
        GraphInfo::Load((dst_dir / "ldbc_sample.graph.yml").string()).value();
    auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
    REQUIRE(edge_info != nullptr);
    auto maybe_neighbors =
        util::GetVertexNeighbors(edge_info, graph_info->GetPrefix(),
                                 AdjListType::ordered_by_source, {297, 297});
    REQUIRE(maybe_neighbors.status().ok());
    auto neighbors = maybe_neighbors.value();
    REQUIRE(neighbors.size() == 2);
    REQUIRE(neighbors[0] == expected_out[297]);
    REQUIRE(neighbors[1] == expected_out[297]);
    REQUIRE(neighbors[0].size() == 53);

    // an empty request reads no file
    auto maybe_empty = util::GetVertexNeighbors(
        edge_info, graph_info->GetPrefix(), AdjListType::ordered_by_source, {});
    REQUIRE(maybe_empty.status().ok());
    REQUIRE(maybe_empty.value().empty());

    // ids are validated before any offset or adjacency chunk is read: vertex
    // 1 would require offset/chunk0, which is damaged
    REQUIRE(!util::GetVertexNeighbors(edge_info, graph_info->GetPrefix(),
                                      AdjListType::ordered_by_source, {1})
                 .status()
                 .ok());
    REQUIRE(util::GetVertexNeighbors(edge_info, graph_info->GetPrefix(),
                                     AdjListType::ordered_by_source, {1, -1})
                .status()
                .IsInvalid());
    REQUIRE(util::GetVertexNeighbors(edge_info, graph_info->GetPrefix(),
                                     AdjListType::ordered_by_source,
                                     {1, vertex_num})
                .status()
                .IsIndexError());

    auto maybe_reader =
        AdjListArrowChunkReader::Make(graph_info, src_type, edge_type, dst_type,
                                      AdjListType::ordered_by_source);
    REQUIRE(maybe_reader.status().ok());
    auto maybe_reader_neighbors = maybe_reader.value()->GetNeighbors({297});
    REQUIRE(maybe_reader_neighbors.status().ok());
    REQUIRE(maybe_reader_neighbors.value().size() == 1);
    REQUIRE(maybe_reader_neighbors.value()[0] == expected_out[297]);
  }

  SECTION("opens no adjacency chunk for a vertex without neighbors") {
    const fs::path layout_dir = edge_dir / "ordered_by_source";
    for (const auto& entry : fs::recursive_directory_iterator(layout_dir)) {
      if (!entry.is_regular_file()) {
        continue;
      }
      std::string relative =
          fs::relative(entry.path(), layout_dir).generic_string();
      if (relative == "vertex_count") {
        continue;
      }
      if (relative == "offset/chunk2") {
        CorruptParquetInt64Column(entry.path().string(),
                                  GeneralParams::kOffsetCol, {{0, 2}}, -1);
      } else {
        // damage every adjacency chunk, including those of part2
        DamageFile(entry.path());
      }
    }

    auto graph_info =
        GraphInfo::Load((dst_dir / "ldbc_sample.graph.yml").string()).value();
    auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
    REQUIRE(edge_info != nullptr);
    // vertex 200 has no outgoing edge
    auto maybe_neighbors =
        util::GetVertexNeighbors(edge_info, graph_info->GetPrefix(),
                                 AdjListType::ordered_by_source, {200, 200});
    REQUIRE(maybe_neighbors.status().ok());
    REQUIRE(maybe_neighbors.value().size() == 2);
    REQUIRE(maybe_neighbors.value()[0].empty());
    REQUIRE(maybe_neighbors.value()[1].empty());
  }

  SECTION("does not read unrequested rows between requested vertices") {
    auto range_295 = util::GetAdjListOffsetOfVertex(
        clean_edge_info, clean_prefix, AdjListType::ordered_by_source, 295);
    REQUIRE(range_295.status().ok());
    auto range_299 = util::GetAdjListOffsetOfVertex(
        clean_edge_info, clean_prefix, AdjListType::ordered_by_source, 299);
    REQUIRE(range_299.status().ok());
    auto between =
        util::GetVertexDegrees(clean_edge_info, clean_prefix,
                               AdjListType::ordered_by_source, 296, 299);
    REQUIRE(between.status().ok());
    IdType between_rows = 0;
    for (auto degree : between.value()) {
      between_rows += degree;
    }
    REQUIRE(between_rows > 0);
    REQUIRE(range_299.value().first - range_295.value().second == between_rows);
    // the ranges of vertices 295 and 299 lie on both sides of the boundary
    // between edge chunks 0 and 1 of part2
    REQUIRE(range_295.value().first < 1024);
    REQUIRE(range_299.value().second > 1024);

    const IdType edge_chunk_size = 1024;
    auto keep_in_chunk = [&](IdType chunk_index) {
      std::vector<std::pair<IdType, IdType>> keeps;
      IdType chunk_begin = chunk_index * edge_chunk_size;
      IdType chunk_end = chunk_begin + edge_chunk_size;
      for (const auto& range : {range_295.value(), range_299.value()}) {
        IdType begin = std::max(range.first, chunk_begin);
        IdType end = std::min(range.second, chunk_end);
        if (begin < end) {
          keeps.emplace_back(begin - chunk_begin, end - chunk_begin);
        }
      }
      return keeps;
    };
    auto keeps_chunk0 = keep_in_chunk(0);
    auto keeps_chunk1 = keep_in_chunk(1);
    REQUIRE(!keeps_chunk0.empty());
    REQUIRE(!keeps_chunk1.empty());

    const fs::path layout_dir = edge_dir / "ordered_by_source";
    for (const auto& entry : fs::recursive_directory_iterator(layout_dir)) {
      if (!entry.is_regular_file()) {
        continue;
      }
      std::string relative =
          fs::relative(entry.path(), layout_dir).generic_string();
      if (relative == "vertex_count") {
        continue;
      }
      if (relative == "offset/chunk2") {
        CorruptParquetInt64Column(entry.path().string(),
                                  GeneralParams::kOffsetCol, {{95, 101}}, -1);
      } else if (relative == "adj_list/part2/chunk0") {
        CorruptParquetInt64Column(entry.path().string(),
                                  GeneralParams::kDstIndexCol, keeps_chunk0,
                                  -1);
      } else if (relative == "adj_list/part2/chunk1") {
        CorruptParquetInt64Column(entry.path().string(),
                                  GeneralParams::kDstIndexCol, keeps_chunk1,
                                  -1);
      } else {
        DamageFile(entry.path());
      }
    }

    auto graph_info =
        GraphInfo::Load((dst_dir / "ldbc_sample.graph.yml").string()).value();
    auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
    REQUIRE(edge_info != nullptr);
    auto maybe_neighbors =
        util::GetVertexNeighbors(edge_info, graph_info->GetPrefix(),
                                 AdjListType::ordered_by_source, {299, 295});
    REQUIRE(maybe_neighbors.status().ok());
    auto neighbors = maybe_neighbors.value();
    REQUIRE(neighbors.size() == 2);
    REQUIRE(neighbors[0] == expected_out[299]);
    REQUIRE(neighbors[1] == expected_out[295]);
  }

  SECTION("ordered_by_dest reads only the requested rows") {
    IdType dst_vid = -1;
    for (IdType vid = 200; vid < 300; ++vid) {
      if (!expected_in[static_cast<size_t>(vid)].empty()) {
        dst_vid = vid;
        break;
      }
    }
    REQUIRE(dst_vid >= 0);
    auto range = util::GetAdjListOffsetOfVertex(
        clean_edge_info, clean_prefix, AdjListType::ordered_by_dest, dst_vid);
    REQUIRE(range.status().ok());
    REQUIRE(range.value().first < range.value().second);
    REQUIRE(range.value().second <= 1024);

    const fs::path layout_dir = edge_dir / "ordered_by_dest";
    for (const auto& entry : fs::recursive_directory_iterator(layout_dir)) {
      if (!entry.is_regular_file()) {
        continue;
      }
      std::string relative =
          fs::relative(entry.path(), layout_dir).generic_string();
      if (relative == "vertex_count") {
        continue;
      }
      if (relative == "offset/chunk2") {
        CorruptParquetInt64Column(entry.path().string(),
                                  GeneralParams::kOffsetCol,
                                  {{dst_vid - 200, dst_vid - 200 + 2}}, -1);
      } else if (relative == "adj_list/part2/chunk0") {
        CorruptParquetInt64Column(entry.path().string(),
                                  GeneralParams::kSrcIndexCol, {range.value()},
                                  -1);
      } else {
        DamageFile(entry.path());
      }
    }

    auto graph_info =
        GraphInfo::Load((dst_dir / "ldbc_sample.graph.yml").string()).value();
    auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
    REQUIRE(edge_info != nullptr);
    auto maybe_neighbors = util::GetVertexNeighbors(
        edge_info, graph_info->GetPrefix(), AdjListType::ordered_by_dest,
        {dst_vid, dst_vid});
    REQUIRE(maybe_neighbors.status().ok());
    auto neighbors = maybe_neighbors.value();
    REQUIRE(neighbors.size() == 2);
    REQUIRE(neighbors[0] == expected_in[static_cast<size_t>(dst_vid)]);
    REQUIRE(neighbors[1] == neighbors[0]);
  }

  fs::remove_all(dst_dir);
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

  SECTION("GetVertexDegrees") {
    auto expected_edge_info =
        expected_graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
    auto maybe_expected = util::GetVertexDegrees(
        expected_edge_info, expected_graph_info->GetPrefix(),
        AdjListType::ordered_by_source, 0, 903);
    REQUIRE(maybe_expected.status().ok());
    const auto& expected = maybe_expected.value();
    std::vector<std::pair<IdType, IdType>> ranges = {
        {0, 0}, {0, 903}, {95, 205}, {100, 200}, {897, 903}, {900, 903}};
    for (const auto& range : ranges) {
      auto result = util::GetVertexDegrees(edge_info, graph_info->GetPrefix(),
                                           AdjListType::ordered_by_source,
                                           range.first, range.second);
      REQUIRE(result.status().ok());
      std::vector<IdType> expected_range(expected.begin() + range.first,
                                         expected.begin() + range.second);
      REQUIRE(result.value() == expected_range);
    }
    auto maybe_reader = AdjListOffsetArrowChunkReader::Make(
        graph_info, src_type, edge_type, dst_type,
        AdjListType::ordered_by_source);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    auto maybe_range = reader->GetDegrees(95, 205);
    REQUIRE(maybe_range.status().ok());
    REQUIRE(maybe_range.value() ==
            std::vector<IdType>(expected.begin() + 95, expected.begin() + 205));
    auto maybe_degree = reader->GetDegree(297);
    REQUIRE(maybe_degree.status().ok());
    REQUIRE(maybe_degree.value() == expected[297]);
  }

  fs::remove_all(dst_dir);
}

TEST_CASE_METHOD(GlobalFixture, "MultiRowGroupNeighborsTest") {
  // copy the sample graph and rewrite the offset and adjacency list files of
  // the edge type with small row groups, so that the requested offsets and
  // neighbor rows span several chunks
  namespace fs = std::filesystem;
  std::string src_dir = test_data_dir + "/ldbc_sample/parquet";
  fs::path dst_dir =
      fs::temp_directory_path() / "gar_multi_row_group_neighbors";
  fs::remove_all(dst_dir);
  fs::copy(src_dir, dst_dir, fs::copy_options::recursive);
  std::string src_type = "person", edge_type = "knows", dst_type = "person";
  const IdType vertex_num = 903;
  const IdType edge_num = 6626;
  const int64_t kRowGroupLength = 13;

  for (const auto& layout : {"ordered_by_source", "ordered_by_dest"}) {
    fs::path layout_dir = dst_dir / "edge/person_knows_person" / layout;
    for (const auto& sub : {"offset", "adj_list"}) {
      for (const auto& entry :
           fs::recursive_directory_iterator(layout_dir / sub)) {
        if (entry.is_regular_file()) {
          RewriteParquetRowGroups(entry.path().string(), kRowGroupLength);
        }
      }
    }
  }

  auto expected_graph_info =
      GraphInfo::Load(src_dir + "/ldbc_sample.graph.yml").value();
  auto graph_info =
      GraphInfo::Load((dst_dir / "ldbc_sample.graph.yml").string()).value();
  auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
  REQUIRE(edge_info != nullptr);
  auto expected_out = ComputeExpectedNeighbors(
      expected_graph_info, src_type, edge_type, dst_type,
      AdjListType::ordered_by_source, vertex_num);
  auto expected_in = ComputeExpectedNeighbors(
      expected_graph_info, src_type, edge_type, dst_type,
      AdjListType::ordered_by_dest, vertex_num);
  REQUIRE(CountNeighbors(expected_out) == edge_num);

  std::vector<IdType> all_vids(static_cast<size_t>(vertex_num));
  std::iota(all_vids.begin(), all_vids.end(), IdType{0});
  std::vector<IdType> frontier = {297, 5,   6,   7,   200, 150,
                                  151, 297, 902, 300, 301};
  for (auto adj_list_type :
       {AdjListType::ordered_by_source, AdjListType::ordered_by_dest}) {
    const auto& expected = adj_list_type == AdjListType::ordered_by_source
                               ? expected_out
                               : expected_in;
    auto maybe_all = util::GetVertexNeighbors(
        edge_info, graph_info->GetPrefix(), adj_list_type, all_vids);
    REQUIRE(maybe_all.status().ok());
    REQUIRE(maybe_all.value() == expected);

    auto maybe_neighbors = util::GetVertexNeighbors(
        edge_info, graph_info->GetPrefix(), adj_list_type, frontier);
    REQUIRE(maybe_neighbors.status().ok());
    auto neighbors = maybe_neighbors.value();
    REQUIRE(neighbors.size() == frontier.size());
    for (size_t i = 0; i < frontier.size(); ++i) {
      REQUIRE(neighbors[i] == expected[static_cast<size_t>(frontier[i])]);
    }

    auto maybe_reader = AdjListArrowChunkReader::Make(
        graph_info, src_type, edge_type, dst_type, adj_list_type);
    REQUIRE(maybe_reader.status().ok());
    auto maybe_reader_neighbors = maybe_reader.value()->GetNeighbors(frontier);
    REQUIRE(maybe_reader_neighbors.status().ok());
    REQUIRE(maybe_reader_neighbors.value() == neighbors);
  }

  fs::remove_all(dst_dir);
}

TEST_CASE_METHOD(GlobalFixture, "Int32OffsetTest") {
  // the offset files of the neo4j sample graph are written by Spark, which
  // stores the offsets as int32
  std::string path = test_data_dir + "/neo4j/MovieGraph.graph.yml";
  auto maybe_graph_info = GraphInfo::Load(path);
  REQUIRE(maybe_graph_info.status().ok());
  auto graph_info = maybe_graph_info.value();
  const std::string& prefix = graph_info->GetPrefix();
  std::string src_type = "Person", edge_type = "DIRECTED", dst_type = "Movie";
  auto edge_info = graph_info->GetEdgeInfo(src_type, edge_type, dst_type);
  REQUIRE(edge_info != nullptr);

  auto first_value = [](const std::shared_ptr<arrow::Table>& table,
                        const std::string& column) {
    return std::static_pointer_cast<arrow::Int64Array>(
               table->GetColumnByName(column)->chunk(0))
        ->Value(0);
  };

  SECTION("GetAdjListOffsetOfVertex") {
    auto by_src = util::GetAdjListOffsetOfVertex(
        edge_info, prefix, AdjListType::ordered_by_source, 4);
    REQUIRE(by_src.status().ok());
    REQUIRE(by_src.value() == std::make_pair(IdType{0}, IdType{5}));
    auto by_dst = util::GetAdjListOffsetOfVertex(
        edge_info, prefix, AdjListType::ordered_by_dest, 0);
    REQUIRE(by_dst.status().ok());
    REQUIRE(by_dst.value() == std::make_pair(IdType{0}, IdType{2}));
  }

  SECTION("GetVertexDegrees") {
    auto degrees = util::GetVertexDegrees(edge_info, prefix,
                                          AdjListType::ordered_by_source, 0, 6);
    REQUIRE(degrees.status().ok());
    REQUIRE(degrees.value() == std::vector<IdType>{0, 0, 0, 0, 5, 5});
  }

  SECTION("GetVertexNeighbors") {
    auto neighbors = util::GetVertexNeighbors(
        edge_info, prefix, AdjListType::ordered_by_source, {4, 0, 5});
    REQUIRE(neighbors.status().ok());
    REQUIRE(neighbors.value().size() == 3);
    REQUIRE(neighbors.value()[0].size() == 5);
    REQUIRE(neighbors.value()[1].empty());
    REQUIRE(neighbors.value()[2].size() == 5);
  }

  SECTION("AdjListOffsetArrowChunkReader") {
    auto reader = AdjListOffsetArrowChunkReader::Make(
                      graph_info, src_type, edge_type, dst_type,
                      AdjListType::ordered_by_source)
                      .value();
    REQUIRE(reader->seek(5).ok());
    auto result = reader->GetChunk();
    REQUIRE(result.status().ok());
    auto array = result.value();
    REQUIRE(array->type()->Equals(arrow::int64()));
    REQUIRE(array->length() == 96);
    auto offsets = std::static_pointer_cast<arrow::Int64Array>(array);
    REQUIRE(offsets->Value(0) == 5);
    REQUIRE(offsets->Value(1) == 10);
  }

  SECTION("AdjListArrowChunkReader") {
    auto by_src =
        AdjListArrowChunkReader::Make(graph_info, src_type, edge_type, dst_type,
                                      AdjListType::ordered_by_source)
            .value();
    REQUIRE(by_src->seek_src(5).ok());
    auto table = by_src->GetChunk().value();
    REQUIRE(table->num_rows() == 30);
    REQUIRE(first_value(table, GeneralParams::kSrcIndexCol) == 5);

    auto by_dst =
        AdjListArrowChunkReader::Make(graph_info, src_type, edge_type, dst_type,
                                      AdjListType::ordered_by_dest)
            .value();
    REQUIRE(by_dst->seek_dst(1).ok());
    table = by_dst->GetChunk().value();
    REQUIRE(table->num_rows() == 42);
    REQUIRE(first_value(table, GeneralParams::kDstIndexCol) == 1);
  }

  SECTION("AdjListPropertyArrowChunkReader") {
    auto reader = AdjListPropertyArrowChunkReader::Make(
                      graph_info, src_type, "REVIEWED", dst_type, "rating",
                      AdjListType::ordered_by_source)
                      .value();
    REQUIRE(reader->seek_src(131).ok());
    auto table = reader->GetChunk().value();
    REQUIRE(table->num_rows() == 8);
    REQUIRE(first_value(table, "rating") == 45);
  }
}

TEST_CASE_METHOD(GlobalFixture, "UnsupportedOffsetTypeTest") {
  // copy the sample graph and store the offsets as double, which is not a
  // supported offset type
  namespace fs = std::filesystem;
  std::string src_dir = test_data_dir + "/ldbc_sample/parquet";
  fs::path dst_dir = fs::temp_directory_path() / "gar_unsupported_offset_type";
  fs::remove_all(dst_dir);
  fs::copy(src_dir, dst_dir, fs::copy_options::recursive);
  arrow::DoubleBuilder builder;
  REQUIRE(builder.AppendValues(std::vector<double>(101, 0)).ok());
  auto offsets = builder.Finish().ValueOrDie();
  auto table = arrow::Table::Make(
      arrow::schema({arrow::field(GeneralParams::kOffsetCol, offsets->type())}),
      {offsets});
  for (const auto& layout : {"ordered_by_source", "ordered_by_dest"}) {
    fs::path offset_dir =
        dst_dir / "edge/person_knows_person" / layout / "offset";
    for (const auto& entry : fs::directory_iterator(offset_dir)) {
      auto output =
          arrow::io::FileOutputStream::Open(entry.path().string()).ValueOrDie();
      REQUIRE(parquet::arrow::WriteTable(*table, arrow::default_memory_pool(),
                                         output, table->num_rows())
                  .ok());
      REQUIRE(output->Close().ok());
    }
  }

  std::string src_type = "person", edge_type = "knows", dst_type = "person";
  auto graph_info =
      GraphInfo::Load((dst_dir / "ldbc_sample.graph.yml").string()).value();

  SECTION("AdjListOffsetArrowChunkReader") {
    auto reader = AdjListOffsetArrowChunkReader::Make(
                      graph_info, src_type, edge_type, dst_type,
                      AdjListType::ordered_by_source)
                      .value();
    REQUIRE(reader->GetChunk().status().IsTypeError());
    // the rejected chunk must not be kept
    REQUIRE(reader->GetChunk().status().IsTypeError());
  }

  SECTION("EdgeIter") {
    auto by_src =
        EdgesCollection::Make(graph_info, src_type, edge_type, dst_type,
                              AdjListType::ordered_by_source)
            .value();
    auto it = by_src->begin();
    REQUIRE(!it.first_src(by_src->begin(), 0));
    auto by_dst = EdgesCollection::Make(graph_info, src_type, edge_type,
                                        dst_type, AdjListType::ordered_by_dest)
                      .value();
    it = by_dst->begin();
    REQUIRE(!it.first_dst(by_dst->begin(), 0));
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
