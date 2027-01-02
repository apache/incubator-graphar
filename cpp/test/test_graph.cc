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
#include <filesystem>
#include <iostream>
#include <optional>
#include <utility>
#include <vector>

#include "./util.h"
#include "graphar/api/high_level_reader.h"
#include "graphar/api/high_level_writer.h"
#include "graphar/expression.h"

#include <catch2/catch_test_macros.hpp>

namespace graphar {
constexpr size_t expectedFemaleCount = 454;
constexpr size_t expectedMaleCount = 449;
constexpr size_t expectedTotalCount = 903;
TEST_CASE_METHOD(GlobalFixture, "Graph") {
  // read file and construct graph info
  std::string path =
      test_data_dir + "/ldbc_sample/parquet/ldbc_sample.graph.yml";
  auto maybe_graph_info = GraphInfo::Load(path);
  REQUIRE(maybe_graph_info.status().ok());
  auto graph_info = maybe_graph_info.value();

  SECTION("VerticesCollection") {
    // construct vertices collection
    std::string type = "person", property = "firstName";
    auto maybe_vertices_collection = VerticesCollection::Make(graph_info, type);
    REQUIRE(!maybe_vertices_collection.has_error());
    auto vertices = maybe_vertices_collection.value();
    auto count = 0;
    for (auto it = vertices->begin(); it != vertices->end(); ++it) {
      // access data through iterator directly
      std::cout << it.id() << ", id=" << it.property<int64_t>("id").value()
                << ", firstName="
                << it.property<std::string>("firstName").value() << std::endl;
      // access data through vertex
      auto vertex = *it;
      std::cout << vertex.id()
                << ", id=" << vertex.property<int64_t>("id").value()
                << ", firstName="
                << vertex.property<std::string>("firstName").value()
                << std::endl;
      // access data reference through vertex
      REQUIRE(vertex.property<int64_t>("id").value() ==
              vertex.property<const int64_t&>("id").value());
      REQUIRE(vertex.property<std::string>("firstName").value() ==
              vertex.property<const std::string&>("firstName").value());
      REQUIRE(vertex.property<const std::string&>("id").has_error());
      count++;
    }
    auto it_last = vertices->begin() + (count - 1);
    std::cout << it_last.id()
              << ", id=" << it_last.property<int64_t>("id").value()
              << ", firstName="
              << it_last.property<std::string>("firstName").value()
              << std::endl;
    auto it_begin = it_last + (1 - count);

    auto it = vertices->begin();
    it += (count - 1);
    REQUIRE(it.id() == it_last.id());
    REQUIRE(it.property<int64_t>("id").value() ==
            it_last.property<int64_t>("id").value());
    it += (1 - count);
    REQUIRE(it.id() == it_begin.id());
    REQUIRE(it.property<int64_t>("id").value() ==
            it_begin.property<int64_t>("id").value());
  }

  SECTION("FindOutOfRangeVertex") {
    auto maybe_vertices_collection =
        VerticesCollection::Make(graph_info, "person");
    REQUIRE(!maybe_vertices_collection.has_error());
    auto vertices = maybe_vertices_collection.value();
    REQUIRE(vertices->size() == expectedTotalCount);

    // ldbc_sample has 903 person vertices, so ids in [903, 1000) fall within
    // the last chunk but are out of range. Accessing them must return an error
    // instead of silently returning another vertex's data.
    std::vector<IdType> invalid_ids = {static_cast<IdType>(expectedTotalCount),
                                       999, 1024, -1};
    for (auto id : invalid_ids) {
      auto it = vertices->find(id);
      auto maybe_first_name = it.property<std::string>("firstName");
      REQUIRE(maybe_first_name.has_error());
      REQUIRE(maybe_first_name.error().IsIndexError());
      REQUIRE_THROWS_AS(*it, std::runtime_error);
    }

    // the last valid vertex id still works
    auto last = vertices->find(static_cast<IdType>(expectedTotalCount) - 1);
    auto maybe_last_name = last.property<std::string>("firstName");
    REQUIRE(maybe_last_name.has_value());
  }

  SECTION("VerticesCollectionFilterByLabel") {
    std::string path = test_data_dir + "/ldbc/parquet/" + "ldbc.graph.yml";
    auto maybe_graph_info = GraphInfo::Load(path);
    REQUIRE(maybe_graph_info.status().ok());
    auto graph_info = maybe_graph_info.value();

    auto vertex_info = graph_info->GetVertexInfo("organisation");
    REQUIRE(vertex_info != nullptr);

    auto labels = vertex_info->GetLabels();
    if (!labels.empty()) {
      auto vertices = std::make_shared<VerticesCollection>(
          vertex_info, graph_info->GetPrefix());

      auto maybe_filtered_ids =
          vertices->filter(std::vector<std::string>{labels[0]}, nullptr);
      REQUIRE(maybe_filtered_ids.status().ok());
      auto filtered_ids = maybe_filtered_ids.value();

      std::cout << "Filtered " << filtered_ids.size()
                << " vertices with label '" << labels[0] << "'" << std::endl;

      auto filtered_vertices = std::make_shared<VerticesCollection>(
          vertex_info, graph_info->GetPrefix(), true, filtered_ids);

      size_t count = 0;
      for (auto it = filtered_vertices->begin(); it != filtered_vertices->end();
           ++it) {
        // the dereferenced vertex must carry the real vertex id, not the
        // offset into the filtered result
        auto vertex = *it;
        REQUIRE(vertex.id() == it.id());
        REQUIRE(vertex.id() == filtered_ids[count]);
        count++;
      }
      REQUIRE(count == filtered_ids.size());
    }
  }

  SECTION("VerticesCollectionFilterByProperty") {
    auto vertex_info = graph_info->GetVertexInfo("person");
    REQUIRE(vertex_info != nullptr);

    auto vertices = std::make_shared<VerticesCollection>(
        vertex_info, graph_info->GetPrefix());
    REQUIRE(vertices->size() == expectedTotalCount);
    std::cout << "total size " << vertices->size() << std::endl;
    // filter female vertices
    auto filter_female =
        _Equal(_Property("gender"), _Literal(std::string("female")));
    std::vector<IdType> new_valid_chunk;
    auto maybe_filtered_female_ids =
        vertices->filter("gender", filter_female, &new_valid_chunk);
    REQUIRE(maybe_filtered_female_ids.status().ok());
    auto filtered_female_ids = maybe_filtered_female_ids.value();
    // filter male vertices
    auto filter_male =
        _Equal(_Property("gender"), _Literal(std::string("male")));
    auto maybe_filtered_male_ids =
        vertices->filter("gender", filter_male, &new_valid_chunk);
    REQUIRE(maybe_filtered_male_ids.status().ok());
    auto filtered_male_ids = maybe_filtered_male_ids.value();

    std::cout << "Filtered " << filtered_female_ids.size()
              << " vertices with gender='female'" << std::endl;
    std::cout << "Filtered " << filtered_male_ids.size()
              << " vertices with gender='male'" << std::endl;

    REQUIRE(filtered_female_ids.size() == expectedFemaleCount);
    REQUIRE(filtered_male_ids.size() == expectedMaleCount);
    REQUIRE(filtered_male_ids.size() + filtered_female_ids.size() ==
            expectedTotalCount);
  }

  SECTION("ListProperty") {
    // read file and construct graph info
    std::string path =
        test_data_dir +
        "/ldbc_sample/parquet/ldbc_sample_with_feature.graph.yml";
    auto maybe_graph_info = GraphInfo::Load(path);
    REQUIRE(maybe_graph_info.status().ok());
    auto graph_info = maybe_graph_info.value();
    std::string type = "person", list_property = "feature";
    auto maybe_vertices_collection = VerticesCollection::Make(graph_info, type);
    REQUIRE(!maybe_vertices_collection.has_error());
    auto vertices = maybe_vertices_collection.value();
    auto count = 0;
    auto vertex_info = graph_info->GetVertexInfo(type);
    auto data_type = vertex_info->GetPropertyType(list_property).value();
    REQUIRE(data_type->id() == Type::LIST);
    REQUIRE(data_type->value_type()->id() == Type::FLOAT);
    if (data_type->id() == Type::LIST &&
        data_type->value_type()->id() == Type::FLOAT) {
      for (auto it = vertices->begin(); it != vertices->end(); ++it) {
        auto vertex = *it;
        auto float_array = vertex.property<FloatArray>(list_property).value();
        for (size_t i = 0; i < float_array.size(); i++) {
          REQUIRE(float_array[i] == static_cast<float>(vertex.id()) + i);
        }
        count++;
      }
      REQUIRE(count == 903);
    }
  }

  SECTION("EdgesCollection") {
    std::string src_type = "person", edge_type = "knows", dst_type = "person";
    // iterate edges of vertex chunk 0
    auto expect =
        EdgesCollection::Make(graph_info, src_type, edge_type, dst_type,
                              AdjListType::ordered_by_source, 0, 1);
    REQUIRE(!expect.has_error());
    auto edges = expect.value();
    auto end = edges->end();
    size_t count = 0;
    for (auto it = edges->begin(); it != end; ++it) {
      // access data through iterator directly
      std::cout << "src=" << it.source() << ", dst=" << it.destination() << " ";
      // access data through edge
      auto edge = *it;
      REQUIRE(edge.source() == it.source());
      REQUIRE(edge.destination() == it.destination());
      std::cout << "creationDate="
                << edge.property<std::string>("creationDate").value()
                << std::endl;
      // access data reference through edge
      REQUIRE(edge.property<std::string>("creationDate").value() ==
              edge.property<const std::string&>("creationDate").value());
      REQUIRE(edge.property<const int64_t&>("creationDate").has_error());
      count++;
    }
    std::cout << "edge_count=" << count << std::endl;
    REQUIRE(edges->size() == count);

    // iterate edges of vertex chunk [2, 4)
    auto expect1 =
        EdgesCollection::Make(graph_info, src_type, edge_type, dst_type,
                              AdjListType::ordered_by_dest, 2, 4);
    REQUIRE(!expect1.has_error());
    auto edges1 = expect1.value();
    auto end1 = edges1->end();
    size_t count1 = 0;
    for (auto it = edges1->begin(); it != end1; ++it) {
      count1++;
    }
    std::cout << "edge_count=" << count1 << std::endl;
    REQUIRE(edges1->size() == count1);

    // iterate all edges
    auto expect2 =
        EdgesCollection::Make(graph_info, src_type, edge_type, dst_type,
                              AdjListType::ordered_by_source);
    REQUIRE(!expect2.has_error());
    auto& edges2 = expect2.value();
    auto end2 = edges2->end();
    size_t count2 = 0;
    for (auto it = edges2->begin(); it != end2; ++it) {
      auto edge = *it;
      std::cout << "src=" << edge.source() << ", dst=" << edge.destination()
                << std::endl;
      count2++;
    }
    std::cout << "edge_count=" << count2 << std::endl;
    REQUIRE(edges2->size() == count2);

    // empty collection
    auto expect3 =
        EdgesCollection::Make(graph_info, src_type, edge_type, dst_type,
                              AdjListType::unordered_by_source, 5, 5);
    REQUIRE(!expect2.has_error());
    auto edges3 = expect3.value();
    auto end3 = edges3->end();
    size_t count3 = 0;
    for (auto it = edges3->begin(); it != end3; ++it) {
      count3++;
    }
    std::cout << "edge_count=" << count3 << std::endl;
    REQUIRE(count3 == 0);
    REQUIRE(edges3->size() == 0);

    // invalid adjlist type
    auto expect4 =
        EdgesCollection::Make(graph_info, src_type, edge_type, dst_type,
                              AdjListType::unordered_by_dest);
    REQUIRE(expect4.status().IsInvalid());
  }

  SECTION("ValidateProperty") {
    // read file and construct graph info
    std::string path = test_data_dir + "/neo4j/MovieGraph.graph.yml";
    auto maybe_graph_info = GraphInfo::Load(path);
    REQUIRE(maybe_graph_info.status().ok());
    auto graph_info = maybe_graph_info.value();
    // get vertices collection
    std::string type = "Person", property = "born";
    auto maybe_vertices_collection = VerticesCollection::Make(graph_info, type);
    REQUIRE(!maybe_vertices_collection.has_error());
    auto vertices = maybe_vertices_collection.value();
    // the count of valid property value
    auto count = 0;
    for (auto it = vertices->begin(); it != vertices->end(); ++it) {
      // get a vertex and access its data
      auto vertex = *it;
      // property not exists
      REQUIRE_THROWS_AS(vertex.IsValid("bornn"), std::invalid_argument);
      if (vertex.IsValid(property)) {
        REQUIRE(vertex.property<int64_t>(property).value() != 0);
        count++;
      } else {
        std::cout << "the property is not valid" << std::endl;
      }
    }
    REQUIRE(count == 128);
    auto last_invalid_vertex = *(vertices->end() + -1);
    REQUIRE(last_invalid_vertex.property<int64_t>(property).has_error());

    // Movie.tagline is a nullable string property whose chunk contains a null
    // value, which should stay null instead of being read as an empty string
    auto movie_vertices = VerticesCollection::Make(graph_info, "Movie").value();
    int null_tagline_count = 0;
    for (auto it = movie_vertices->begin(); it != movie_vertices->end(); ++it) {
      auto vertex = *it;
      if (!vertex.IsValid("tagline")) {
        auto tagline = vertex.property<std::string>("tagline");
        REQUIRE(tagline.status().IsTypeError());
        null_tagline_count++;
      } else {
        REQUIRE(vertex.property<std::string>("tagline").has_value());
      }
    }
    REQUIRE(null_tagline_count == 1);
  }

  SECTION("EdgeIterator") {
    std::string src_type = "person", edge_type = "knows", dst_type = "person";
    auto expect =
        EdgesCollection::Make(graph_info, src_type, edge_type, dst_type,
                              AdjListType::ordered_by_source);
    REQUIRE(!expect.has_error());
    auto edges = expect.value();

    // Test iterator functionality
    auto begin = edges->begin();
    auto end = edges->end();
    size_t count = 0;

    // Iterate through first 2000 edges
    for (auto it = begin; it != end; ++it) {
      if (count >= 2000) {
        break;
      }
      count++;
      REQUIRE(it.source() >= 0);
      REQUIRE(it.destination() >= 0);
      REQUIRE(it.property<std::string>("creationDate").has_value());
    }
    REQUIRE(count == 2000);

    // Test skipping and iterating next 2000 edges
    auto begin2 = edges->begin();
    size_t i = 0;
    for (auto it = begin2; it != end; ++it, i++) {
      if (i < 2000) {
        continue;
      }
      if (i >= 4000) {
        break;
      }
      count++;
      REQUIRE(it.source() >= 0);
      REQUIRE(it.destination() >= 0);
      REQUIRE(it.property<std::string>("creationDate").has_value());
    }
    REQUIRE(count == 4000);

    // Test skipping and iterating next 2000 edges
    auto begin3 = edges->begin();
    size_t j = 0;
    for (auto it = begin3; it != end; ++it, j++) {
      if (j < 4000) {
        continue;
      }
      if (j >= 6000) {
        break;
      }
      count++;
      REQUIRE(it.source() >= 0);
      REQUIRE(it.destination() >= 0);
      REQUIRE(it.property<std::string>("creationDate").has_value());
    }
    REQUIRE(count == 6000);

    // Test iterating remaining edges
    auto begin4 = edges->begin();
    size_t k = 0;
    for (auto it = begin4; it != end; ++it, k++) {
      if (k < 6000) {
        continue;
      }
      count++;
      REQUIRE(it.source() >= 0);
      REQUIRE(it.destination() >= 0);
      REQUIRE(it.property<std::string>("creationDate").has_value());
    }

    // Verify total count matches collection size
    REQUIRE(count == edges->size());
    std::cout << "Total edge_count=" << count << std::endl;
  }

  SECTION("DateType") {
    std::string path_date =
        test_data_dir + "/ldbc_sample/parquet/ldbc_sample_date.graph.yml";
    auto maybe_graph_info_date = GraphInfo::Load(path_date);
    REQUIRE(maybe_graph_info_date.status().ok());
    auto graph_info_date = maybe_graph_info_date.value();
    std::string src_type = "person", edge_type = "knows-date",
                dst_type = "person";
    auto expect =
        EdgesCollection::Make(graph_info_date, src_type, edge_type, dst_type,
                              AdjListType::ordered_by_source);
    REQUIRE(!expect.has_error());
    auto edges = expect.value();

    // Expected values for the first ten creationDate-date entries
    int32_t expected_dates[10] = {14820, 15442, 14909, 15182, 15141,
                                  15058, 15155, 15135, 15364, 15455};
    size_t count = 0;
    for (auto it = edges->begin(); it != edges->end() && count < 10;
         ++it, ++count) {
      auto date_val = it.property<int32_t>("creationDate-date");
      REQUIRE(date_val.has_value());
      REQUIRE(date_val.value() == expected_dates[count]);
    }
    REQUIRE(count == 10);
    std::cout << "DateType edge_count=" << count << std::endl;
  }

  SECTION("TimestampType") {
    std::string path_timestamp =
        test_data_dir + "/ldbc_sample/parquet/ldbc_sample_timestamp.graph.yml";
    auto maybe_graph_info_timestamp = GraphInfo::Load(path_timestamp);
    REQUIRE(maybe_graph_info_timestamp.status().ok());
    auto graph_info_timestamp = maybe_graph_info_timestamp.value();
    std::string src_type = "person", edge_type = "knows-timestamp",
                dst_type = "person";
    auto expect =
        EdgesCollection::Make(graph_info_timestamp, src_type, edge_type,
                              dst_type, AdjListType::ordered_by_source);
    REQUIRE(!expect.has_error());
    auto edges = expect.value();

    // Expected values for the first ten creationDate-timestamp entries
    int64_t expected_timestamps[10] = {
        1280503193298LL, 1334239018931LL, 1288146786288LL, 1311781394869LL,
        1308223719623LL, 1301064563134LL, 1309416320777LL, 1307728039432LL,
        1327492287348LL, 1335389465259LL};
    size_t count = 0;
    for (auto it = edges->begin(); it != edges->end() && count < 10;
         ++it, ++count) {
      auto ts_val = it.property<int64_t>("creationDate-timestamp");
      REQUIRE(ts_val.has_value());
      REQUIRE(ts_val.value() == expected_timestamps[count]);
    }
    REQUIRE(count == 10);
    std::cout << "TimestampType edge_count=" << count << std::endl;
  }

  SECTION("HasLabel") {
    // Test hasLabel on organisation vertices which have labels
    std::string ldbc_path = test_data_dir + "/ldbc/parquet/ldbc.graph.yml";
    auto maybe_ldbc_graph_info = GraphInfo::Load(ldbc_path);
    REQUIRE(maybe_ldbc_graph_info.status().ok());
    auto ldbc_graph_info = maybe_ldbc_graph_info.value();

    // Get university vertices (filtered by label)
    auto result = VerticesCollection::verticesWithLabel(
        "university", ldbc_graph_info, "organisation");
    REQUIRE(!result.has_error());
    auto vertices = result.value();
    REQUIRE(vertices->size() > 0);

    // Iterate and verify hasLabel works correctly on filtered collection
    for (auto it = vertices->begin(); it != vertices->end(); ++it) {
      REQUIRE(it.id() >= 0);
      // the dereferenced vertex must carry the real vertex id
      auto vertex = *it;
      REQUIRE(vertex.id() == it.id());
      // university vertices should have label "university" as true
      auto has_university = it.hasLabel("university");
      REQUIRE(!has_university.has_error());
      REQUIRE(has_university.value());
      // university vertices should have label "company" as false
      auto has_company = it.hasLabel("company");
      REQUIRE(!has_company.has_error());
      REQUIRE(!has_company.value());
    }

    // out-of-range vertex id must propagate the label reader seek failure
    auto maybe_all_organisations =
        VerticesCollection::Make(ldbc_graph_info, "organisation");
    REQUIRE(!maybe_all_organisations.has_error());
    auto all_organisations = maybe_all_organisations.value();
    auto invalid_it =
        all_organisations->find(static_cast<IdType>(all_organisations->size()));
    auto maybe_has_label = invalid_it.hasLabel("university");
    REQUIRE(maybe_has_label.has_error());
    REQUIRE(maybe_has_label.error().IsIndexError());
    auto maybe_labels = invalid_it.label();
    REQUIRE(maybe_labels.has_error());
    REQUIRE(maybe_labels.error().IsIndexError());

    // end() and negative offsets on a filtered collection must return
    // IndexError rather than indexing outside filtered_ids_
    for (auto filtered_oob : {vertices->end(), vertices->begin() + (-1)}) {
      auto filtered_oob_has_label = filtered_oob.hasLabel("university");
      REQUIRE(filtered_oob_has_label.has_error());
      REQUIRE(filtered_oob_has_label.error().IsIndexError());
      auto filtered_oob_labels = filtered_oob.label();
      REQUIRE(filtered_oob_labels.has_error());
      REQUIRE(filtered_oob_labels.error().IsIndexError());
    }

    // vertex types without declared labels must return empty labels and
    // KeyError for hasLabel instead of dereferencing an uninitialized reader
    auto maybe_persons = VerticesCollection::Make(graph_info, "person");
    REQUIRE(!maybe_persons.has_error());
    auto persons = maybe_persons.value();
    auto person_it = persons->begin();
    auto person_labels = person_it.label();
    REQUIRE(!person_labels.has_error());
    REQUIRE(person_labels.value().empty());
    auto person_has_label = person_it.hasLabel("university");
    REQUIRE(person_has_label.has_error());
    REQUIRE(person_has_label.error().IsKeyError());

    auto person_end = persons->end();
    auto person_end_labels = person_end.label();
    REQUIRE(person_end_labels.has_error());
    REQUIRE(person_end_labels.error().IsIndexError());
    auto person_end_has_label = person_end.hasLabel("university");
    REQUIRE(person_end_has_label.has_error());
    REQUIRE(person_end_has_label.error().IsIndexError());

    // vertex types with neither property groups nor labels must still reject
    // negative and past-the-end offsets with IndexError
    const std::string bare_prefix = "/tmp/vertex_iter_no_props_no_labels/";
    std::filesystem::remove_all(bare_prefix);
    auto version = InfoVersion::Parse("gar/v1").value();
    auto bare_vertex_info =
        CreateVertexInfo("bare", 4, {}, {}, "vertex/bare/", version);
    REQUIRE(bare_vertex_info->IsValidated());
    std::string bare_base_dir;
    auto bare_fs = FileSystemFromUriOrPath(bare_prefix, &bare_base_dir).value();
    std::string bare_num_path =
        bare_base_dir + bare_vertex_info->GetVerticesNumFilePath().value();
    REQUIRE(bare_fs->WriteValueToFile<IdType>(3, bare_num_path).ok());
    auto bare_graph_info = CreateGraphInfo("bare_graph", {bare_vertex_info}, {},
                                           {}, bare_prefix, version);
    auto bare_vertices =
        VerticesCollection::Make(bare_graph_info, "bare").value();
    REQUIRE(bare_vertices->size() == 3);

    for (IdType valid_id : {IdType{0}, IdType{2}}) {
      auto valid_it = bare_vertices->find(valid_id);
      auto valid_labels = valid_it.label();
      REQUIRE(!valid_labels.has_error());
      REQUIRE(valid_labels.value().empty());
      auto valid_has_label = valid_it.hasLabel("x");
      REQUIRE(valid_has_label.has_error());
      REQUIRE(valid_has_label.error().IsKeyError());
    }

    for (auto invalid_bare_it :
         {bare_vertices->find(-1), bare_vertices->end(), bare_vertices->find(3),
          VertexIter(bare_vertex_info, bare_prefix, 3, {})}) {
      auto invalid_labels = invalid_bare_it.label();
      REQUIRE(invalid_labels.has_error());
      REQUIRE(invalid_labels.error().IsIndexError());
      auto invalid_has_label = invalid_bare_it.hasLabel("x");
      REQUIRE(invalid_has_label.has_error());
      REQUIRE(invalid_has_label.error().IsIndexError());
    }
    std::filesystem::remove_all(bare_prefix);
  }

  SECTION("FilterFilteredCollectionKeepsOrder") {
    std::string ldbc_path = test_data_dir + "/ldbc/parquet/ldbc.graph.yml";
    auto maybe_ldbc_graph_info = GraphInfo::Load(ldbc_path);
    REQUIRE(maybe_ldbc_graph_info.status().ok());
    auto ldbc_graph_info = maybe_ldbc_graph_info.value();

    auto maybe_universities = VerticesCollection::verticesWithLabel(
        "university", ldbc_graph_info, "organisation");
    REQUIRE(maybe_universities.status().ok());
    auto universities = maybe_universities.value();
    REQUIRE(universities->size() > 1);

    std::vector<IdType> first_ids;
    for (auto it = universities->begin(); it != universities->end(); ++it) {
      first_ids.push_back(it.id());
    }
    // The first filter must mark the collection filtered, otherwise size()
    // would return the unfiltered vertex count instead of filtered_ids_.
    REQUIRE(universities->size() == first_ids.size());
    REQUIRE(std::is_sorted(first_ids.begin(), first_ids.end()));

    // Filter the filtered collection again with the same label: the result
    // holds the same vertices and keeps the ascending order of the ids.
    auto maybe_again =
        VerticesCollection::verticesWithLabel("university", universities);
    REQUIRE(maybe_again.status().ok());
    auto again = maybe_again.value();
    REQUIRE(again->size() == universities->size());

    std::vector<IdType> second_ids;
    for (auto it = again->begin(); it != again->end(); ++it) {
      REQUIRE((*it).id() == it.id());
      REQUIRE(it.hasLabel("university").value());
      second_ids.push_back(it.id());
    }
    REQUIRE(second_ids == first_ids);

    // The multi-label overload on a filtered collection keeps the order too.
    auto maybe_multi = VerticesCollection::verticesWithMultipleLabels(
        {"university"}, universities);
    REQUIRE(maybe_multi.status().ok());
    std::vector<IdType> multi_ids;
    for (auto it = maybe_multi.value()->begin();
         it != maybe_multi.value()->end(); ++it) {
      multi_ids.push_back(it.id());
    }
    REQUIRE(multi_ids == first_ids);

    // A different predicate on the filtered collection yields a sorted subset.
    auto predicate = _LessThan(_Property("id"), _Literal<int64_t>(1600));
    auto maybe_early =
        VerticesCollection::verticesWithProperty("id", predicate, universities);
    REQUIRE(maybe_early.status().ok());
    std::vector<IdType> early_ids;
    for (auto it = maybe_early.value()->begin();
         it != maybe_early.value()->end(); ++it) {
      early_ids.push_back(it.id());
    }
    REQUIRE(early_ids.size() == 25);
    REQUIRE(std::is_sorted(early_ids.begin(), early_ids.end()));
    REQUIRE(std::includes(first_ids.begin(), first_ids.end(), early_ids.begin(),
                          early_ids.end()));
  }

  SECTION("ConsecutiveFiltersFromUnfilteredCollection") {
    std::string ldbc_path = test_data_dir + "/ldbc/parquet/ldbc.graph.yml";
    auto maybe_ldbc_graph_info = GraphInfo::Load(ldbc_path);
    REQUIRE(maybe_ldbc_graph_info.status().ok());
    auto ldbc_graph_info = maybe_ldbc_graph_info.value();

    auto maybe_all_organisations =
        VerticesCollection::Make(ldbc_graph_info, "organisation");
    REQUIRE(maybe_all_organisations.status().ok());

    // Applying the same property filter twice must keep the same vertices.
    auto predicate = _LessThan(_Property("id"), _Literal<int64_t>(1600));
    auto maybe_first = VerticesCollection::verticesWithProperty(
        "id", predicate, maybe_all_organisations.value());
    REQUIRE(maybe_first.status().ok());
    std::vector<IdType> first_ids;
    for (auto it = maybe_first.value()->begin();
         it != maybe_first.value()->end(); ++it) {
      first_ids.push_back(it.id());
    }
    REQUIRE(first_ids.size() == 1600);

    auto maybe_second = VerticesCollection::verticesWithProperty(
        "id", predicate, maybe_first.value());
    REQUIRE(maybe_second.status().ok());
    std::vector<IdType> second_ids;
    for (auto it = maybe_second.value()->begin();
         it != maybe_second.value()->end(); ++it) {
      second_ids.push_back(it.id());
    }
    REQUIRE(second_ids == first_ids);

    // Applying the same multi-label filter twice must keep the same vertices.
    auto maybe_first_label = VerticesCollection::verticesWithMultipleLabels(
        {"university"}, maybe_all_organisations.value());
    REQUIRE(maybe_first_label.status().ok());
    std::vector<IdType> first_label_ids;
    for (auto it = maybe_first_label.value()->begin();
         it != maybe_first_label.value()->end(); ++it) {
      first_label_ids.push_back(it.id());
    }
    REQUIRE(!first_label_ids.empty());

    auto maybe_second_label = VerticesCollection::verticesWithMultipleLabels(
        {"university"}, maybe_first_label.value());
    REQUIRE(maybe_second_label.status().ok());
    std::vector<IdType> second_label_ids;
    for (auto it = maybe_second_label.value()->begin();
         it != maybe_second_label.value()->end(); ++it) {
      second_label_ids.push_back(it.id());
    }
    REQUIRE(second_label_ids == first_label_ids);
  }
}

TEST_CASE("EdgeIteratorFullLastChunk") {
  const std::string prefix = "/tmp/edge_iterator_full_last_chunk/";
  std::filesystem::remove_all(prefix);
  const IdType chunk_size = 2, vertex_chunk_size = 2, vertex_num = 6;
  auto version = InfoVersion::Parse("gar/v1").value();
  auto edge_info = CreateEdgeInfo(
      "person", "knows", "person", chunk_size, vertex_chunk_size,
      vertex_chunk_size, true,
      {CreateAdjacentList(AdjListType::ordered_by_source, FileType::PARQUET)},
      {CreatePropertyGroup({Property("weight", int64())}, FileType::PARQUET)},
      "edge/person_knows_person/", version);
  auto vertex_info = CreateVertexInfo(
      "person", vertex_chunk_size,
      {CreatePropertyGroup({Property("id", int64(), true, false)},
                           FileType::PARQUET)},
      {}, "vertex/person/", version);
  auto graph_info = CreateGraphInfo("full_last_chunk", {vertex_info},
                                    {edge_info}, {}, prefix, version);

  std::vector<std::pair<IdType, IdType>> expected;
  SECTION("partitions of one and two full chunks before a partial one") {
    expected = {{0, 1}, {1, 2}, {2, 0}, {2, 1}, {3, 0}, {3, 5}, {4, 3}};
  }
  SECTION("the last partition ends with a full chunk") {
    expected = {{0, 1}, {2, 0}, {3, 1}, {4, 3}, {5, 0}};
  }

  auto builder =
      builder::EdgesBuilder::Make(edge_info, prefix,
                                  AdjListType::ordered_by_source, vertex_num)
          .value();
  for (const auto& [source, destination] : expected) {
    builder::Edge edge(source, destination);
    edge.AddProperty("weight", static_cast<int64_t>(source * 10 + destination));
    REQUIRE(builder->AddEdge(edge).ok());
  }
  REQUIRE(builder->Dump().ok());

  auto edges = EdgesCollection::Make(graph_info, "person", "knows", "person",
                                     AdjListType::ordered_by_source)
                   .value();
  REQUIRE(edges->size() == expected.size());
  std::vector<std::pair<IdType, IdType>> actual;
  auto end = edges->end();
  auto it = edges->begin();
  for (; it != end; ++it) {
    REQUIRE(actual.size() < expected.size());
    actual.emplace_back(it.source(), it.destination());
    REQUIRE(it.property<int64_t>("weight").value() ==
            it.source() * 10 + it.destination());
  }
  REQUIRE(actual == expected);
  // Incrementing past the end iterator must be a no-op.
  ++it;
  REQUIRE(it == end);
  ++it;
  REQUIRE(it == end);
}

TEST_CASE("OrderedEdgesCollectionChunkBoundary") {
  const std::string prefix = "/tmp/ordered_edges_collection_chunk_boundary/";
  std::filesystem::remove_all(prefix);
  // chunk size of 2 makes the range of vertex 0 end exactly at the chunk
  // boundary, and the ranges of vertex 2 and 5 span two chunks
  const IdType chunk_size = 2, vertex_chunk_size = 2, vertex_num = 6;
  auto version = InfoVersion::Parse("gar/v1").value();
  auto edge_info = CreateEdgeInfo(
      "person", "knows", "person", chunk_size, vertex_chunk_size,
      vertex_chunk_size, true,
      {CreateAdjacentList(AdjListType::ordered_by_source, FileType::PARQUET),
       CreateAdjacentList(AdjListType::ordered_by_dest, FileType::PARQUET)},
      {CreatePropertyGroup({Property("weight", int64())}, FileType::PARQUET)},
      "edge/person_knows_person/", version);
  auto vertex_info = CreateVertexInfo(
      "person", vertex_chunk_size,
      {CreatePropertyGroup({Property("id", int64(), true, false)},
                           FileType::PARQUET)},
      {}, "vertex/person/", version);
  auto graph_info = CreateGraphInfo("chunk_boundary", {vertex_info},
                                    {edge_info}, {}, prefix, version);

  // the ordered_by_source layout: vertex 0 owns the chunk 0, vertex 2 owns the
  // chunks 1 and 2, vertex 5 owns the chunks 3 and 4
  const std::vector<std::pair<IdType, IdType>> expected = {
      {0, 1}, {0, 2}, {2, 0}, {2, 1}, {2, 3}, {5, 0}, {5, 1}, {5, 2}, {5, 3}};
  // the reversed edges make the ordered_by_dest layout the same
  std::vector<std::pair<IdType, IdType>> reversed;
  for (const auto& [source, destination] : expected) {
    reversed.emplace_back(destination, source);
  }

  auto src_builder =
      builder::EdgesBuilder::Make(edge_info, prefix,
                                  AdjListType::ordered_by_source, vertex_num)
          .value();
  auto dst_builder =
      builder::EdgesBuilder::Make(edge_info, prefix,
                                  AdjListType::ordered_by_dest, vertex_num)
          .value();
  for (const auto& [source, destination] : expected) {
    builder::Edge edge(source, destination);
    edge.AddProperty("weight", static_cast<int64_t>(source * 10 + destination));
    REQUIRE(src_builder->AddEdge(edge).ok());
  }
  for (const auto& [source, destination] : reversed) {
    builder::Edge edge(source, destination);
    edge.AddProperty("weight", static_cast<int64_t>(source * 10 + destination));
    REQUIRE(dst_builder->AddEdge(edge).ok());
  }
  REQUIRE(src_builder->Dump().ok());
  REQUIRE(dst_builder->Dump().ok());

  auto check = [&](const std::shared_ptr<EdgesCollection>& edges, bool by_src,
                   IdType id, IdType steps, bool found_expected,
                   std::optional<IdType> expected_chunk,
                   std::optional<IdType> expected_offset) {
    // walk `steps` edges from the begin to get the `from` iterator
    auto from = edges->begin();
    for (IdType i = 0; i < steps; ++i) {
      ++from;
    }
    const IdType from_chunk = from.global_chunk_index();
    const IdType from_offset = from.cur_offset();

    auto it = from;
    bool found = by_src ? it.first_src(from, id) : it.first_dst(from, id);
    auto located =
        by_src ? edges->find_src(id, from) : edges->find_dst(id, from);
    REQUIRE(found == found_expected);
    REQUIRE((located != edges->end()) == found_expected);
    if (found_expected) {
      REQUIRE(it.global_chunk_index() == expected_chunk.value());
      REQUIRE(it.cur_offset() == expected_offset.value());
      REQUIRE(located.global_chunk_index() == expected_chunk.value());
      REQUIRE(located.cur_offset() == expected_offset.value());
      auto edge = *located;
      auto vertex_id = by_src ? edge.source() : edge.destination();
      REQUIRE(vertex_id == id);
    } else {
      // the failed search must not move the iterator, especially not fall back
      // before `from` at the chunk boundary
      REQUIRE(it.global_chunk_index() == from_chunk);
      REQUIRE(it.cur_offset() == from_offset);
    }
  };

  SECTION("ordered_by_source") {
    auto edges = EdgesCollection::Make(graph_info, "person", "knows", "person",
                                       AdjListType::ordered_by_source)
                     .value();
    REQUIRE(edges->size() == expected.size());
    // the range of vertex 0 ends at the chunk boundary
    check(edges, true, 0, 0, true, 0, 0);
    check(edges, true, 0, 1, true, 0, 1);
    // `from` is in the next vertex chunk, the search must fail without
    // falling back to the chunk 0
    check(edges, true, 0, 2, false, std::nullopt, std::nullopt);
    check(edges, true, 0, 5, false, std::nullopt, std::nullopt);
    // the range of vertex 2 spans the chunks 1 and 2, the offset is relative
    // to the vertex chunk so it is not reset when crossing the chunks
    check(edges, true, 2, 0, true, 1, 0);
    check(edges, true, 2, 2, true, 1, 0);
    check(edges, true, 2, 3, true, 1, 1);
    check(edges, true, 2, 4, true, 2, 2);
    check(edges, true, 2, 5, false, std::nullopt, std::nullopt);
    // the range of vertex 5 ends at the chunk boundary
    check(edges, true, 5, 5, true, 3, 0);
    check(edges, true, 5, 7, true, 4, 2);
    check(edges, true, 5, 8, true, 4, 3);
    check(edges, true, 5, 9, false, std::nullopt, std::nullopt);
    // vertices without edges or out of range
    check(edges, true, 1, 0, false, std::nullopt, std::nullopt);
    check(edges, true, 4, 0, false, std::nullopt, std::nullopt);
    check(edges, true, 6, 0, false, std::nullopt, std::nullopt);

    // only the vertex chunk 1 is valid in the collection
    auto partial =
        EdgesCollection::Make(graph_info, "person", "knows", "person",
                              AdjListType::ordered_by_source, 1, 2)
            .value();
    check(partial, true, 0, 0, false, std::nullopt, std::nullopt);
    check(partial, true, 2, 0, true, 1, 0);
    check(partial, true, 2, 2, true, 2, 2);
    check(partial, true, 5, 0, false, std::nullopt, std::nullopt);
  }

  SECTION("ordered_by_dest") {
    auto edges = EdgesCollection::Make(graph_info, "person", "knows", "person",
                                       AdjListType::ordered_by_dest)
                     .value();
    REQUIRE(edges->size() == reversed.size());
    check(edges, false, 0, 0, true, 0, 0);
    check(edges, false, 0, 2, false, std::nullopt, std::nullopt);
    check(edges, false, 2, 0, true, 1, 0);
    check(edges, false, 2, 4, true, 2, 2);
    check(edges, false, 5, 5, true, 3, 0);
    check(edges, false, 5, 7, true, 4, 2);
    check(edges, false, 5, 9, false, std::nullopt, std::nullopt);

    auto partial =
        EdgesCollection::Make(graph_info, "person", "knows", "person",
                              AdjListType::ordered_by_dest, 1, 2)
            .value();
    check(partial, false, 0, 0, false, std::nullopt, std::nullopt);
    check(partial, false, 2, 0, true, 1, 0);
    check(partial, false, 5, 0, false, std::nullopt, std::nullopt);
  }
}

TEST_CASE_METHOD(GlobalFixture, "EdgesCollectionWithInt32Offsets") {
  // the offset files of the neo4j sample graph store the offsets as int32
  std::string path = test_data_dir + "/neo4j/MovieGraph.graph.yml";
  auto maybe_graph_info = GraphInfo::Load(path);
  REQUIRE(maybe_graph_info.status().ok());
  auto graph_info = maybe_graph_info.value();

  SECTION("ordered_by_source") {
    auto edges = EdgesCollection::Make(graph_info, "Person", "DIRECTED",
                                       "Movie", AdjListType::ordered_by_source)
                     .value();
    for (IdType id : {4, 5}) {
      auto it = edges->begin();
      REQUIRE(it.first_src(edges->begin(), id));
      REQUIRE(it.source() == id);
      REQUIRE(it.destination() == 24);

      auto found = edges->find_src(id, edges->begin());
      REQUIRE(found != edges->end());
      REQUIRE(found.source() == id);
      REQUIRE(found.destination() == 24);
    }
  }

  SECTION("ordered_by_dest") {
    auto edges = EdgesCollection::Make(graph_info, "Person", "DIRECTED",
                                       "Movie", AdjListType::ordered_by_dest)
                     .value();
    for (IdType id : {0, 1}) {
      auto it = edges->begin();
      REQUIRE(it.first_dst(edges->begin(), id));
      REQUIRE(it.destination() == id);
      REQUIRE(it.source() == 5);

      auto found = edges->find_dst(id, edges->begin());
      REQUIRE(found != edges->end());
      REQUIRE(found.destination() == id);
      REQUIRE(found.source() == 5);
    }
  }
}

TEST_CASE("IteratorBoolProperty") {
  const std::string prefix = "/tmp/iterator_bool_property/";
  std::filesystem::remove_all(prefix);
  // more than 8 rows make the bit-packed boolean values span several bytes
  const IdType chunk_size = 5, vertex_num = 10;
  auto version = InfoVersion::Parse("gar/v1").value();
  auto edge_info = CreateEdgeInfo(
      "person", "knows", "person", chunk_size, chunk_size, chunk_size, true,
      {CreateAdjacentList(AdjListType::ordered_by_source, FileType::PARQUET)},
      {CreatePropertyGroup({Property("flag", boolean())}, FileType::PARQUET)},
      "edge/person_knows_person/", version);
  auto vertex_info = CreateVertexInfo(
      "person", chunk_size,
      {CreatePropertyGroup({Property("id", int64(), true, false)},
                           FileType::PARQUET),
       CreatePropertyGroup({Property("flag", boolean())}, FileType::PARQUET)},
      {}, "vertex/person/", version);
  auto graph_info = CreateGraphInfo("bool_property", {vertex_info}, {edge_info},
                                    {}, prefix, version);

  std::vector<bool> vertex_flags, edge_flags;
  for (IdType id = 0; id < vertex_num; ++id) {
    vertex_flags.push_back(id % 3 == 0);
    edge_flags.push_back(id % 2 == 1);
  }

  auto vertex_builder =
      builder::VerticesBuilder::Make(vertex_info, prefix).value();
  for (IdType id = 0; id < vertex_num; ++id) {
    builder::Vertex vertex;
    vertex.AddProperty("id", static_cast<int64_t>(id));
    bool flag = vertex_flags[id];
    vertex.AddProperty("flag", flag);
    REQUIRE(vertex_builder->AddVertex(vertex).ok());
  }
  REQUIRE(vertex_builder->Dump().ok());

  auto edge_builder =
      builder::EdgesBuilder::Make(edge_info, prefix,
                                  AdjListType::ordered_by_source, vertex_num)
          .value();
  for (IdType id = 0; id < vertex_num; ++id) {
    builder::Edge edge(id, (id + 3) % vertex_num);
    bool flag = edge_flags[id];
    edge.AddProperty("flag", flag);
    REQUIRE(edge_builder->AddEdge(edge).ok());
  }
  REQUIRE(edge_builder->Dump().ok());

  auto vertices = VerticesCollection::Make(graph_info, "person").value();
  REQUIRE(vertices->size() == vertex_num);
  IdType id = 0;
  for (auto it = vertices->begin(); it != vertices->end(); ++it, ++id) {
    REQUIRE(it.id() == id);
    REQUIRE(it.property<bool>("flag").value() == vertex_flags[id]);
  }

  auto edges = EdgesCollection::Make(graph_info, "person", "knows", "person",
                                     AdjListType::ordered_by_source)
                   .value();
  REQUIRE(edges->size() == vertex_num);
  id = 0;
  for (auto it = edges->begin(); it != edges->end(); ++it, ++id) {
    REQUIRE(it.source() == id);
    REQUIRE(it.property<bool>("flag").value() == edge_flags[id]);
  }
}
}  // namespace graphar
