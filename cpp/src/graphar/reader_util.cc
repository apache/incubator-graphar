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
#include <map>

#ifdef ARROW_ORC
#include "arrow/adapters/orc/adapter.h"
#include "arrow/util/config.h"
#endif
#include "arrow/api.h"
#include "arrow/compute/api.h"
#include "arrow/csv/api.h"
#include "arrow/filesystem/api.h"
#include "arrow/io/api.h"
#include "parquet/arrow/reader.h"

#include "graphar/expression.h"
#include "graphar/filesystem.h"
#include "graphar/general_params.h"
#include "graphar/graph_info.h"
#include "graphar/reader_util.h"
#include "graphar/types.h"
#include "graphar/util.h"

namespace graphar::util {

namespace {

Result<std::shared_ptr<arrow::Int64Array>> ReadOffsetArray(
    const std::shared_ptr<FileSystem>& fs, const std::string& path,
    FileType file_type, IdType offset_in_file, IdType num_offsets) noexcept {
  GAR_ASSIGN_OR_RAISE(auto table, fs->ReadFileToTable(path, file_type));
  if (table->num_columns() == 0) {
    return Status::Invalid("The offset file ", path, " has no columns.");
  }
  auto offset_column = table->column(0);
  auto offset_type = offset_column->type()->id();
  // Older files (e.g., the ones written by Spark) store the offsets as int32.
  if (offset_type != arrow::Type::INT64 && offset_type != arrow::Type::INT32) {
    return Status::TypeError("The offset column of ", path,
                             " must be int64 or int32, but got ",
                             offset_column->type()->ToString());
  }
  if (offset_in_file < 0 || num_offsets < 0 ||
      offset_in_file > offset_column->length() ||
      num_offsets > offset_column->length() - offset_in_file) {
    return Status::IndexError("The offset file ", path, " has ",
                              offset_column->length(), " rows, but ",
                              num_offsets, " offsets from row ", offset_in_file,
                              " are requested.");
  }
  // The column may consist of several chunks (e.g., a Parquet file with
  // several row groups) and the requested offsets may lie in different chunks.
  GAR_ASSIGN_OR_RAISE(auto combined,
                      util::CombineChunkedArray(
                          offset_column->Slice(offset_in_file, num_offsets)));
  if (offset_type == arrow::Type::INT32) {
    GAR_RETURN_NOT_OK(EnsureComputeInitialized());
    GAR_RETURN_ON_ARROW_ERROR_AND_ASSIGN(
        combined, arrow::compute::Cast(*combined, arrow::int64()));
  }
  return std::static_pointer_cast<arrow::Int64Array>(combined);
}

Result<std::shared_ptr<arrow::Int64Array>> ReadNeighborArray(
    const std::shared_ptr<FileSystem>& fs, const std::string& path,
    FileType file_type, const std::string& column_name, IdType row_begin,
    IdType row_end) noexcept {
  std::shared_ptr<arrow::ChunkedArray> neighbor_column;
  if (file_type == FileType::PARQUET) {
    GAR_ASSIGN_OR_RAISE(
        auto table, fs->ReadFileToTable(path, file_type,
                                        std::vector<std::string>{column_name}));
    if (table->num_columns() != 1) {
      return Status::Invalid("The adjacency list file ", path,
                             " has no column ", column_name, ".");
    }
    neighbor_column = table->column(0);
  } else {
    GAR_ASSIGN_OR_RAISE(auto table, fs->ReadFileToTable(path, file_type));
    neighbor_column = table->GetColumnByName(column_name);
    if (neighbor_column == nullptr) {
      return Status::Invalid("The adjacency list file ", path,
                             " has no column ", column_name, ".");
    }
  }
  if (neighbor_column->type()->id() != arrow::Type::INT64) {
    return Status::TypeError("The column ", column_name, " of ", path,
                             " must be int64, but got ",
                             neighbor_column->type()->ToString());
  }
  if (row_begin < 0 || row_end < row_begin ||
      row_end > neighbor_column->length()) {
    return Status::IndexError("The adjacency list file ", path, " has ",
                              neighbor_column->length(), " rows, but rows [",
                              row_begin, ", ", row_end, ") are requested.");
  }
  // The column may consist of several chunks (e.g., a Parquet file with
  // several row groups) and the requested rows may lie in different chunks.
  GAR_ASSIGN_OR_RAISE(auto combined,
                      util::CombineChunkedArray(neighbor_column->Slice(
                          row_begin, row_end - row_begin)));
  return std::static_pointer_cast<arrow::Int64Array>(combined);
}

struct NeighborRequest {
  IdType begin;
  IdType end;
  const std::vector<size_t>* positions;
};

// The resolved payload files and parameters shared by the helpers below.
struct NeighborReadContext {
  std::shared_ptr<EdgeInfo> edge_info;
  std::shared_ptr<FileSystem> fs;
  std::string out_prefix;
  AdjListType adj_list_type;
  FileType file_type;
  std::string neighbor_column;
  IdType vertex_chunk_size;
  IdType edge_chunk_size;
};

Status ValidateOrderedAdjListType(AdjListType adj_list_type) noexcept {
  if (adj_list_type != AdjListType::ordered_by_source &&
      adj_list_type != AdjListType::ordered_by_dest) {
    return Status::Invalid(
        "The adj list type has to be ordered_by_source or ordered_by_dest, but "
        "got ",
        std::string(AdjListTypeToString(adj_list_type)));
  }
  return Status::OK();
}

// Resolves the payload files of the requested layout and checks every vertex
// id against the vertex count, so no offset or adjacency chunk is read for an
// invalid request.
Result<NeighborReadContext> MakeNeighborReadContext(
    const std::shared_ptr<EdgeInfo>& edge_info, const std::string& prefix,
    AdjListType adj_list_type, const std::vector<IdType>& vids) noexcept {
  if (edge_info == nullptr) {
    return Status::Invalid("The edge info is null.");
  }
  if (!edge_info->HasAdjacentListType(adj_list_type)) {
    return Status::KeyError(
        "The adjacent list type ", AdjListTypeToString(adj_list_type),
        " doesn't exist in edge ", edge_info->GetEdgeType(), ".");
  }
  auto adjacent_list = edge_info->GetAdjacentList(adj_list_type);
  if (adjacent_list == nullptr) {
    return Status::Invalid("The adjacent list is not set for adj list type ",
                           std::string(AdjListTypeToString(adj_list_type)));
  }
  IdType vertex_chunk_size = adj_list_type == AdjListType::ordered_by_source
                                 ? edge_info->GetSrcChunkSize()
                                 : edge_info->GetDstChunkSize();
  if (vertex_chunk_size <= 0) {
    return Status::Invalid(
        "Invalid vertex chunk size ", vertex_chunk_size, " for adj list type ",
        std::string(AdjListTypeToString(adj_list_type)), ".");
  }
  IdType edge_chunk_size = edge_info->GetChunkSize();
  if (edge_chunk_size <= 0) {
    return Status::Invalid("Invalid edge chunk size ", edge_chunk_size,
                           " for edge ", edge_info->GetEdgeType(), ".");
  }

  std::string out_prefix;
  GAR_ASSIGN_OR_RAISE(auto fs, FileSystemFromUriOrPath(prefix, &out_prefix));
  GAR_ASSIGN_OR_RAISE(auto vertex_num_file_suffix,
                      edge_info->GetVerticesNumFilePath(adj_list_type));
  std::string vertex_num_file_path = out_prefix + vertex_num_file_suffix;
  GAR_ASSIGN_OR_RAISE(auto vertex_num,
                      fs->ReadFileToValue<IdType>(vertex_num_file_path));
  if (vertex_num < 0) {
    return Status::Invalid("Invalid vertex count ", vertex_num, " in ",
                           vertex_num_file_path, ".");
  }
  // Check every requested vertex before any offset or adjacency chunk is
  // read.
  for (auto vid : vids) {
    if (vid >= vertex_num) {
      return Status::IndexError(
          "The vertex id ", vid, " exceeds the vertex count ", vertex_num,
          " of edge ", edge_info->GetEdgeType(), " of adj list type ",
          AdjListTypeToString(adj_list_type), ".");
    }
  }
  return NeighborReadContext{edge_info,
                             fs,
                             out_prefix,
                             adj_list_type,
                             adjacent_list->GetFileType(),
                             adj_list_type == AdjListType::ordered_by_source
                                 ? GeneralParams::kDstIndexCol
                                 : GeneralParams::kSrcIndexCol,
                             vertex_chunk_size,
                             edge_chunk_size};
}

// Reads the offsets bounding the requested vertices of one vertex chunk in a
// single read, and returns one request per vertex with a non-empty neighbor
// range. The neighbor vectors of the requested positions are reserved here.
Result<std::vector<NeighborRequest>> ReadChunkRequests(
    const NeighborReadContext& ctx, IdType vertex_chunk_index,
    const std::vector<std::pair<IdType, const std::vector<size_t>*>>&
        chunk_vids,
    std::vector<std::vector<IdType>>* neighbors) noexcept {
  IdType chunk_start = vertex_chunk_index * ctx.vertex_chunk_size;
  IdType first_vid = chunk_vids.front().first;
  IdType last_vid = chunk_vids.back().first;

  // Rows [first_vid, last_vid] bound all the requested vertices of this
  // chunk, i.e. last_vid - first_vid + 2 offsets.
  GAR_ASSIGN_OR_RAISE(auto offset_file_path,
                      ctx.edge_info->GetAdjListOffsetFilePath(
                          vertex_chunk_index, ctx.adj_list_type));
  std::string offset_path = ctx.out_prefix + offset_file_path;
  GAR_ASSIGN_OR_RAISE(
      auto offsets,
      ReadOffsetArray(ctx.fs, offset_path, ctx.file_type,
                      first_vid - chunk_start, last_vid - first_vid + 2));

  std::vector<NeighborRequest> requests;
  requests.reserve(chunk_vids.size());
  for (const auto& item : chunk_vids) {
    IdType vid = item.first;
    IdType row = vid - first_vid;
    IdType begin = offsets->Value(row);
    IdType end = offsets->Value(row + 1);
    if (begin < 0 || end < begin) {
      return Status::Invalid("The offsets decrease at vertex ", vid,
                             " in offset file ", offset_path, ".");
    }
    if (begin == end) {
      continue;
    }
    for (size_t pos : *item.second) {
      (*neighbors)[pos].reserve(static_cast<size_t>(end - begin));
    }
    requests.push_back({begin, end, item.second});
  }
  return requests;
}

// Reads the adjacency chunks of a run of requested vertices whose neighbor
// ranges are contiguous, and hands every row to the member it belongs to.
Status ReadNeighborRun(const NeighborReadContext& ctx,
                       IdType vertex_chunk_index,
                       const std::vector<NeighborRequest>& run,
                       std::vector<std::vector<IdType>>* neighbors) noexcept {
  if (run.empty()) {
    return Status::OK();
  }
  IdType run_begin = run.front().begin;
  IdType run_end = run.back().end;
  IdType first_edge_chunk = run_begin / ctx.edge_chunk_size;
  IdType last_edge_chunk = (run_end - 1) / ctx.edge_chunk_size;
  size_t member = 0;
  IdType remaining = run.front().end - run.front().begin;
  for (IdType edge_chunk_index = first_edge_chunk;
       edge_chunk_index <= last_edge_chunk; ++edge_chunk_index) {
    IdType chunk_offset = edge_chunk_index * ctx.edge_chunk_size;
    IdType row_begin = run_begin > chunk_offset ? run_begin - chunk_offset : 0;
    IdType row_end = std::min(run_end - chunk_offset, ctx.edge_chunk_size);
    GAR_ASSIGN_OR_RAISE(
        auto chunk_file_path,
        ctx.edge_info->GetAdjListFilePath(vertex_chunk_index, edge_chunk_index,
                                          ctx.adj_list_type));
    std::string path = ctx.out_prefix + chunk_file_path;
    GAR_ASSIGN_OR_RAISE(
        auto chunk_neighbors,
        ReadNeighborArray(ctx.fs, path, ctx.file_type, ctx.neighbor_column,
                          row_begin, row_end));
    for (IdType i = 0; i < chunk_neighbors->length(); ++i) {
      while (remaining == 0 && member + 1 < run.size()) {
        ++member;
        remaining = run[member].end - run[member].begin;
      }
      if (remaining == 0) {
        return Status::Invalid("The adjacency chunks of vertex chunk ",
                               vertex_chunk_index,
                               " have more rows than the offsets allow.");
      }
      if (chunk_neighbors->IsNull(i)) {
        return Status::Invalid("The column ", ctx.neighbor_column, " of ", path,
                               " has a null value at row ", row_begin + i, ".");
      }
      IdType neighbor = chunk_neighbors->Value(i);
      if (neighbor < 0) {
        return Status::Invalid("Invalid neighbor id ", neighbor,
                               " in adjacency list file ", path, ".");
      }
      for (size_t pos : *run[member].positions) {
        (*neighbors)[pos].push_back(neighbor);
      }
      --remaining;
    }
  }
  if (remaining != 0 || member + 1 != run.size()) {
    return Status::Invalid("The adjacency chunks of vertex chunk ",
                           vertex_chunk_index,
                           " have fewer rows than the offsets require.");
  }
  return Status::OK();
}

// Reads the neighbor ranges of all the requested vertices of one vertex
// chunk: contiguous ranges are merged into runs and each run is read once.
Status ReadChunkNeighbors(
    const NeighborReadContext& ctx, IdType vertex_chunk_index,
    const std::vector<std::pair<IdType, const std::vector<size_t>*>>&
        chunk_vids,
    std::vector<std::vector<IdType>>* neighbors) noexcept {
  GAR_ASSIGN_OR_RAISE(auto requests, ReadChunkRequests(ctx, vertex_chunk_index,
                                                       chunk_vids, neighbors));
  std::vector<NeighborRequest> run;
  for (const auto& request : requests) {
    if (!run.empty() && request.begin != run.back().end) {
      GAR_RETURN_NOT_OK(
          ReadNeighborRun(ctx, vertex_chunk_index, run, neighbors));
      run.clear();
    }
    run.push_back(request);
  }
  return ReadNeighborRun(ctx, vertex_chunk_index, run, neighbors);
}

}  // namespace

/**
 * @brief Checks whether the property names in the FilterOptions match the
 * properties in the property group
 *
 * @param filter_options filter options
 * @param property_group property group
 * @return Status error if the property names in the FilterOptions do not match
 */
Status CheckFilterOptions(
    const FilterOptions& filter_options,
    const std::shared_ptr<PropertyGroup>& property_group) noexcept {
  GAR_RETURN_NOT_OK(EnsureComputeInitialized());
  if (filter_options.filter) {
    GAR_ASSIGN_OR_RAISE(auto filter, filter_options.filter->Evaluate());
    for (const auto& field : arrow::compute::FieldsInExpression(filter)) {
      auto property_name = *field.name();
      if (!property_group->HasProperty(property_name)) {
        return Status::Invalid(
            property_name, " in the filter does not match the property group: ",
            property_group);
      }
    }
  }
  if (filter_options.columns.has_value()) {
    for (const auto& col : filter_options.columns.value().get()) {
      if (!property_group->HasProperty(col)) {
        return Status::Invalid(
            col, " in the columns does not match the property group: ",
            property_group);
      }
    }
  }
  return Status::OK();
}

/**
 * @brief parse the vertex id to related adj list offset
 *
 * @param edge_info edge info
 * @param prefix prefix of the payload files
 * @param adj_list_type adj list type to find the offset
 * @param vid vertex id
 *
 * @return tuple of <begin offset, end offset>
 */
Result<std::pair<IdType, IdType>> GetAdjListOffsetOfVertex(
    const std::shared_ptr<EdgeInfo>& edge_info, const std::string& prefix,
    AdjListType adj_list_type, IdType vid) noexcept {
  // get the adj list offset of id
  IdType vertex_chunk_size;
  if (adj_list_type == AdjListType::ordered_by_source) {
    vertex_chunk_size = edge_info->GetSrcChunkSize();
  } else if (adj_list_type == AdjListType::ordered_by_dest) {
    vertex_chunk_size = edge_info->GetDstChunkSize();
  } else {
    return Status::Invalid(
        "The adj list type has to be ordered_by_source or ordered_by_dest, but "
        "got ",
        std::string(AdjListTypeToString(adj_list_type)));
  }

  IdType offset_chunk_index = vid / vertex_chunk_size;
  IdType offset_in_file = vid % vertex_chunk_size;
  GAR_ASSIGN_OR_RAISE(
      auto offset_file_path,
      edge_info->GetAdjListOffsetFilePath(offset_chunk_index, adj_list_type));
  auto adjacent_list = edge_info->GetAdjacentList(adj_list_type);
  if (adjacent_list == nullptr) {
    return Status::Invalid("The adjacent list is not set for adj list type ",
                           std::string(AdjListTypeToString(adj_list_type)));
  }
  std::string out_prefix;
  GAR_ASSIGN_OR_RAISE(auto fs, FileSystemFromUriOrPath(prefix, &out_prefix));
  auto file_type = adjacent_list->GetFileType();
  std::string path = out_prefix + offset_file_path;
  GAR_ASSIGN_OR_RAISE(auto array,
                      ReadOffsetArray(fs, path, file_type, offset_in_file, 2));
  return std::make_pair(static_cast<IdType>(array->Value(0)),
                        static_cast<IdType>(array->Value(1)));
}

Status ResolveVertexSeek(const std::shared_ptr<EdgeInfo>& edge_info,
                         AdjListType adj_list_type, const std::string& prefix,
                         IdType id, bool seek_src, IdType vertex_chunk_num,
                         IdType current_vertex_chunk_index,
                         IdType current_chunk_num,
                         EdgeChunkPosition* out) noexcept {
  if (seek_src) {
    if (adj_list_type != AdjListType::unordered_by_source &&
        adj_list_type != AdjListType::ordered_by_source) {
      return Status::Invalid("The seek_src operation is invalid in edge ",
                             edge_info->GetEdgeType(), " reader with ",
                             AdjListTypeToString(adj_list_type), " type.");
    }
  } else if (adj_list_type != AdjListType::unordered_by_dest &&
             adj_list_type != AdjListType::ordered_by_dest) {
    return Status::Invalid("The seek_dst operation is invalid in edge ",
                           edge_info->GetEdgeType(), " reader with ",
                           AdjListTypeToString(adj_list_type), " type.");
  }

  const IdType vertex_chunk_size =
      seek_src ? edge_info->GetSrcChunkSize() : edge_info->GetDstChunkSize();
  const IdType new_vertex_chunk_index = id / vertex_chunk_size;
  if (id < 0 || new_vertex_chunk_index >= vertex_chunk_num) {
    return Status::IndexError(
        "The ", seek_src ? "source" : "destination", " internal id ", id,
        " is out of range [0,", vertex_chunk_size * vertex_chunk_num,
        ") of edge ", edge_info->GetEdgeType(), " reader.");
  }

  IdType chunk_num = current_chunk_num;
  if (current_chunk_num < 0 ||
      current_vertex_chunk_index != new_vertex_chunk_index) {
    GAR_ASSIGN_OR_RAISE(chunk_num,
                        GetEdgeChunkNum(prefix, edge_info, adj_list_type,
                                        new_vertex_chunk_index));
  }
  IdType edge_offset = 0;  // unordered adj lists start from the first chunk
  if (adj_list_type == AdjListType::ordered_by_source ||
      adj_list_type == AdjListType::ordered_by_dest) {
    GAR_ASSIGN_OR_RAISE(auto range, GetAdjListOffsetOfVertex(
                                        edge_info, prefix, adj_list_type, id));
    edge_offset = range.first;
  }
  const IdType chunk_size = edge_info->GetChunkSize();
  if (edge_offset < 0 || edge_offset / chunk_size >= chunk_num) {
    return Status::IndexError("The edge offset ", edge_offset, " of ",
                              seek_src ? "source" : "destination",
                              " internal id ", id, " is out of range [0,",
                              chunk_size * chunk_num,
                              "), edge type: ", edge_info->GetEdgeType());
  }
  *out = EdgeChunkPosition{new_vertex_chunk_index, edge_offset / chunk_size,
                           chunk_num, edge_offset};
  return Status::OK();
}

Status ResolveNextEdgeChunkPosition(const std::shared_ptr<EdgeInfo>& edge_info,
                                    AdjListType adj_list_type,
                                    const std::string& prefix,
                                    const EdgeChunkPosition& current,
                                    IdType vertex_chunk_num,
                                    EdgeChunkPosition* out) noexcept {
  IdType chunk_index = current.chunk_index + 1;
  IdType vertex_chunk_index = current.vertex_chunk_index;
  IdType chunk_num = current.chunk_num;
  if (chunk_num < 0) {
    GAR_ASSIGN_OR_RAISE(
        chunk_num,
        GetEdgeChunkNum(prefix, edge_info, adj_list_type, vertex_chunk_index));
  }
  while (chunk_index >= chunk_num) {
    ++vertex_chunk_index;
    if (vertex_chunk_index >= vertex_chunk_num) {
      return Status::IndexError(
          "vertex chunk index ", vertex_chunk_index,
          " is out-of-bounds for vertex chunk num ", vertex_chunk_num,
          ", edge type: ", edge_info->GetEdgeType(), ", of adj list type ",
          AdjListTypeToString(adj_list_type), ".");
    }
    chunk_index = 0;
    GAR_ASSIGN_OR_RAISE(
        chunk_num,
        GetEdgeChunkNum(prefix, edge_info, adj_list_type, vertex_chunk_index));
  }
  *out = EdgeChunkPosition{vertex_chunk_index, chunk_index, chunk_num,
                           chunk_index * edge_info->GetChunkSize()};
  return Status::OK();
}

Status ResolveChunkSeek(IdType position, IdType chunk_size, IdType chunk_num,
                        const std::string& label, const std::string& context,
                        ChunkPosition* out, IdType position_limit) noexcept {
  const IdType limit =
      position_limit < 0 ? chunk_size * chunk_num : position_limit;
  if (position < 0 || position >= limit) {
    return Status::IndexError("The ", label, " ", position,
                              " is out of range [0,", limit, ")", context);
  }
  *out = ChunkPosition{position / chunk_size, chunk_num, position};
  return Status::OK();
}

Status ResolveNextChunkPosition(const ChunkPosition& current, IdType chunk_size,
                                const std::string& context,
                                ChunkPosition* out) noexcept {
  IdType chunk_index = current.chunk_index + 1;
  if (chunk_index >= current.chunk_num) {
    return Status::IndexError("vertex chunk index ", chunk_index,
                              " is out-of-bounds for chunk num ",
                              current.chunk_num, context);
  }
  *out =
      ChunkPosition{chunk_index, current.chunk_num, chunk_index * chunk_size};
  return Status::OK();
}

Status ResolveEdgeOffsetSeek(const std::shared_ptr<EdgeInfo>& edge_info,
                             AdjListType adj_list_type,
                             const std::string& prefix, IdType offset,
                             IdType vertex_chunk_index,
                             IdType current_chunk_num,
                             EdgeChunkPosition* out) noexcept {
  IdType chunk_num = current_chunk_num;
  if (chunk_num < 0) {
    GAR_ASSIGN_OR_RAISE(
        chunk_num,
        GetEdgeChunkNum(prefix, edge_info, adj_list_type, vertex_chunk_index));
  }
  ChunkPosition resolved;
  GAR_RETURN_NOT_OK(ResolveChunkSeek(
      offset, edge_info->GetChunkSize(), chunk_num, "edge offset",
      ", edge type: " + edge_info->GetEdgeType(), &resolved));
  *out = EdgeChunkPosition{vertex_chunk_index, resolved.chunk_index,
                           resolved.chunk_num, offset};
  return Status::OK();
}

Status ResolveEdgeChunkIndexSeek(
    const std::shared_ptr<EdgeInfo>& edge_info, AdjListType adj_list_type,
    const std::string& prefix, IdType vertex_chunk_index, IdType chunk_index,
    IdType vertex_chunk_num, const EdgeChunkPosition& current,
    const std::string& context, bool* chunk_changed,
    EdgeChunkPosition* out) noexcept {
  if (vertex_chunk_index < 0 || vertex_chunk_index >= vertex_chunk_num) {
    return Status::IndexError("vertex chunk index ", vertex_chunk_index,
                              " is out-of-bounds for vertex chunk num ",
                              vertex_chunk_num, context);
  }
  const bool vertex_chunk_changed =
      current.chunk_num < 0 || current.vertex_chunk_index != vertex_chunk_index;
  if (chunk_changed != nullptr) {
    *chunk_changed = vertex_chunk_changed;
  }
  IdType chunk_num = current.chunk_num;
  if (vertex_chunk_changed) {
    GAR_ASSIGN_OR_RAISE(
        chunk_num,
        GetEdgeChunkNum(prefix, edge_info, adj_list_type, vertex_chunk_index));
  }
  if (chunk_index < 0 || chunk_index >= chunk_num) {
    return Status::IndexError(
        "The edge chunk index ", chunk_index, " is out of range [0,", chunk_num,
        "), edge type: ", edge_info->GetEdgeType(), context);
  }
  const IdType edge_offset = chunk_index == current.chunk_index
                                 ? current.edge_offset
                                 : chunk_index * edge_info->GetChunkSize();
  *out = EdgeChunkPosition{vertex_chunk_index, chunk_index, chunk_num,
                           edge_offset};
  return Status::OK();
}

/**
 * @brief Get the degrees of the vertices in the range [begin, end).
 *
 * @param edge_info edge info
 * @param prefix prefix of the payload files
 * @param adj_list_type adj list type, must be ordered_by_source or
 *        ordered_by_dest
 * @param begin the first vertex id of the range (inclusive)
 * @param end the vertex id after the last one of the range (exclusive)
 *
 * @return the degree of each vertex in the range, indexed from begin
 */
Result<std::vector<IdType>> GetVertexDegrees(
    const std::shared_ptr<EdgeInfo>& edge_info, const std::string& prefix,
    AdjListType adj_list_type, IdType begin, IdType end) noexcept {
  GAR_RETURN_NOT_OK(ValidateOrderedAdjListType(adj_list_type));
  if (begin < 0 || end < begin) {
    return Status::Invalid("Invalid vertex range [", begin, ", ", end, ").");
  }
  if (!edge_info->HasAdjacentListType(adj_list_type)) {
    return Status::KeyError(
        "The adjacent list type ", AdjListTypeToString(adj_list_type),
        " doesn't exist in edge ", edge_info->GetEdgeType(), ".");
  }
  auto adjacent_list = edge_info->GetAdjacentList(adj_list_type);
  if (adjacent_list == nullptr) {
    return Status::Invalid("The adjacent list is not set for adj list type ",
                           std::string(AdjListTypeToString(adj_list_type)));
  }
  IdType vertex_chunk_size = adj_list_type == AdjListType::ordered_by_source
                                 ? edge_info->GetSrcChunkSize()
                                 : edge_info->GetDstChunkSize();
  if (vertex_chunk_size <= 0) {
    return Status::Invalid(
        "Invalid vertex chunk size ", vertex_chunk_size, " for adj list type ",
        std::string(AdjListTypeToString(adj_list_type)), ".");
  }

  std::string out_prefix;
  GAR_ASSIGN_OR_RAISE(auto fs, FileSystemFromUriOrPath(prefix, &out_prefix));
  GAR_ASSIGN_OR_RAISE(auto vertex_num_file_suffix,
                      edge_info->GetVerticesNumFilePath(adj_list_type));
  std::string vertex_num_file_path = out_prefix + vertex_num_file_suffix;
  GAR_ASSIGN_OR_RAISE(auto vertex_num,
                      fs->ReadFileToValue<IdType>(vertex_num_file_path));
  if (vertex_num < 0) {
    return Status::Invalid("Invalid vertex count ", vertex_num, " in ",
                           vertex_num_file_path, ".");
  }
  if (end > vertex_num) {
    return Status::IndexError(
        "The vertex range [", begin, ", ", end, ") exceeds the vertex count ",
        vertex_num, " of edge ", edge_info->GetEdgeType(), " of adj list type ",
        AdjListTypeToString(adj_list_type), ".");
  }

  std::vector<IdType> degrees;
  degrees.reserve(static_cast<size_t>(end - begin));
  auto file_type = adjacent_list->GetFileType();
  IdType vertex = begin;
  while (vertex < end) {
    IdType vertex_chunk_index = vertex / vertex_chunk_size;
    IdType chunk_start = vertex_chunk_index * vertex_chunk_size;
    IdType chunk_end = std::min(end, chunk_start + vertex_chunk_size);
    IdType offset_in_file = vertex - chunk_start;
    IdType vertex_num_in_chunk = chunk_end - vertex;

    GAR_ASSIGN_OR_RAISE(
        auto offset_file_path,
        edge_info->GetAdjListOffsetFilePath(vertex_chunk_index, adj_list_type));
    std::string path = out_prefix + offset_file_path;
    GAR_ASSIGN_OR_RAISE(auto offsets,
                        ReadOffsetArray(fs, path, file_type, offset_in_file,
                                        vertex_num_in_chunk + 1));
    for (IdType i = 0; i < vertex_num_in_chunk; ++i) {
      IdType degree = offsets->Value(i + 1) - offsets->Value(i);
      if (degree < 0) {
        return Status::Invalid("The offsets decrease at vertex ", vertex + i,
                               " in offset file ", path, ".");
      }
      degrees.push_back(degree);
    }
    vertex = chunk_end;
  }
  return degrees;
}

/**
 * @brief Get the neighbors of the given vertices in one call.
 *
 * @param edge_info edge info
 * @param prefix prefix of the payload files
 * @param adj_list_type adj list type, must be ordered_by_source or
 *        ordered_by_dest
 * @param vids the vertex ids to get the neighbors of
 *
 * @return the neighbors of each vertex in vids, indexed like vids
 */
Result<std::vector<std::vector<IdType>>> GetVertexNeighbors(
    const std::shared_ptr<EdgeInfo>& edge_info, const std::string& prefix,
    AdjListType adj_list_type, const std::vector<IdType>& vids) noexcept {
  GAR_RETURN_NOT_OK(ValidateOrderedAdjListType(adj_list_type));
  for (auto vid : vids) {
    if (vid < 0) {
      return Status::Invalid("Invalid vertex id ", vid, ".");
    }
  }
  std::vector<std::vector<IdType>> neighbors(vids.size());
  if (vids.empty()) {
    return neighbors;
  }
  GAR_ASSIGN_OR_RAISE(auto ctx, MakeNeighborReadContext(edge_info, prefix,
                                                        adj_list_type, vids));

  // Map each distinct vertex id to all its positions in the request, in
  // ascending vertex id order.
  std::map<IdType, std::vector<size_t>> positions;
  for (size_t i = 0; i < vids.size(); ++i) {
    positions[vids[i]].push_back(i);
  }
  auto it = positions.begin();
  while (it != positions.end()) {
    IdType vertex_chunk_index = it->first / ctx.vertex_chunk_size;
    std::vector<std::pair<IdType, const std::vector<size_t>*>> chunk_vids;
    while (it != positions.end() &&
           it->first / ctx.vertex_chunk_size == vertex_chunk_index) {
      chunk_vids.emplace_back(it->first, &it->second);
      ++it;
    }
    GAR_RETURN_NOT_OK(
        ReadChunkNeighbors(ctx, vertex_chunk_index, chunk_vids, &neighbors));
  }
  return neighbors;
}

Result<IdType> GetVertexChunkNum(
    const std::string& prefix,
    const std::shared_ptr<VertexInfo>& vertex_info) noexcept {
  std::string out_prefix;
  GAR_ASSIGN_OR_RAISE(auto fs, FileSystemFromUriOrPath(prefix, &out_prefix));
  GAR_ASSIGN_OR_RAISE(auto vertex_num_file_suffix,
                      vertex_info->GetVerticesNumFilePath());
  std::string vertex_num_file_path = out_prefix + vertex_num_file_suffix;
  GAR_ASSIGN_OR_RAISE(auto vertex_num,
                      fs->ReadFileToValue<IdType>(vertex_num_file_path));
  return (vertex_num + vertex_info->GetChunkSize() - 1) /
         vertex_info->GetChunkSize();
}

Result<IdType> GetVertexNum(
    const std::string& prefix,
    const std::shared_ptr<VertexInfo>& vertex_info) noexcept {
  std::string out_prefix;
  GAR_ASSIGN_OR_RAISE(auto fs, FileSystemFromUriOrPath(prefix, &out_prefix));
  GAR_ASSIGN_OR_RAISE(auto vertex_num_file_suffix,
                      vertex_info->GetVerticesNumFilePath());
  std::string vertex_num_file_path = out_prefix + vertex_num_file_suffix;
  GAR_ASSIGN_OR_RAISE(auto vertex_num,
                      fs->ReadFileToValue<IdType>(vertex_num_file_path));
  return vertex_num;
}

Result<IdType> GetVertexChunkNum(const std::string& prefix,
                                 const std::shared_ptr<EdgeInfo>& edge_info,
                                 AdjListType adj_list_type) noexcept {
  std::string out_prefix;
  GAR_ASSIGN_OR_RAISE(auto fs, FileSystemFromUriOrPath(prefix, &out_prefix));
  GAR_ASSIGN_OR_RAISE(auto vertex_num_file_suffix,
                      edge_info->GetVerticesNumFilePath(adj_list_type));
  std::string vertex_num_file_path = out_prefix + vertex_num_file_suffix;
  GAR_ASSIGN_OR_RAISE(auto vertex_num,
                      fs->ReadFileToValue<IdType>(vertex_num_file_path));
  IdType chunk_size;
  if (adj_list_type == AdjListType::ordered_by_source ||
      adj_list_type == AdjListType::unordered_by_source) {
    chunk_size = edge_info->GetSrcChunkSize();
  } else {
    chunk_size = edge_info->GetDstChunkSize();
  }
  return (vertex_num + chunk_size - 1) / chunk_size;
}

Result<IdType> GetVertexNum(const std::string& prefix,
                            const std::shared_ptr<EdgeInfo>& edge_info,
                            AdjListType adj_list_type) noexcept {
  std::string out_prefix;
  GAR_ASSIGN_OR_RAISE(auto fs, FileSystemFromUriOrPath(prefix, &out_prefix));
  GAR_ASSIGN_OR_RAISE(auto vertex_num_file_suffix,
                      edge_info->GetVerticesNumFilePath(adj_list_type));
  std::string vertex_num_file_path = out_prefix + vertex_num_file_suffix;
  GAR_ASSIGN_OR_RAISE(auto vertex_num,
                      fs->ReadFileToValue<IdType>(vertex_num_file_path));
  return vertex_num;
}

Result<IdType> GetEdgeChunkNum(const std::string& prefix,
                               const std::shared_ptr<EdgeInfo>& edge_info,
                               AdjListType adj_list_type,
                               IdType vertex_chunk_index) noexcept {
  std::string out_prefix;
  GAR_ASSIGN_OR_RAISE(auto fs, FileSystemFromUriOrPath(prefix, &out_prefix));
  GAR_ASSIGN_OR_RAISE(
      auto edge_num_file_suffix,
      edge_info->GetEdgesNumFilePath(vertex_chunk_index, adj_list_type));
  std::string edge_num_file_path = out_prefix + edge_num_file_suffix;
  GAR_ASSIGN_OR_RAISE(auto edge_num,
                      fs->ReadFileToValue<IdType>(edge_num_file_path));
  return (edge_num + edge_info->GetChunkSize() - 1) / edge_info->GetChunkSize();
}

Result<IdType> GetEdgeNum(const std::string& prefix,
                          const std::shared_ptr<EdgeInfo>& edge_info,
                          AdjListType adj_list_type,
                          IdType vertex_chunk_index) noexcept {
  std::string out_prefix;
  GAR_ASSIGN_OR_RAISE(auto fs, FileSystemFromUriOrPath(prefix, &out_prefix));
  GAR_ASSIGN_OR_RAISE(
      auto edge_num_file_suffix,
      edge_info->GetEdgesNumFilePath(vertex_chunk_index, adj_list_type));
  std::string edge_num_file_path = out_prefix + edge_num_file_suffix;
  GAR_ASSIGN_OR_RAISE(auto edge_num,
                      fs->ReadFileToValue<IdType>(edge_num_file_path));
  return edge_num;
}

}  // namespace graphar::util
