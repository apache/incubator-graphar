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
#include <string>
#include <utility>
#include <vector>

#include "graphar/fwd.h"

namespace graphar::util {
struct FilterOptions {
  // The row filter to apply to the table.
  Filter filter = nullptr;
  // The columns to include in the table. Select all columns by default.
  ColumnNames columns = std::nullopt;

  FilterOptions() {}
  FilterOptions(Filter filter, ColumnNames columns)
      : filter(filter), columns(columns) {}
};

Status CheckFilterOptions(
    const FilterOptions& filter_options,
    const std::shared_ptr<PropertyGroup>& property_group) noexcept;

Result<std::pair<IdType, IdType>> GetAdjListOffsetOfVertex(
    const std::shared_ptr<EdgeInfo>& edge_info, const std::string& prefix,
    AdjListType adj_list_type, IdType vid) noexcept;

/**
 * Candidate position of an edge chunk reader. The helpers below compute a
 * candidate locally so callers only commit it into their own state once every
 * step has succeeded.
 */
struct EdgeChunkPosition {
  IdType vertex_chunk_index = 0;
  IdType chunk_index = 0;
  IdType chunk_num = 0;
  // Edge offset within the vertex chunk, only meaningful for vertex seeks.
  IdType edge_offset = 0;

  EdgeChunkPosition() = default;
  EdgeChunkPosition(IdType vertex_chunk_index, IdType chunk_index,
                    IdType chunk_num, IdType edge_offset = 0)
      : vertex_chunk_index(vertex_chunk_index),
        chunk_index(chunk_index),
        chunk_num(chunk_num),
        edge_offset(edge_offset) {}
};

/**
 * @brief Resolve the edge chunk position for a source or destination vertex id.
 *
 * Validates the adjacency list type, the vertex id and the resulting edge
 * offset without modifying any reader state. `current_chunk_num < 0` means the
 * chunk number of the current vertex chunk has not been initialized yet.
 */
Status ResolveVertexSeek(const std::shared_ptr<EdgeInfo>& edge_info,
                         AdjListType adj_list_type, const std::string& prefix,
                         IdType id, bool seek_src, IdType vertex_chunk_num,
                         IdType current_vertex_chunk_index,
                         IdType current_chunk_num,
                         EdgeChunkPosition* out) noexcept;

/**
 * @brief Resolve the next edge chunk position, walking into subsequent vertex
 * chunks if needed, without modifying any reader state.
 *
 * `current.chunk_num < 0` means the chunk number of the current vertex chunk
 * has not been initialized yet.
 */
Status ResolveNextEdgeChunkPosition(const std::shared_ptr<EdgeInfo>& edge_info,
                                    AdjListType adj_list_type,
                                    const std::string& prefix,
                                    const EdgeChunkPosition& current,
                                    IdType vertex_chunk_num,
                                    EdgeChunkPosition* out) noexcept;

/**
 * @brief Commit a resolved edge chunk position into reader state.
 *
 * `edge_offset` may be null for readers that do not keep a row-level offset.
 */
inline void CommitEdgeChunkPosition(IdType* vertex_chunk_index,
                                    IdType* chunk_index, IdType* chunk_num,
                                    const EdgeChunkPosition& next,
                                    IdType* edge_offset = nullptr) {
  *vertex_chunk_index = next.vertex_chunk_index;
  *chunk_index = next.chunk_index;
  *chunk_num = next.chunk_num;
  if (edge_offset != nullptr) {
    *edge_offset = next.edge_offset;
  }
}

/**
 * Candidate position of a single-axis reader (vertex property and adjacency
 * list offset readers).
 */
struct ChunkPosition {
  IdType chunk_index = 0;
  IdType chunk_num = 0;
  // Absolute position in the row sequence, used by Arrow readers to slice
  // the cached chunk table.
  IdType seek_id = 0;

  ChunkPosition() = default;
  ChunkPosition(IdType chunk_index, IdType chunk_num, IdType seek_id)
      : chunk_index(chunk_index), chunk_num(chunk_num), seek_id(seek_id) {}
};

/**
 * @brief Resolve a seek to an absolute position without modifying any state.
 *
 * `position_limit` bounds valid positions when it is stricter than
 * `chunk_size * chunk_num` (e.g. the vertex count of the last chunk); a
 * negative value means no stricter limit. `context` is appended to the error
 * message.
 */
Status ResolveChunkSeek(IdType position, IdType chunk_size, IdType chunk_num,
                        const std::string& label, const std::string& context,
                        ChunkPosition* out,
                        IdType position_limit = -1) noexcept;

/**
 * @brief Resolve the next chunk of a single-axis reader without modifying any
 * state. `context` is appended to the error message.
 */
Status ResolveNextChunkPosition(const ChunkPosition& current, IdType chunk_size,
                                const std::string& context,
                                ChunkPosition* out) noexcept;

/** @brief Commit a resolved single-axis position into reader state. */
inline void CommitChunkPosition(IdType* chunk_index, const ChunkPosition& next,
                                IdType* seek_id = nullptr) {
  *chunk_index = next.chunk_index;
  if (seek_id != nullptr) {
    *seek_id = next.seek_id;
  }
}

/**
 * @brief Resolve a seek to an edge offset within the current vertex chunk.
 *
 * `current_chunk_num < 0` means the chunk number has not been initialized
 * yet; it is resolved without modifying any reader state.
 */
Status ResolveEdgeOffsetSeek(const std::shared_ptr<EdgeInfo>& edge_info,
                             AdjListType adj_list_type,
                             const std::string& prefix, IdType offset,
                             IdType vertex_chunk_index,
                             IdType current_chunk_num,
                             EdgeChunkPosition* out) noexcept;

/**
 * @brief Resolve a seek by vertex chunk index and edge chunk index.
 *
 * `current` holds the current position including the edge offset; the edge
 * offset is kept when the edge chunk index does not change. `context` is
 * appended to the error messages and `chunk_changed` reports whether the
 * vertex chunk changed (and hence the cached chunk table is stale).
 */
Status ResolveEdgeChunkIndexSeek(
    const std::shared_ptr<EdgeInfo>& edge_info, AdjListType adj_list_type,
    const std::string& prefix, IdType vertex_chunk_index, IdType chunk_index,
    IdType vertex_chunk_num, const EdgeChunkPosition& current,
    const std::string& context, bool* chunk_changed,
    EdgeChunkPosition* out) noexcept;

/**
 * @brief Get the degrees of the vertices in the range [begin, end).
 *
 * Only the vertex count file and the offset files touched by the range are
 * read; no adjacent list file is read.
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
    AdjListType adj_list_type, IdType begin, IdType end) noexcept;

/**
 * @brief Get the neighbors of the given vertices in one call.
 *
 * The vertices may be given in any order and a vertex may appear more than
 * once; result[i] holds the neighbors of vids[i] in adjacency order and every
 * occurrence of a vertex gets the complete answer.
 *
 * Only the vertex count file, the offset rows bounding the requested vertices
 * of each touched vertex chunk, and the adjacency chunks holding the requested
 * neighbors are read. The offsets of a vertex chunk are read once for all the
 * requested vertices in it, and contiguous neighbor ranges of the requested
 * vertices are merged into a single read. No offset row or adjacency chunk
 * holding only unrequested vertices is opened. An empty request reads no file.
 * Every vertex id is checked against the vertex count before any offset or
 * adjacency chunk is read.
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
    AdjListType adj_list_type, const std::vector<IdType>& vids) noexcept;

Result<IdType> GetVertexChunkNum(
    const std::string& prefix,
    const std::shared_ptr<VertexInfo>& vertex_info) noexcept;

Result<IdType> GetVertexNum(
    const std::string& prefix,
    const std::shared_ptr<VertexInfo>& vertex_info) noexcept;

Result<IdType> GetVertexChunkNum(const std::string& prefix,
                                 const std::shared_ptr<EdgeInfo>& edge_info,
                                 AdjListType adj_list_type) noexcept;

Result<IdType> GetVertexNum(const std::string& prefix,
                            const std::shared_ptr<EdgeInfo>& edge_info,
                            AdjListType adj_list_type) noexcept;

Result<IdType> GetEdgeChunkNum(const std::string& prefix,
                               const std::shared_ptr<EdgeInfo>& edge_info,
                               AdjListType adj_list_type,
                               IdType vertex_chunk_index) noexcept;

Result<IdType> GetEdgeNum(const std::string& prefix,
                          const std::shared_ptr<EdgeInfo>& edge_info,
                          AdjListType adj_list_type,
                          IdType vertex_chunk_index) noexcept;

}  // namespace graphar::util
