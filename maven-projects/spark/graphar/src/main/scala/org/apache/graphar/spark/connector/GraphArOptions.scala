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

package org.apache.graphar.spark.connector

import java.util.Locale

import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Options of the `graphar` data source.
 *
 * A table of the source is one group of a GraphAr dataset:
 *   - a vertex type with one or more of its property groups (`vertexType`);
 *   - one adjacency list of an edge type with zero or more of its property
 *     groups (`srcType`, `edgeType`, `dstType`, `adjListType`).
 *
 * The metadata comes either from a graph YAML (`path`) or inline from a vertex
 * or edge YAML string (`vertexInfo` / `edgeInfo`) plus the dataset root
 * (`root`).
 */
object GraphArOptions {

  /** The URI of the `*.graph.yml` file. */
  val Path = "path"

  /** The dataset root that relative chunk URIs resolve against. */
  val Root = "root"

  /** Inline vertex metadata (the content of a `*.vertex.yml`). */
  val VertexInfo = "vertexInfo"

  /** Inline edge metadata (the content of a `*.edge.yml`). */
  val EdgeInfo = "edgeInfo"

  val VertexType = "vertexType"
  val SrcType = "srcType"
  val EdgeType = "edgeType"
  val DstType = "dstType"
  val AdjListType = "adjListType"

  /**
   * Comma-separated names of the property groups to read or write. A group is
   * named by its prefix without the trailing slash, e.g.
   * `firstName_lastName_gender`. Default: all groups. An empty string selects
   * no group, which for edges means the adjacency list only.
   */
  val PropertyGroups = "propertyGroups"

  /**
   * Write: the expected number of vertices. The write fails if the written ids
   * disagree.
   */
  val VertexCount = "vertexCount"

  /**
   * Edge write: the number of vertices of the aligned vertex type (source for
   * `*_by_source`, destination for `*_by_dest`). Default: read from the aligned
   * vertex type's `vertex_count` when the graph YAML is known.
   */
  val AlignedVertexCount = "alignedVertexCount"

  /**
   * Edge write: write the adjacency list chunks, the offsets and the counts
   * (default `true`). With `false` only property group chunks are written; the
   * row order is the same deterministic order, so the groups stay aligned with
   * an adjacency list written from the same input by another job.
   */
  val WriteAdjList = "writeAdjList"

  /**
   * Vertex write: also store `_graphArVertexIndex` in every property group file
   * (default `false`, the id is implied by the row position).
   */
  val WriteVertexIndexColumn = "writeVertexIndexColumn"

  /** Edge read: add `_graphArEdgeIndex`, the global edge position. */
  val WithEdgeIndex = "withEdgeIndex"

  /** Write: the number of write tasks (default: Spark decides). */
  val NumPartitions = "numPartitions"

  /** Prefix of options passed to the physical file format writer/reader. */
  val FormatOptionPrefix = "format."

  private[connector] def get(
      options: CaseInsensitiveStringMap,
      key: String
  ): Option[String] =
    Option(options.get(key)).map(_.trim).filter(_.nonEmpty)

  private[connector] def require(
      options: CaseInsensitiveStringMap,
      key: String
  ): String =
    get(options, key).getOrElse(
      throw new IllegalArgumentException(s"Option '$key' is required.")
    )

  private[connector] def bool(
      options: CaseInsensitiveStringMap,
      key: String,
      default: Boolean
  ): Boolean =
    get(options, key)
      .map(_.toLowerCase(Locale.ROOT))
      .map {
        case "true"  => true
        case "false" => false
        case other =>
          throw new IllegalArgumentException(
            s"Option '$key' must be true or false, not '$other'."
          )
      }
      .getOrElse(default)

  private[connector] def long(
      options: CaseInsensitiveStringMap,
      key: String
  ): Option[Long] =
    get(options, key).map(_.toLong)

  /** The options for the physical format, without the prefix. */
  private[connector] def formatOptions(
      options: CaseInsensitiveStringMap
  ): Map[String, String] = {
    import scala.collection.JavaConverters._
    options
      .asCaseSensitiveMap()
      .asScala
      .collect {
        case (k, v)
            if k.toLowerCase(Locale.ROOT).startsWith(FormatOptionPrefix) =>
          k.substring(FormatOptionPrefix.length) -> v
      }
      .toMap
  }
}

/** Names of the columns the source reads and writes. */
object GraphArColumns {
  val VertexIndex = "_graphArVertexIndex"
  val SrcIndex = "_graphArSrcIndex"
  val DstIndex = "_graphArDstIndex"
  val EdgeIndex = "_graphArEdgeIndex"
  val Offset = "_graphArOffset"

  /**
   * The vertex chunk of a vertex, or the vertex chunk of the aligned endpoint
   * of an edge. A write requires it: Spark can only cluster a DataSource V2
   * write by a column, not by `id / chunk_size`.
   */
  val VertexChunkIndex = "_graphArVertexChunkIndex"
}
