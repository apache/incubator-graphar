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

import org.apache.graphar.info.{EdgeInfo, VertexInfo}
import org.apache.graphar.info.`type`.AdjListType
import org.apache.spark.sql.{Column, DataFrame}
import org.apache.spark.sql.functions.{call_function, col, lit}
import org.apache.spark.sql.types.LongType

/**
 * Helpers that prepare a DataFrame for a `graphar` write.
 *
 * A write is clustered by [[GraphArColumns.VertexChunkIndex]], the vertex chunk
 * of a vertex or of the aligned endpoint of an edge. Spark can only cluster a
 * DataSource V2 write by a column, so the column must be in the input:
 *
 * {{{
 * vertices
 *   .transform(GraphArFunctions.withVertexChunkIndex(_, vertexInfo))
 *   .write.format("graphar")...
 * }}}
 */
object GraphArFunctions {

  /**
   * The vertex chunk of an id: `id div chunkSize`, computed with exact integer
   * division. (`floor(id / chunkSize)` divides as double and puts ids above
   * 2^53 into wrong chunks.)
   */
  def vertexChunkIndex(id: Column, chunkSize: Long): Column = {
    require(chunkSize > 0, s"chunkSize must be positive, got $chunkSize")
    call_function("div", id.cast(LongType), lit(chunkSize))
  }

  /** Adds the chunk column of the id column `idColumn`. */
  def withVertexChunkIndex(
      df: DataFrame,
      idColumn: String,
      chunkSize: Long
  ): DataFrame =
    df.withColumn(
      GraphArColumns.VertexChunkIndex,
      vertexChunkIndex(col(s"`$idColumn`"), chunkSize)
    )

  /**
   * Adds the chunk column of the vertex ids in [[GraphArColumns.VertexIndex]].
   */
  def withVertexChunkIndex(df: DataFrame, info: VertexInfo): DataFrame =
    withVertexChunkIndex(df, GraphArColumns.VertexIndex, info.getChunkSize)

  /**
   * Adds the chunk column of the aligned endpoint of the edges for the
   * adjacency list `adjList`: [[GraphArColumns.SrcIndex]] for lists aligned by
   * source, [[GraphArColumns.DstIndex]] otherwise.
   */
  def withVertexChunkIndex(
      df: DataFrame,
      info: EdgeInfo,
      adjList: AdjListType
  ): DataFrame =
    if (adjList.getAlignedBy == "src") {
      withVertexChunkIndex(df, GraphArColumns.SrcIndex, info.getSrcChunkSize)
    } else {
      withVertexChunkIndex(df, GraphArColumns.DstIndex, info.getDstChunkSize)
    }
}
