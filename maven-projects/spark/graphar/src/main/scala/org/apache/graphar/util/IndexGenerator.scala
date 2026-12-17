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

package org.apache.graphar.util

import org.apache.graphar.GeneralParams

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/**
 * Helpers that assign dense GraphAr ids and translate edge endpoints to them.
 *
 * Ids are the position of a row in the input: partition by partition, row by
 * row. The input must produce the same rows in the same partitions every time
 * it is computed, so cache or checkpoint inputs that come from a
 * non-deterministic source.
 */
object IndexGenerator {

  private val RowIdBits = 33 // monotonically_increasing_id: pid << 33 | row

  /**
   * Adds a dense, zero-based id column as the first column, replacing a column
   * of the same name. One small job counts the rows of every partition; no row
   * goes through the RDD API.
   */
  def withDenseIndex(input: DataFrame, indexColumn: String): DataFrame = {
    // an existing index column is replaced, not duplicated
    val df = input.drop(indexColumn)
    val spark = df.sparkSession
    val rowId = "_graphar_row_id"
    val partition = "_graphar_partition"
    val tagged = df
      .withColumn(rowId, monotonically_increasing_id())
      .withColumn(partition, shiftright(col(rowId), RowIdBits))
    val counts = tagged
      .groupBy(partition)
      .count()
      .collect()
      .map(r => r.getLong(0) -> r.getLong(1))
      .sortBy(_._1)
    val starts = counts.scanLeft(0L)(_ + _._2).zip(counts).map {
      case (start, (pid, _)) => (pid, start)
    }
    val startDf = spark
      .createDataFrame(starts.toSeq)
      .toDF(partition, "_graphar_start")
    val mask = (1L << RowIdBits) - 1
    tagged
      .join(broadcast(startDf), partition)
      .select(
        (col("_graphar_start") + (col(rowId).bitwiseAND(mask)))
          .as(indexColumn) +: df.columns.map(c => tagged(s"`$c`")): _*
      )
  }

  // index helper for the vertex DataFrame

  def constructVertexIndexMapping(
      vertexDf: DataFrame,
      primaryKey: String
  ): DataFrame =
    withDenseIndex(
      vertexDf.select(col(s"`$primaryKey`")),
      GeneralParams.vertexIndexCol
    )
      .withColumnRenamed(primaryKey, GeneralParams.primaryCol)

  def generateVertexIndexColumn(vertexDf: DataFrame): DataFrame =
    withDenseIndex(vertexDf, GeneralParams.vertexIndexCol)

  def generateVertexIndexColumnAndIndexMapping(
      vertexDf: DataFrame,
      primaryKey: String = ""
  ): (DataFrame, DataFrame) = {
    val primary_key: String =
      if (primaryKey == "") vertexDf.columns(0) else primaryKey
    val df_with_index = generateVertexIndexColumn(vertexDf)
    val index_mapping = df_with_index.select(
      col(GeneralParams.vertexIndexCol),
      col(s"`$primary_key`").as(GeneralParams.primaryCol)
    )
    (df_with_index, index_mapping)
  }

  // index helper for the Edge DataFrame

  def generateEdgeIndexColumn(edgeDf: DataFrame): DataFrame =
    withDenseIndex(edgeDf, GeneralParams.edgeIndexCol)

  private def endpointFromMapping(
      edgeDf: DataFrame,
      columnName: String,
      indexMapping: DataFrame,
      indexColumn: String
  ): DataFrame = {
    val mapping = indexMapping.select(
      col(GeneralParams.vertexIndexCol).as(indexColumn),
      col(GeneralParams.primaryCol).as("_graphar_key")
    )
    edgeDf
      .join(mapping, edgeDf(s"`$columnName`") === mapping("_graphar_key"))
      .select(
        col(indexColumn) +: edgeDf.columns
          .filter(_ != columnName)
          .map(c => edgeDf(s"`$c`")): _*
      )
  }

  def generateSrcIndexForEdgesFromMapping(
      edgeDf: DataFrame,
      srcColumnName: String,
      srcIndexMapping: DataFrame
  ): DataFrame =
    endpointFromMapping(
      edgeDf,
      srcColumnName,
      srcIndexMapping,
      GeneralParams.srcIndexCol
    )

  def generateDstIndexForEdgesFromMapping(
      edgeDf: DataFrame,
      dstColumnName: String,
      dstIndexMapping: DataFrame
  ): DataFrame =
    endpointFromMapping(
      edgeDf,
      dstColumnName,
      dstIndexMapping,
      GeneralParams.dstIndexCol
    )

  def generateSrcAndDstIndexForEdgesFromMapping(
      edgeDf: DataFrame,
      srcColumnName: String,
      dstColumnName: String,
      srcIndexMapping: DataFrame,
      dstIndexMapping: DataFrame
  ): DataFrame = {
    val df_with_src_index = generateSrcIndexForEdgesFromMapping(
      edgeDf,
      srcColumnName,
      srcIndexMapping
    )
    generateDstIndexForEdgesFromMapping(
      df_with_src_index,
      dstColumnName,
      dstIndexMapping
    )
  }

  def generateSrcAndDstIndexForEdgesFromMapping(
      edgeDf: DataFrame,
      srcIndexMapping: DataFrame,
      dstIndexMapping: DataFrame
  ): DataFrame =
    generateSrcAndDstIndexForEdgesFromMapping(
      edgeDf,
      edgeDf.columns(0),
      edgeDf.columns(1),
      srcIndexMapping,
      dstIndexMapping
    )

  def generateSrcIndexForEdges(
      edgeDf: DataFrame,
      srcColumnName: String
  ): DataFrame = {
    val srcDf = edgeDf.select(col(s"`$srcColumnName`")).distinct()
    val srcIndexMapping = constructVertexIndexMapping(srcDf, srcColumnName)
    generateSrcIndexForEdgesFromMapping(edgeDf, srcColumnName, srcIndexMapping)
  }

  def generateDstIndexForEdges(
      edgeDf: DataFrame,
      dstColumnName: String
  ): DataFrame = {
    val dstDf = edgeDf.select(col(s"`$dstColumnName`")).distinct()
    val dstIndexMapping = constructVertexIndexMapping(dstDf, dstColumnName)
    generateDstIndexForEdgesFromMapping(edgeDf, dstColumnName, dstIndexMapping)
  }

  def generateSrcAndDstIndexUnitedlyForEdges(
      edgeDf: DataFrame,
      srcColumnName: String,
      dstColumnName: String
  ): DataFrame = {
    val primaryKey = GeneralParams.primaryCol
    val vertexDf = edgeDf
      .select(col(s"`$srcColumnName`").as(primaryKey))
      .union(edgeDf.select(col(s"`$dstColumnName`").as(primaryKey)))
      .distinct()
    val vertexIndexMapping = constructVertexIndexMapping(vertexDf, primaryKey)
    generateSrcAndDstIndexForEdgesFromMapping(
      edgeDf,
      srcColumnName,
      dstColumnName,
      vertexIndexMapping,
      vertexIndexMapping
    )
  }
}
