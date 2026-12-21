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

package org.apache.graphar.spark.util

import org.apache.graphar.spark.GeneralParams

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

/**
 * Helpers that assign dense GraphAr ids and translate edge endpoints to them.
 *
 * Two ways of assigning ids are available, see [[IndexGenerator.IdStrategy]]:
 *
 *   - [[IndexGenerator.Positional]] (the default) numbers rows by their
 *     position in the input, partition by partition, like the C++ writer and
 *     earlier versions of this library. The input is materialized with
 *     `localCheckpoint` first, so that the row counts and the ids come from one
 *     fixed layout, and every later use of the result (the vertex write, the
 *     mapping joined to the edges) sees the same ids. The cost is one
 *     materialization of the input; losing an executor that holds checkpoint
 *     blocks fails the job instead of silently renumbering rows.
 *   - [[IndexGenerator.Keyed]] derives the ids from the values of a unique key:
 *     a row goes to the bucket `pmod(xxhash64(key), numBuckets)` and its id is
 *     the number of rows in the earlier buckets plus the rank of its key in its
 *     own bucket. Nothing is materialized and the ids do not depend on
 *     partitioning, row order, AQE or task retries, but they do not follow the
 *     input order. Rows with equal keys get distinct ids, but which of them
 *     gets which id is not stable.
 */
object IndexGenerator {

  /** How dense ids are assigned; see the class documentation. */
  sealed trait IdStrategy

  /** Ids follow the input order; the input is checkpointed once. */
  case object Positional extends IdStrategy

  /** Ids are derived from the values of a unique key. */
  final case class Keyed(numBuckets: Int = DefaultKeyBuckets)
      extends IdStrategy {
    require(numBuckets > 0, s"numBuckets must be positive, got $numBuckets")
  }

  /** Default number of hash buckets for keyed ids. */
  val DefaultKeyBuckets: Int = 4096

  private val RowIdBits = 33 // monotonically_increasing_id: pid << 33 | row

  /**
   * Adds a dense, zero-based id column derived from the values of `keyColumn`
   * as the first column, replacing a column of the same name. The result is
   * lazy and the same on every evaluation as long as the input holds the same
   * rows; see [[Keyed]].
   */
  def withKeyedIndex(
      input: DataFrame,
      keyColumn: String,
      indexColumn: String,
      numBuckets: Int = DefaultKeyBuckets
  ): DataFrame = {
    require(numBuckets > 0, s"numBuckets must be positive, got $numBuckets")
    val df = input.drop(indexColumn)
    val key = df.col(s"`$keyColumn`")
    val bucket = "_graphar_bucket"
    val start = "_graphar_start"
    val bucketed = df.withColumn(bucket, pmod(xxhash64(key), lit(numBuckets)))
    // per-bucket row counts turned into the first id of each bucket; at most
    // numBuckets rows, so the global window and the broadcast stay small
    val starts = bucketed
      .groupBy(bucket)
      .agg(count(lit(1)).as("_graphar_count"))
      .select(
        col(bucket),
        (sum("_graphar_count").over(Window.orderBy(bucket)) -
          col("_graphar_count")).as(start)
      )
    val rank = row_number().over(Window.partitionBy(bucket).orderBy(key))
    bucketed
      .join(broadcast(starts), Seq(bucket), "left")
      .select(
        (coalesce(
          col(start),
          raise_error(
            lit(
              "The input of a GraphAr keyed index changed while the ids " +
                "were computed; make the input deterministic."
            )
          ).cast("long")
        ) + rank - 1).as(indexColumn) +: df.columns.map(c => col(s"`$c`")): _*
      )
  }

  /**
   * Adds a dense, zero-based id column that follows the position of each row in
   * the input, replacing a column of the same name. The input must produce the
   * same rows in the same partitions every time it is computed; callers that
   * cannot guarantee it pass `checkpoint = true`.
   */
  def withDenseIndex(
      input: DataFrame,
      indexColumn: String,
      checkpoint: Boolean = true
  ): DataFrame = {
    // an existing index column is replaced, not duplicated
    val dropped = input.drop(indexColumn)
    val df = if (checkpoint) dropped.localCheckpoint(eager = true) else dropped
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

  /** Adds the id column with the given strategy, keyed by `keyColumn`. */
  def withIndex(
      df: DataFrame,
      keyColumn: String,
      indexColumn: String,
      strategy: IdStrategy
  ): DataFrame = strategy match {
    case Positional => withDenseIndex(df, indexColumn)
    case Keyed(buckets) =>
      withKeyedIndex(df, keyColumn, indexColumn, buckets)
  }

  def constructVertexIndexMapping(
      vertexDf: DataFrame,
      primaryKey: String
  ): DataFrame =
    constructVertexIndexMapping(vertexDf, primaryKey, Positional)

  def constructVertexIndexMapping(
      vertexDf: DataFrame,
      primaryKey: String,
      strategy: IdStrategy
  ): DataFrame =
    withIndex(
      vertexDf.select(col(s"`$primaryKey`")),
      primaryKey,
      GeneralParams.vertexIndexCol,
      strategy
    )
      .withColumnRenamed(primaryKey, GeneralParams.primaryCol)

  def generateVertexIndexColumn(vertexDf: DataFrame): DataFrame =
    withDenseIndex(vertexDf, GeneralParams.vertexIndexCol)

  def generateVertexIndexColumnAndIndexMapping(
      vertexDf: DataFrame,
      primaryKey: String = ""
  ): (DataFrame, DataFrame) =
    generateVertexIndexColumnAndIndexMapping(vertexDf, primaryKey, Positional)

  def generateVertexIndexColumnAndIndexMapping(
      vertexDf: DataFrame,
      primaryKey: String,
      strategy: IdStrategy
  ): (DataFrame, DataFrame) = {
    val primary_key: String =
      if (primaryKey == "") vertexDf.columns(0) else primaryKey
    val df_with_index = withIndex(
      vertexDf,
      primary_key,
      GeneralParams.vertexIndexCol,
      strategy
    )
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
  ): DataFrame = generateSrcIndexForEdges(edgeDf, srcColumnName, Positional)

  def generateSrcIndexForEdges(
      edgeDf: DataFrame,
      srcColumnName: String,
      strategy: IdStrategy
  ): DataFrame = {
    val srcDf = edgeDf.select(col(s"`$srcColumnName`")).distinct()
    val srcIndexMapping =
      constructVertexIndexMapping(srcDf, srcColumnName, strategy)
    generateSrcIndexForEdgesFromMapping(edgeDf, srcColumnName, srcIndexMapping)
  }

  def generateDstIndexForEdges(
      edgeDf: DataFrame,
      dstColumnName: String
  ): DataFrame = generateDstIndexForEdges(edgeDf, dstColumnName, Positional)

  def generateDstIndexForEdges(
      edgeDf: DataFrame,
      dstColumnName: String,
      strategy: IdStrategy
  ): DataFrame = {
    val dstDf = edgeDf.select(col(s"`$dstColumnName`")).distinct()
    val dstIndexMapping =
      constructVertexIndexMapping(dstDf, dstColumnName, strategy)
    generateDstIndexForEdgesFromMapping(edgeDf, dstColumnName, dstIndexMapping)
  }

  def generateSrcAndDstIndexUnitedlyForEdges(
      edgeDf: DataFrame,
      srcColumnName: String,
      dstColumnName: String
  ): DataFrame =
    generateSrcAndDstIndexUnitedlyForEdges(
      edgeDf,
      srcColumnName,
      dstColumnName,
      Positional
    )

  def generateSrcAndDstIndexUnitedlyForEdges(
      edgeDf: DataFrame,
      srcColumnName: String,
      dstColumnName: String,
      strategy: IdStrategy
  ): DataFrame = {
    val primaryKey = GeneralParams.primaryCol
    val vertexDf = edgeDf
      .select(col(s"`$srcColumnName`").as(primaryKey))
      .union(edgeDf.select(col(s"`$dstColumnName`").as(primaryKey)))
      .distinct()
    val vertexIndexMapping =
      constructVertexIndexMapping(vertexDf, primaryKey, strategy)
    generateSrcAndDstIndexForEdgesFromMapping(
      edgeDf,
      srcColumnName,
      dstColumnName,
      vertexIndexMapping,
      vertexIndexMapping
    )
  }
}
