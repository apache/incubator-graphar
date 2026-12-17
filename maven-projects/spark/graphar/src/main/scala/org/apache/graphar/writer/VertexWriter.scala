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

package org.apache.graphar.writer

import org.apache.graphar.connector.{GraphArOptions, LegacyBridge}
import org.apache.graphar.util.{ChunkPartitioner, FileSystem, IndexGenerator}
import org.apache.graphar.{GeneralParams, PropertyGroup, VertexInfo}
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types.{LongType, StructField}

import scala.collection.JavaConverters._
import scala.collection.convert.ImplicitConversions.`collection AsScalaIterable`

/** Helper object for VertexWriter class. */
object VertexWriter {
  private def repartitionAndSort(
      vertexDf: DataFrame,
      chunkSize: Long,
      vertexNum: Long
  ): DataFrame = {
    val vertexDfWithIndex = vertexDf.schema.exists(f =>
      f.name == GeneralParams.vertexIndexCol && f.dataType == LongType
    ) match {
      case true => vertexDf
      case _    => IndexGenerator.generateVertexIndexColumn(vertexDf)
    }
    val vertex_df_schema = vertexDfWithIndex.schema
    val index = vertex_df_schema.fieldIndex(GeneralParams.vertexIndexCol)
    val partition_num = ((vertexNum + chunkSize - 1) / chunkSize).toInt
    val rdd =
      vertexDfWithIndex.rdd.map(row => (row(index).asInstanceOf[Long], row))

    // repartition
    val partitioner = new ChunkPartitioner(partition_num, chunkSize)
    val chunks_rdd = rdd.repartitionAndSortWithinPartitions(partitioner).values
    vertexDf.sparkSession.createDataFrame(chunks_rdd, vertex_df_schema)
  }
}

/**
 * Writer for vertex DataFrame.
 *
 * @constructor
 *   create a new writer for vertex DataFrame with vertex info.
 * @param prefix
 *   the absolute prefix.
 * @param vertexInfo
 *   the vertex info that describes the vertex type.
 * @param vertexDf
 *   the input vertex DataFrame.
 * @param numVertices
 *   the number of vertices, if negative value is passed, then vertexDF.count
 *   will be used
 */
/**
 * Writes the chunks of one vertex type.
 *
 * Each call is one Spark job of the `graphar` data source: the rows are
 * clustered by vertex chunk and every task streams whole chunks into files. The
 * input must have `_graphArVertexIndex` with dense ids from 0.
 */
class VertexWriter(
    prefix: String,
    vertexInfo: VertexInfo,
    vertexDf: DataFrame,
    numVertices: Long = -1
) {
  validate()
  private val vertexNum: Long =
    if (numVertices < 0) vertexDf.count else numVertices

  private lazy val chunks: DataFrame = VertexWriter.repartitionAndSort(
    vertexDf,
    vertexInfo.getChunk_size(),
    vertexNum
  )

  private def validate(): Unit = {
    // check if vertex DataFrame contains the index_field
    val hasIndex = vertexDf.schema.exists(f =>
      f.name == GeneralParams.vertexIndexCol && f.dataType == LongType
    )
    if (!hasIndex) {
      throw new IllegalArgumentException(
        "vertex DataFrame must contain index column."
      )
    }
  }

  def getVertexNum(): Long = vertexNum

  private def write(groups: Seq[PropertyGroup]): Unit = {
    groups.foreach { propertyGroup =>
      if (vertexInfo.containPropertyGroup(propertyGroup) == false) {
        throw new IllegalArgumentException(
          "property group not contained in vertex info."
        )
      }
    }
    LegacyBridge
      .withChunkColumn(
        vertexDf,
        GeneralParams.vertexIndexCol,
        vertexInfo.getChunk_size()
      )
      .write
      .format(LegacyBridge.Format)
      .options(LegacyBridge.vertexOptions(prefix, vertexInfo, groups))
      .option(GraphArOptions.VertexCount, vertexNum)
      .mode("overwrite")
      .save()
  }

  /**
   * Generate chunks of the property group for vertex DataFrame.
   *
   * @param propertyGroup
   *   property group
   */
  def writeVertexProperties(propertyGroup: PropertyGroup): Unit =
    write(Seq(propertyGroup))

  /** Generate chunks of all property groups for vertex DataFrame in one job. */
  def writeVertexProperties(): Unit =
    write(vertexInfo.getProperty_groups().asScala.toSeq)

  def writeVertexLabels(): Unit = {
    if (vertexInfo.labels.isEmpty) {
      throw new IllegalArgumentException(
        "vertex does not have labels."
      )
    }

    // write out the chunks
    val output_prefix = prefix + vertexInfo.prefix + "/labels"
    val labels_list = vertexInfo.labels.toSeq
    val label_num = labels_list.length
    val labels_list_rdd =
      chunks.select(col(GeneralParams.kLabelCol)).rdd.map { row =>
        val labels = row.getSeq(0)
        val bools = new Array[Boolean](label_num)
        var i = 0
        while (i < label_num) {
          bools(i) = labels.contains(labels_list(i))
          i += 1
        }
        Row.fromSeq(bools)
      }
    val schema = StructType(
      labels_list.map(label =>
        StructField(label, BooleanType, nullable = false)
      )
    )
    val labelDf = vertexDf.sparkSession.createDataFrame(labels_list_rdd, schema)
    FileSystem.writeDataFrame(
      labelDf,
      "parquet",
      output_prefix,
      None,
      None
    )
  }
}
