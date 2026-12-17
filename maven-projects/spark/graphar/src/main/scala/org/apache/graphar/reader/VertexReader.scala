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

package org.apache.graphar.reader

import org.apache.graphar.connector.LegacyBridge
import org.apache.spark.sql.functions.col
import scala.collection.JavaConverters._

import org.apache.graphar.util.{DataFrameConcat, IndexGenerator}
import org.apache.graphar.{GeneralParams, PropertyGroup, VertexInfo}
import org.apache.graphar.util.FileSystem
import org.apache.spark.sql.functions.{col, struct, udf}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types._

import scala.collection.convert.ImplicitConversions.`list asScalaBuffer`
import scala.collection.mutable.ListBuffer

/**
 * Reader for vertex chunks.
 *
 * @constructor
 *   create a new vertex reader with vertex info.
 * @param prefix
 *   the absolute prefix.
 * @param vertexInfo
 *   the vertex info that describes the vertex type.
 * @param spark
 *   spark session for the reader to read chunks as Spark DataFrame.
 */
class VertexReader(
    prefix: String,
    vertexInfo: VertexInfo,
    spark: SparkSession
) {

  /** Load the total number of vertices for this vertex type. */
  def readVerticesNumber(): Long = {
    val file_path = prefix + "/" + vertexInfo.getVerticesNumFilePath()
    val number =
      FileSystem.readValue(file_path, spark.sparkContext.hadoopConfiguration)
    return number
  }

  /**
   * Load a single vertex property chunk as a DataFrame.
   *
   * @param propertyGroup
   *   property group.
   * @param chunk_index
   *   index of vertex chunk.
   * @return
   *   vertex property chunk DataFrame. Raise IllegalArgumentException if the
   *   property group not contained.
   */
  def readVertexPropertyChunk(
      propertyGroup: PropertyGroup,
      chunk_index: Long
  ): DataFrame = {
    val first = chunk_index * vertexInfo.getChunk_size()
    read(Seq(propertyGroup)).filter(
      col(GeneralParams.vertexIndexCol) >= first &&
        col(GeneralParams.vertexIndexCol) < first + vertexInfo.getChunk_size()
    )
  }

  /**
   * Reads property groups of this vertex type in one scan. The result has
   * `_graphArVertexIndex` followed by the properties of the groups.
   */
  private def read(groups: Seq[PropertyGroup]): DataFrame = {
    groups.foreach { propertyGroup =>
      if (!vertexInfo.containPropertyGroup(propertyGroup)) {
        throw new IllegalArgumentException(
          "property group not contained in vertex info."
        )
      }
    }
    LegacyBridge
      .reader(spark, LegacyBridge.vertexOptions(prefix, vertexInfo, groups))
      .load()
  }

  /**
   * Load all chunks for a property group as a DataFrame.
   *
   * @param propertyGroup
   *   property group.
   * @return
   *   DataFrame that contains all chunks of property group. Raise
   *   IllegalArgumentException if the property group not contained.
   */
  def readVertexPropertyGroup(
      propertyGroup: PropertyGroup
  ): DataFrame = read(Seq(propertyGroup))

  /**
   * Load the chunks for multiple property groups as a DataFrame.
   *
   * @param propertyGroups
   *   list of property groups.
   * @return
   *   DataFrame that contains all chunks of property group. Raise
   *   IllegalArgumentException if the property group not contained.
   */
  def readMultipleVertexPropertyGroups(
      propertyGroups: java.util.ArrayList[PropertyGroup]
  ): DataFrame =
    if (propertyGroups.isEmpty) spark.emptyDataFrame
    else read(propertyGroups.asScala.toSeq)

  /**
   * Load the chunks for all property groups as a DataFrame.
   *
   * @return
   *   DataFrame that contains all property group chunks of vertex.
   */
  def readAllVertexPropertyGroups(): DataFrame = {
    val property_groups = vertexInfo.getProperty_groups()
    return readMultipleVertexPropertyGroups(property_groups)
  }

  def readVertexLabels(): DataFrame = {
    if (vertexInfo.labels.size() > 0) {
      val labels_list = vertexInfo.labels.toSeq
      val parquet_read_path = prefix + vertexInfo.prefix + "/labels"
      val rdd = spark.read
        .option("fileFormat", "parquet")
        .option("header", "true")
        .format("org.apache.graphar.datasources.GarDataSource")
        .load(parquet_read_path)
        .rdd
        .map { row =>
          val labelsBuffer = ListBuffer[String]()
          for ((colName, index) <- labels_list.zipWithIndex) {
            if (row.getBoolean(index)) {
              labelsBuffer += colName
            }
          }
          Row.apply(labelsBuffer.toSeq)
        }
        // TODO(yangxk) read the vertexIndexCol from the file.
        .zipWithIndex()
        .map { case (row, idx) => Row.fromSeq(row.toSeq :+ idx) }
      val schema_array = Array(
        StructField(GeneralParams.kLabelCol, ArrayType(StringType)),
        StructField(GeneralParams.vertexIndexCol, LongType)
      )
      val schema = StructType(schema_array)
      spark.createDataFrame(rdd, schema)
    } else {
      return spark.emptyDataFrame
    }
  }
}
