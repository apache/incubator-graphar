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

package org.apache.graphar.connector

import java.net.URI

import scala.collection.JavaConverters._

import org.apache.graphar.{
  AdjListType => LegacyAdjListType,
  EdgeInfo => LegacyEdgeInfo,
  PropertyGroup => LegacyPropertyGroup,
  VertexInfo => LegacyVertexInfo
}
import org.apache.graphar.info.{Property, PropertyGroup, VertexInfo}
import org.apache.graphar.info.`type`.{DataType, FileType}
import org.apache.spark.sql.{Column, DataFrame, DataFrameReader, SparkSession}
import org.apache.spark.sql.functions.{
  array,
  array_contains,
  col,
  filter,
  floor,
  lit,
  when
}

/**
 * Bridges the legacy Scala metadata classes to the `graphar` data source: the
 * legacy info is dumped to YAML and parsed by the Java SDK, so the layout is
 * computed in one place.
 */
object LegacyBridge {

  private def sdkGroupName(
      sdkGroups: Seq[PropertyGroup],
      legacy: LegacyPropertyGroup
  ): String = {
    val names = legacy.getProperties.asScala.map(_.getName).toSeq
    sdkGroups
      .find(_.getPropertyList.asScala.map(_.getName).toSeq == names)
      .map(GroupNames.name)
      .getOrElse(
        throw new IllegalArgumentException(
          s"Property group (${names.mkString(", ")}) is not declared."
        )
      )
  }

  def vertexOptions(
      prefix: String,
      info: LegacyVertexInfo,
      groups: Seq[LegacyPropertyGroup]
  ): Map[String, String] = {
    val yaml = info.dump()
    val sdk = new InlineGraphInfoLoader(yaml)
      .loadVertexInfo(URI.create("legacy.vertex.yml"))
    val sdkGroups = sdk.getPropertyGroups.asScala.toSeq
    Map(
      GraphArOptions.VertexInfo -> yaml,
      GraphArOptions.Root -> prefix,
      GraphArOptions.PropertyGroups -> groups
        .map(sdkGroupName(sdkGroups, _))
        .mkString(",")
    )
  }

  /** The name of the group that stores vertex labels. */
  val LabelsGroup: String = "labels"

  /**
   * Options that address the labels of a vertex type as a property group.
   *
   * Labels are stored as one boolean column per label in parquet files under
   * `<vertex prefix>/labels/chunk<k>`, chunked like the properties. The data
   * source handles them through a derived vertex info whose only group is that
   * one, so labels need no code of their own in the data source.
   */
  def labelOptions(
      prefix: String,
      info: LegacyVertexInfo
  ): Map[String, String] = {
    val sdk = new InlineGraphInfoLoader(info.dump())
      .loadVertexInfo(URI.create("legacy.vertex.yml"))
    if (sdk.getLabels.isEmpty) {
      throw new IllegalArgumentException(
        s"Vertex ${sdk.getType} does not have labels."
      )
    }
    val group = new PropertyGroup(
      sdk.getLabels.asScala
        .map(label => new Property(label, DataType.BOOL, false, false))
        .asJava,
      FileType.PARQUET,
      LabelsGroup + "/"
    )
    val labelsInfo = new VertexInfo(
      sdk.getType,
      sdk.getChunkSize,
      java.util.Collections.singletonList(group),
      sdk.getLabels,
      sdk.getBaseUri,
      sdk.getVersion
    )
    Map(
      GraphArOptions.VertexInfo -> labelsInfo.dump(),
      GraphArOptions.Root -> prefix,
      GraphArOptions.PropertyGroups -> LabelsGroup
    )
  }

  /** One boolean column per label, from an array column of label names. */
  def labelsToColumns(labelsColumn: String, labels: Seq[String]): Seq[Column] =
    labels.map(l => array_contains(col(labelsColumn), l).as(l))

  /** An array column of label names, from one boolean column per label. */
  def columnsToLabels(labels: Seq[String]): Column =
    filter(array(labels.map(l => when(col(l), lit(l))): _*), _.isNotNull)

  def edgeOptions(
      prefix: String,
      info: LegacyEdgeInfo,
      adjList: LegacyAdjListType.Value,
      groups: Seq[LegacyPropertyGroup]
  ): Map[String, String] = {
    val yaml = info.dump()
    val sdk = new InlineGraphInfoLoader(yaml)
      .loadEdgeInfo(URI.create("legacy.edge.yml"))
    val sdkGroups = sdk.getPropertyGroups.asScala.toSeq
    Map(
      GraphArOptions.EdgeInfo -> yaml,
      GraphArOptions.Root -> prefix,
      GraphArOptions.AdjListType -> LegacyAdjListType.AdjListTypeToString(
        adjList
      ),
      GraphArOptions.PropertyGroups -> groups
        .map(sdkGroupName(sdkGroups, _))
        .mkString(",")
    )
  }

  def reader(
      spark: SparkSession,
      options: Map[String, String]
  ): DataFrameReader =
    spark.read.format(Format).options(options)

  /**
   * The data source class name. Used instead of the short name so that the
   * legacy API does not depend on the service registration surviving shading.
   */
  val Format: String = classOf[GraphArDataSource].getName

  /** Adds the vertex chunk column that a `graphar` write requires. */
  def withChunkColumn(
      df: DataFrame,
      idColumn: String,
      chunkSize: Long
  ): DataFrame =
    df.withColumn(
      GraphArColumns.VertexChunkIndex,
      floor(col(idColumn) / chunkSize)
    )
}
