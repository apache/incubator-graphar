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

package org.apache.graphar.spark.reader

import org.apache.graphar.spark.connector.{GraphArOptions, LegacyBridge}
import org.apache.graphar.spark.{
  AdjListType,
  EdgeInfo,
  FileType,
  GeneralParams,
  PropertyGroup
}
import org.apache.graphar.spark.util.{FileSystem, IndexGenerator}
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{DataFrame, SparkSession}

import scala.collection.JavaConverters._

/**
 * Reader for edge chunks.
 *
 * @constructor
 *   create a new edge reader with edge info and AdjList type.
 * @param prefix
 *   the absolute prefix.
 * @param edgeInfo
 *   the edge info that describes the edge type.
 * @param adjListType
 *   the adj list type for the edge.
 * @param spark
 *   spark session for the reader to read chunks as Spark DataFrame.
 *
 * Note that constructor would raise IllegalArgumentException if edge info does
 * not support given adjListType.
 */
class EdgeReader(
    prefix: String,
    edgeInfo: EdgeInfo,
    adjListType: AdjListType.Value,
    spark: SparkSession
) {
  if (edgeInfo.containAdjList(adjListType) == false) {
    throw new IllegalArgumentException(
      "Edge info does not contain adj list type: " + AdjListType
        .AdjListTypeToString(
          adjListType
        )
    )
  }

  /** Load the total number of src/dst vertices for this edge type. */
  def readVerticesNumber(): Long = {
    val file_path = prefix + "/" + edgeInfo.getVerticesNumFilePath(adjListType)
    val number =
      FileSystem.readValue(file_path, spark.sparkContext.hadoopConfiguration)
    return number
  }

  /** Load the chunk number of src/dst vertices. */
  def readVertexChunkNumber(): Long = {
    val vertices_number = readVerticesNumber
    var vertex_chunk_size = edgeInfo.getSrc_chunk_size
    if (
      adjListType == AdjListType.ordered_by_dest || adjListType == AdjListType.unordered_by_dest
    ) {
      vertex_chunk_size = edgeInfo.getDst_chunk_size
    }
    val vertex_chunk_number =
      (vertices_number + vertex_chunk_size - 1) / vertex_chunk_size
    return vertex_chunk_number
  }

  /**
   * Load the number of edges for the vertex chunk.
   *
   * @param chunk_index
   *   index of vertex chunk
   * @return
   *   the number of edges
   */
  def readEdgesNumber(chunk_index: Long): Long = {
    val file_path =
      prefix + "/" + edgeInfo.getEdgesNumFilePath(chunk_index, adjListType)
    val number =
      FileSystem.readValue(file_path, spark.sparkContext.hadoopConfiguration)
    return number
  }

  /** Load the total number of edges for this edge type. */
  def readEdgesNumber(): Long = {
    val vertex_chunk_number = readVertexChunkNumber
    var number: Long = 0
    for (i <- 0L until vertex_chunk_number) {
      number += readEdgesNumber(i)
    }
    return number
  }

  /**
   * Load a single offset chunk as a DataFrame.
   *
   * @param chunk_index
   *   index of offset chunk
   * @return
   *   offset chunk DataFrame. Raise IllegalArgumentException if adjListType is
   *   not AdjListType.ordered_by_source or AdjListType.ordered_by_dest.
   */
  def readOffset(chunk_index: Long): DataFrame = {
    if (
      adjListType != AdjListType.ordered_by_source && adjListType != AdjListType.ordered_by_dest
    ) {
      throw new IllegalArgumentException(
        "Adj list type must be ordered_by_source or ordered_by_dest."
      )
    }
    readFile(
      FileType.FileTypeToString(edgeInfo.getAdjListFileType(adjListType)),
      prefix + edgeInfo.getAdjListOffsetFilePath(chunk_index, adjListType)
    )
  }

  /**
   * Load a single AdjList chunk as a DataFrame.
   *
   * @param vertex_chunk_index
   *   index of vertex chunk
   * @param chunk_index
   *   index of AdjList chunk.
   * @return
   *   AdjList chunk DataFrame
   */
  def readAdjListChunk(
      vertex_chunk_index: Long,
      chunk_index: Long
  ): DataFrame =
    readFile(
      FileType.FileTypeToString(edgeInfo.getAdjListFileType(adjListType)),
      prefix + edgeInfo.getAdjListFilePath(
        vertex_chunk_index,
        chunk_index,
        adjListType
      )
    )

  /** Reads one chunk file with the reader of its file type. */
  private def readFile(fileType: String, path: String): DataFrame =
    spark.read.format(fileType).option("header", "true").load(path)

  /**
   * Load all AdjList chunks for a vertex chunk as a DataFrame.
   *
   * @param vertex_chunk_index
   *   index of vertex chunk.
   * @param addIndex
   *   flag that add edge index column or not in the final DataFrame.
   * @return
   *   DataFrame of all AdjList chunks of vertices in given vertex chunk.
   */
  def readAdjListForVertexChunk(
      vertex_chunk_index: Long,
      addIndex: Boolean = true
  ): DataFrame =
    read(Seq.empty, adjacency = true, addIndex, Some(vertex_chunk_index))

  /**
   * Load all AdjList chunks for this edge type as a DataFrame.
   *
   * @param addIndex
   *   flag that add index column or not in the final DataFrame.
   * @return
   *   DataFrame of all AdjList chunks.
   */
  def readAllAdjList(addIndex: Boolean = true): DataFrame =
    read(Seq.empty, adjacency = true, addIndex)

  /**
   * Reads the adjacency list and property groups of this layout in one scan,
   * with the columns in the legacy order: the edge index (if asked), the
   * endpoints (if asked), then the properties.
   */
  private def read(
      groups: Seq[PropertyGroup],
      adjacency: Boolean,
      addIndex: Boolean,
      vertexChunk: Option[Long] = None
  ): DataFrame = {
    groups.foreach { propertyGroup =>
      if (edgeInfo.containPropertyGroup(propertyGroup) == false) {
        throw new IllegalArgumentException(
          "Edge info does not contain property group or adj list type."
        )
      }
    }
    val all = LegacyBridge
      .reader(
        spark,
        LegacyBridge.edgeOptions(prefix, edgeInfo, adjListType, groups)
      )
      // the index of a vertex chunk read starts at 0 in that chunk
      .option(GraphArOptions.WithEdgeIndex, addIndex && vertexChunk.isEmpty)
      .load()
    // a vertex chunk is a range of the aligned endpoint; the scan prunes the
    // other parts from this filter
    val df = vertexChunk match {
      case None => all
      case Some(chunk) =>
        val (aligned, chunkSize) =
          if (
            adjListType == AdjListType.ordered_by_source ||
            adjListType == AdjListType.unordered_by_source
          ) (GeneralParams.srcIndexCol, edgeInfo.getSrc_chunk_size())
          else (GeneralParams.dstIndexCol, edgeInfo.getDst_chunk_size())
        all.filter(
          col(aligned) >= chunk * chunkSize &&
            col(aligned) < (chunk + 1) * chunkSize
        )
    }
    val endpoints =
      if (adjacency) Seq(GeneralParams.srcIndexCol, GeneralParams.dstIndexCol)
      else Nil
    val properties = groups.flatMap(
      _.getProperties.asScala.map(_.getName)
    )
    val columns = (endpoints ++ properties).map(c => df.col(s"`$c`"))
    if (!addIndex) df.select(columns: _*)
    else if (vertexChunk.isEmpty)
      df.select(df.col(GeneralParams.edgeIndexCol) +: columns: _*)
    else
      // a file scan has a stable layout, so no checkpoint is needed
      IndexGenerator.withDenseIndex(
        df.select(columns: _*),
        GeneralParams.edgeIndexCol,
        checkpoint = false
      )
  }

  /**
   * Load a single edge property chunk as a DataFrame.
   *
   * @param propertyGroup
   *   property group.
   * @param vertex_chunk_index
   *   index of vertex chunk.
   * @param chunk_index
   *   index of property group chunk.
   * @return
   *   property group chunk DataFrame. If edge info does not contain the
   *   property group, raise an IllegalArgumentException error.
   */
  def readEdgePropertyChunk(
      propertyGroup: PropertyGroup,
      vertex_chunk_index: Long,
      chunk_index: Long
  ): DataFrame = {
    if (edgeInfo.containPropertyGroup(propertyGroup) == false) {
      throw new IllegalArgumentException(
        "Edge info does not contain property group or adj list type."
      )
    }
    readFile(
      propertyGroup.getFile_type(),
      prefix + edgeInfo.getPropertyFilePath(
        propertyGroup,
        adjListType,
        vertex_chunk_index,
        chunk_index
      )
    )
  }

  /**
   * Load the chunks for a property group of a vertex chunk as a DataFrame.
   *
   * @param propertyGroup
   *   property group.
   * @param vertex_chunk_index
   *   index of vertex chunk.
   * @param addIndex
   *   flag that add edge index column or not in the final DataFrame.
   * @return
   *   DataFrame that contains all property group chunks of vertices in given
   *   vertex chunk. If edge info does not contain the property group, raise an
   *   IllegalArgumentException error.
   */
  def readEdgePropertyGroupForVertexChunk(
      propertyGroup: PropertyGroup,
      vertex_chunk_index: Long,
      addIndex: Boolean = true
  ): DataFrame =
    read(
      Seq(propertyGroup),
      adjacency = false,
      addIndex,
      Some(vertex_chunk_index)
    )

  /**
   * Load all chunks for a property group as a DataFrame.
   *
   * @param propertyGroup
   *   property group.
   * @param addIndex
   *   flag that add edge index column or not in the final DataFrame.
   * @return
   *   DataFrame that contains all chunks of property group. If edge info does
   *   not contain the property group, raise an IllegalArgumentException error.
   */
  def readEdgePropertyGroup(
      propertyGroup: PropertyGroup,
      addIndex: Boolean = true
  ): DataFrame = read(Seq(propertyGroup), adjacency = false, addIndex)

  /**
   * Load the chunks for multiple property groups of a vertex chunk as a
   * DataFrame.
   *
   * @param propertyGroups
   *   list of property groups.
   * @param vertex_chunk_index
   *   index of vertex chunk.
   * @param addIndex
   *   flag that add edge index column or not in the final DataFrame.
   * @return
   *   DataFrame that contains all property groups chunks of a vertex chunk.
   */
  def readMultipleEdgePropertyGroupsForVertexChunk(
      propertyGroups: java.util.ArrayList[PropertyGroup],
      vertex_chunk_index: Long,
      addIndex: Boolean = true
  ): DataFrame =
    if (propertyGroups.isEmpty) spark.emptyDataFrame
    else
      read(
        propertyGroups.asScala.toSeq,
        adjacency = false,
        addIndex,
        Some(vertex_chunk_index)
      )

  /**
   * Load the chunks for multiple property groups as a DataFrame.
   *
   * @param propertyGroups
   *   list of property groups.
   * @param addIndex
   *   flag that add edge index column or not in the final DataFrame.
   * @return
   *   DataFrame that contains all property groups chunks of edge.
   */
  def readMultipleEdgePropertyGroups(
      propertyGroups: java.util.ArrayList[PropertyGroup],
      addIndex: Boolean = true
  ): DataFrame =
    if (propertyGroups.isEmpty) spark.emptyDataFrame
    else read(propertyGroups.asScala.toSeq, adjacency = false, addIndex)

  /**
   * Load the chunks for all property groups of a vertex chunk as a DataFrame.
   *
   * @param vertex_chunk_index
   *   index of vertex chunk.
   * @param addIndex
   *   flag that add edge index column or not in the final DataFrame.
   * @return
   *   DataFrame that contains all property groups chunks of a vertex chunk.
   */
  def readAllEdgePropertyGroupsForVertexChunk(
      vertex_chunk_index: Long,
      addIndex: Boolean = true
  ): DataFrame = {
    val property_groups = edgeInfo.getProperty_groups()
    return readMultipleEdgePropertyGroupsForVertexChunk(
      property_groups,
      vertex_chunk_index,
      addIndex
    )
  }

  /**
   * Load the chunks for all property groups as a DataFrame.
   *
   * @param addIndex
   *   flag that add edge index column or not in the final DataFrame.
   * @return
   *   DataFrame that contains all property groups chunks of edge.
   */
  def readAllEdgePropertyGroups(addIndex: Boolean = true): DataFrame = {
    val property_groups = edgeInfo.getProperty_groups()
    return readMultipleEdgePropertyGroups(property_groups, addIndex)
  }

  /**
   * Load the chunks for the AdjList and all property groups for a vertex chunk
   * as a DataFrame.
   *
   * @param vertex_chunk_index
   *   index of vertex chunk
   * @param addIndex
   *   flag that add edge index column or not in the final DataFrame.
   * @return
   *   DataFrame that contains all chunks of AdjList and property groups of
   *   vertices in given vertex chunk.
   */
  def readEdgesForVertexChunk(
      vertex_chunk_index: Long,
      addIndex: Boolean = true
  ): DataFrame =
    read(
      edgeInfo.getProperty_groups().asScala.toSeq,
      adjacency = true,
      addIndex,
      Some(vertex_chunk_index)
    )

  /**
   * Load the chunks for the AdjList and all property groups as a DataFrame.
   *
   * @param addIndex
   *   flag that add edge index column or not in the final DataFrame.
   * @return
   *   DataFrame that contains all chunks of AdjList and property groups of
   *   edge.
   */
  def readEdges(addIndex: Boolean = true): DataFrame =
    read(
      edgeInfo.getProperty_groups().asScala.toSeq,
      adjacency = true,
      addIndex
    )

}
