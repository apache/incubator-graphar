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

package org.apache.graphar.spark.writer

import org.apache.graphar.spark.connector.{GraphArOptions, LegacyBridge}
import org.apache.graphar.spark.{
  AdjListType,
  EdgeInfo,
  GeneralParams,
  PropertyGroup
}

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.LongType

import scala.collection.JavaConverters._

/**
 * Writes one adjacency list of an edge type.
 *
 * Each call is one Spark job of the `graphar` data source: the edges are
 * clustered by the vertex chunk of their aligned endpoint and sorted by
 * (aligned, other, properties); every task streams whole parts into adjacency,
 * offset and property chunks. The input must have `_graphArSrcIndex` and
 * `_graphArDstIndex`.
 *
 * Property groups written by separate calls stay aligned with the adjacency
 * list because the row order only depends on the input rows. The input must
 * therefore produce the same rows every time it is computed (cache it if it is
 * not deterministic).
 */
class EdgeWriter(
    prefix: String,
    edgeInfo: EdgeInfo,
    adjListType: AdjListType.Value,
    vertexNum: Long,
    edgeDf: DataFrame
) {
  validate()

  // validate data and info
  private def validate(): Unit = {
    // chunk if edge info contains the adj list type
    if (edgeInfo.containAdjList(adjListType) == false) {
      throw new IllegalArgumentException(
        "adj list type: " + AdjListType.AdjListTypeToString(
          adjListType
        ) + " not found in edge info."
      )
    }
    // check the src index and dst index column exist
    def has(name: String) =
      edgeDf.schema.exists(f => f.name == name && f.dataType == LongType)
    if (!has(GeneralParams.srcIndexCol) || !has(GeneralParams.dstIndexCol)) {
      throw new IllegalArgumentException(
        "edge DataFrame must contain src index column and dst index column."
      )
    }
  }

  private val bySource =
    adjListType == AdjListType.ordered_by_source ||
      adjListType == AdjListType.unordered_by_source

  private def write(groups: Seq[PropertyGroup], adjList: Boolean): Unit = {
    groups.foreach { propertyGroup =>
      if (edgeInfo.containPropertyGroup(propertyGroup) == false) {
        throw new IllegalArgumentException(
          "property group not contained in edge info."
        )
      }
    }
    val (alignedColumn, chunkSize) =
      if (bySource) (GeneralParams.srcIndexCol, edgeInfo.getSrc_chunk_size())
      else (GeneralParams.dstIndexCol, edgeInfo.getDst_chunk_size())
    LegacyBridge
      .withChunkColumn(edgeDf, alignedColumn, chunkSize)
      .write
      .format(LegacyBridge.Format)
      .options(
        LegacyBridge.edgeOptions(prefix, edgeInfo, adjListType, groups)
      )
      .option(GraphArOptions.AlignedVertexCount, vertexNum)
      .option(GraphArOptions.WriteAdjList, adjList)
      .mode("overwrite")
      .save()
  }

  private def allGroups: Seq[PropertyGroup] =
    edgeInfo.getProperty_groups().asScala.toSeq

  /** Generate the chunks of AdjList from edge DataFrame for this edge type. */
  def writeAdjList(): Unit = write(Seq.empty, adjList = true)

  /**
   * Generate the chunks of the property group from edge DataFrame.
   *
   * @param propertyGroup
   *   property group
   */
  def writeEdgeProperties(propertyGroup: PropertyGroup): Unit =
    write(Seq(propertyGroup), adjList = false)

  /** Generate the chunks of all property groups from edge DataFrame. */
  def writeEdgeProperties(): Unit = write(allGroups, adjList = false)

  /**
   * Generate the chunks for the AdjList and all property groups from edge
   * DataFrame in one job.
   */
  def writeEdges(): Unit = write(allGroups, adjList = true)
}
