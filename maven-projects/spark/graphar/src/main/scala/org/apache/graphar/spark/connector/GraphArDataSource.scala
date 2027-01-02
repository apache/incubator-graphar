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

import java.util

import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{Table, TableProvider}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.sources.DataSourceRegister
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * The `graphar` DataSource V2: reads and writes one group of a GraphAr dataset
 * per table — a vertex type with some of its property groups, or one adjacency
 * list of an edge type with some of its property groups.
 *
 * {{{
 * spark.read.format("graphar")
 *   .option("path", "s3a://bucket/ldbc/ldbc.graph.yml")
 *   .option("vertexType", "person")
 *   .load()
 *
 * edges   // _graphArSrcIndex, _graphArDstIndex, _graphArVertexChunkIndex, ...
 *   .write.format("graphar")
 *   .option("path", "s3a://bucket/ldbc/ldbc.graph.yml")
 *   .option("srcType", "person").option("edgeType", "knows")
 *   .option("dstType", "person").option("adjListType", "ordered_by_source")
 *   .mode("overwrite")
 *   .save()
 * }}}
 *
 * A write is one Spark job: Spark clusters the rows by
 * `_graphArVertexChunkIndex` and sorts them, and every task streams whole
 * vertex chunks or edge parts into chunk files.
 */
class GraphArDataSource extends TableProvider with DataSourceRegister {

  override def shortName(): String = "graphar"

  override def supportsExternalMetadata(): Boolean = true

  override def inferSchema(options: CaseInsensitiveStringMap): StructType =
    table(options).schema()

  override def getTable(
      schema: StructType,
      partitioning: Array[Transform],
      properties: util.Map[String, String]
  ): Table = table(new CaseInsensitiveStringMap(properties))

  private def table(options: CaseInsensitiveStringMap): GraphArTable = {
    // a jar built for another Spark line fails later with obscure linkage
    // errors; checked here, not in the constructor, because Spark instantiates
    // every registered data source when it looks up any format
    require(
      SparkShim.supports(SPARK_VERSION),
      s"This GraphAr build is for Spark ${SparkShim.line}, but runs on Spark " +
        s"$SPARK_VERSION. Use the GraphAr build for your Spark release line."
    )
    val conf = SparkSession.active.sessionState.newHadoopConfWithOptions(
      GraphArOptions.formatOptions(options)
    )
    new GraphArTable(GroupTarget.resolve(options, conf), options)
  }
}
