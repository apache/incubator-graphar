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

package org.apache.graphar.spark

import org.apache.graphar.spark.util.IndexGenerator

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.{col, udf}

class IndexGeneratorSuite extends BaseTestSuite {

  test("generate vertex index") {
    val file_path = testData + "/ldbc_sample/person_0_0.csv"
    val vertex_df = spark.read
      .option("delimiter", "|")
      .option("header", "true")
      .csv(file_path)
    assertThrows[IllegalArgumentException](
      vertex_df.schema.fieldIndex(GeneralParams.vertexIndexCol)
    )
    val df_with_index = IndexGenerator.generateVertexIndexColumn(vertex_df)
    val field_index = df_with_index.schema(GeneralParams.vertexIndexCol)
    val desc = df_with_index.describe(GeneralParams.vertexIndexCol)
  }

  test("generate edge index") {
    val file_path = testData + "/ldbc_sample/person_knows_person_0_0.csv"
    val edge_df = spark.read
      .option("delimiter", "|")
      .option("header", "true")
      .csv(file_path)
    val df_with_index = IndexGenerator.generateSrcAndDstIndexUnitedlyForEdges(
      edge_df,
      "src",
      "dst"
    )
    df_with_index.show()
  }

  test("generate edge index with vertex") {
    val vertex_path = testData + "/ldbc_sample/person_0_0.csv"
    val edge_path = testData + "/ldbc_sample/person_knows_person_0_0.csv"
    val vertex_df = spark.read
      .option("delimiter", "|")
      .option("header", "true")
      .csv(vertex_path)
    val edge_df = spark.read
      .option("delimiter", "|")
      .option("header", "true")
      .csv(edge_path)
    val vertex_mapping =
      IndexGenerator.constructVertexIndexMapping(vertex_df, "id")
    val edge_df_src_index = IndexGenerator.generateSrcIndexForEdgesFromMapping(
      edge_df,
      "src",
      vertex_mapping
    )
    edge_df_src_index.show()
    val edge_df_src_dst_index =
      IndexGenerator.generateDstIndexForEdgesFromMapping(
        edge_df_src_index,
        "dst",
        vertex_mapping
      )
    edge_df_src_dst_index.show()
  }

  // an input whose partitioning and row order change on every evaluation
  private def unstableVertices(n: Long): DataFrame = {
    val noise = udf(() => scala.util.Random.nextLong()).asNondeterministic()
    spark
      .range(0, n, 1, 7)
      .select(col("id").cast("string").as("key"), (col("id") * 3).as("value"))
      .repartition(5, noise())
  }

  private def idsByKey(df: DataFrame, key: String): Map[String, Long] =
    df.select(key, GeneralParams.vertexIndexCol)
      .collect()
      .map(r => r.getString(0) -> r.getLong(1))
      .toMap

  test("positional ids are the same in every use of the result") {
    val n = 5000L
    val (withIndex, mapping) = IndexGenerator
      .generateVertexIndexColumnAndIndexMapping(unstableVertices(n), "key")
    val first = idsByKey(withIndex, "key")
    val second = idsByKey(withIndex, "key")
    assert(first.size == n)
    assert(first.values.toSeq.sorted == (0L until n))
    assert(first == second)
    assert(idsByKey(mapping, GeneralParams.primaryCol) == first)
  }

  test("keyed ids do not depend on the layout of the input") {
    val n = 5000L
    val keyed = IndexGenerator.Keyed()
    val (withIndex, mapping) = IndexGenerator
      .generateVertexIndexColumnAndIndexMapping(
        unstableVertices(n),
        "key",
        keyed
      )
    val first = idsByKey(withIndex, "key")
    val second = idsByKey(withIndex, "key")
    val fromMapping = idsByKey(mapping, GeneralParams.primaryCol)
    assert(first.size == n)
    assert(first.values.toSeq.sorted == (0L until n))
    assert(first == second)
    assert(first == fromMapping)
    // a fresh plan over the same rows assigns the same ids
    val again = IndexGenerator.constructVertexIndexMapping(
      unstableVertices(n),
      "key",
      keyed
    )
    assert(idsByKey(again, GeneralParams.primaryCol) == first)
    // the bucket count does not change density
    val fewBuckets = IndexGenerator.constructVertexIndexMapping(
      unstableVertices(n),
      "key",
      IndexGenerator.Keyed(numBuckets = 3)
    )
    assert(
      idsByKey(fewBuckets, GeneralParams.primaryCol).values.toSeq.sorted ==
        (0L until n)
    )
  }

  test("keyless ids are fixed once assigned") {
    val n = 5000L
    val withIndex = IndexGenerator.generateVertexIndexColumn(
      unstableVertices(n)
    )
    assert(withIndex.columns.head == GeneralParams.vertexIndexCol)
    val first = idsByKey(withIndex, "key")
    val second = idsByKey(withIndex, "key")
    assert(first.values.toSeq.sorted == (0L until n))
    assert(first == second)
  }
}
