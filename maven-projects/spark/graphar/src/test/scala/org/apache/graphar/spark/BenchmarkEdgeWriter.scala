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

import org.apache.graphar.spark.writer.EdgeWriter
import org.apache.spark.sql.functions._

/**
 * Opt-in benchmark (set GAR_BENCHMARK=1): writes the CSR of a generated graph
 * through the public EdgeWriter API and prints the wall time.
 */
class BenchmarkEdgeWriter extends BaseTestSuite {
  test("benchmark EdgeWriter.writeEdges") {
    // a Boolean, not sys.env: a failed assume prints its operands
    val enabled = sys.env.get("GAR_BENCHMARK").isDefined
    assume(enabled, "set GAR_BENCHMARK to run the benchmark")
    val vertices = sys.env.getOrElse("GAR_BENCH_VERTICES", "100000").toLong
    val edges = sys.env.getOrElse("GAR_BENCH_EDGES", "1000000").toLong
    val info = EdgeInfo.loadEdgeInfo(
      testData + "/ldbc_sample/parquet/person_knows_person.edge.yml",
      spark
    ) // src/dst chunk size 100, edge chunk size 1024
    val df = spark
      .range(edges)
      .select(
        (abs(xxhash64(col("id"))) % vertices).as(GeneralParams.srcIndexCol),
        (abs(xxhash64(col("id") + 1)) % vertices).as(GeneralParams.dstIndexCol),
        concat(lit("2020-"), col("id")).as("creationDate")
      )
      .cache()
    df.count()
    val prefix = java.nio.file.Files.createTempDirectory("bench").toString + "/"
    val start = System.nanoTime()
    new EdgeWriter(prefix, info, AdjListType.ordered_by_source, vertices, df)
      .writeEdges()
    val seconds = (System.nanoTime() - start) / 1e9
    println(f"BENCHMARK vertices=$vertices edges=$edges seconds=$seconds%.1f")
  }
}
