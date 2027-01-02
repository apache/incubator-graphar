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

import java.nio.file.{Files => JFiles, Path => JPath}

import scala.util.Random

import org.apache.graphar.spark.BaseTestSuite
import org.apache.graphar.core.ControlFileCodec
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.LongType

class TestGraphArDataSource extends BaseTestSuite {
  import GraphArColumns._

  private def vertexYaml(chunkSize: Long, fileType: String = "parquet") =
    s"""type: person
       |chunk_size: $chunkSize
       |prefix: vertex/person/
       |property_groups:
       |  - properties:
       |      - name: id
       |        data_type: int64
       |        is_primary: true
       |    file_type: $fileType
       |  - properties:
       |      - name: name
       |        data_type: string
       |        is_primary: false
       |      - name: age
       |        data_type: int32
       |        is_primary: false
       |    file_type: $fileType
       |version: gar/v1
       |""".stripMargin

  private def edgeYaml(vertexChunk: Long, edgeChunk: Long) =
    s"""src_type: person
       |edge_type: knows
       |dst_type: person
       |chunk_size: $edgeChunk
       |src_chunk_size: $vertexChunk
       |dst_chunk_size: $vertexChunk
       |directed: true
       |prefix: edge/person_knows_person/
       |adj_lists:
       |  - ordered: true
       |    aligned_by: src
       |    file_type: parquet
       |  - ordered: true
       |    aligned_by: dst
       |    file_type: parquet
       |  - ordered: false
       |    aligned_by: src
       |    file_type: parquet
       |property_groups:
       |  - properties:
       |      - name: weight
       |        data_type: double
       |        is_primary: false
       |    file_type: parquet
       |  - properties:
       |      - name: since
       |        data_type: int64
       |        is_primary: false
       |    file_type: parquet
       |version: gar/v1
       |""".stripMargin

  private def tempRoot(): JPath = JFiles.createTempDirectory("graphar-ds")

  private def readLong(path: JPath): Long =
    ControlFileCodec.decode(JFiles.readAllBytes(path))

  private def vertices(count: Int, chunkSize: Long): DataFrame =
    spark
      .range(count)
      .select(
        col("id").as(VertexIndex),
        (col("id") * 10).as("id"),
        concat(lit("p"), col("id")).as("name"),
        (col("id") % 90).cast("int").as("age")
      )
      .transform(
        GraphArFunctions.withVertexChunkIndex(_, VertexIndex, chunkSize)
      )
      .repartition(7) // shuffled input; the source must order it

  private def writeVertices(
      df: DataFrame,
      root: JPath,
      yaml: String,
      groups: Option[String] = None
  ): Unit = {
    val writer = df.write
      .format("graphar")
      .option("vertexInfo", yaml)
      .option("root", root.toString)
      .mode("overwrite")
    groups.fold(writer)(g => writer.option("propertyGroups", g)).save()
  }

  private def readVertices(root: JPath, yaml: String): DataFrame =
    spark.read
      .format("graphar")
      .option("vertexInfo", yaml)
      .option("root", root.toString)
      .load()

  test("vertex groups round trip through more than ten chunks") {
    val root = tempRoot()
    val yaml = vertexYaml(2)
    val input = vertices(25, 2)
    writeVertices(input, root, yaml)

    assert(readLong(root.resolve("vertex/person/vertex_count")) == 25)
    val nameDir = root.resolve("vertex/person/name_age")
    (0 until 13).foreach { k =>
      val rows = spark.read.parquet(nameDir.resolve(s"chunk$k").toString)
      assert(rows.count() == (if (k == 12) 1 else 2), s"chunk$k")
      assert(rows.columns.toSeq == Seq("name", "age"))
    }

    val output = readVertices(root, yaml)
    assert(
      output.schema.fieldNames.toSeq ==
        Seq(VertexIndex, "id", "name", "age")
    )
    val expected = input.drop(VertexChunkIndex).collect().toSet
    assert(output.collect().toSet == expected)
    // the id comes from the row position, so it matches the stored key
    assert(output.filter(col("id") =!= col(VertexIndex) * 10).count() == 0)
  }

  test("a vertex group can be written by its own job") {
    val root = tempRoot()
    val yaml = vertexYaml(4)
    val input = vertices(10, 4)
    writeVertices(input, root, yaml, Some("id"))
    writeVertices(input, root, yaml, Some("name_age"))
    assert(readVertices(root, yaml).count() == 10)
    // a different number of vertices is rejected
    val e = intercept[Exception] {
      writeVertices(vertices(9, 4), root, yaml, Some("id"))
    }
    assert(e.getMessage.contains("vertices"))
  }

  test("vertex column pruning and id filters prune chunks") {
    val root = tempRoot()
    val yaml = vertexYaml(5)
    writeVertices(vertices(50, 5), root, yaml)
    val df = readVertices(root, yaml)
      .filter(col(VertexIndex) >= 12 && col(VertexIndex) < 17)
      .select(VertexIndex, "name")
    assert(df.rdd.getNumPartitions == 2)
    assert(df.collect().map(_.getLong(0)).sorted.toSeq == (12L until 17L))
  }

  test("vertex writes reject ids that are not dense") {
    val root = tempRoot()
    val yaml = vertexYaml(4)
    val gappy = vertices(10, 4).filter(col(VertexIndex) =!= 5)
    intercept[Exception](writeVertices(gappy, root, yaml))
  }

  test("CSV vertex groups round trip") {
    val root = tempRoot()
    val yaml = vertexYaml(3, "csv")
    val input = vertices(11, 3)
    writeVertices(input, root, yaml)
    val output = readVertices(root, yaml)
    assert(
      output.collect().toSet == input.drop(VertexChunkIndex).collect().toSet
    )
  }

  private def edges(vertexCount: Int, chunkSize: Long, bySrc: Boolean) = {
    val rnd = new Random(42)
    // vertices 8..11 have no out-edges, so part 2 is empty for CSR
    val rows = (0 until 200).map { _ =>
      var src = rnd.nextInt(vertexCount).toLong
      while (src >= 8 && src < 12) src = rnd.nextInt(vertexCount).toLong
      val dst = rnd.nextInt(vertexCount).toLong
      (src, dst, rnd.nextDouble(), rnd.nextInt(1000).toLong)
    } ++ Seq((0L, 1L, 0.5, 1L), (0L, 1L, 0.25, 2L)) // parallel edges
    val aligned = if (bySrc) SrcIndex else DstIndex
    spark
      .createDataFrame(rows)
      .toDF(SrcIndex, DstIndex, "weight", "since")
      .transform(GraphArFunctions.withVertexChunkIndex(_, aligned, chunkSize))
      .repartition(5)
  }

  private def writeEdges(
      df: DataFrame,
      root: JPath,
      yaml: String,
      adjList: String,
      vertexCount: Long,
      extra: Map[String, String] = Map.empty
  ): Unit =
    df.write
      .format("graphar")
      .option("edgeInfo", yaml)
      .option("root", root.toString)
      .option("adjListType", adjList)
      .option("alignedVertexCount", vertexCount)
      .options(extra)
      .mode("overwrite")
      .save()

  private def readEdges(
      root: JPath,
      yaml: String,
      adjList: String,
      extra: Map[String, String] = Map.empty
  ): DataFrame =
    spark.read
      .format("graphar")
      .option("edgeInfo", yaml)
      .option("root", root.toString)
      .option("adjListType", adjList)
      .options(extra)
      .load()

  test("ordered edges follow the offset chunk rules of the format") {
    val root = tempRoot()
    val (vertexCount, vertexChunk, edgeChunk) = (25, 4L, 3L)
    val yaml = edgeYaml(vertexChunk, edgeChunk)
    val input = edges(vertexCount, vertexChunk, bySrc = true)
    writeEdges(input, root, yaml, "ordered_by_source", vertexCount)

    val base = root.resolve("edge/person_knows_person/ordered_by_source")
    assert(readLong(base.resolve("vertex_count")) == vertexCount)
    val parts = 7
    var total = 0L
    (0 until parts).foreach { p =>
      val count = readLong(base.resolve(s"edge_count$p"))
      total += count
      val offsets = spark.read.parquet(base.resolve(s"offset/chunk$p").toString)
      assert(offsets.schema.head.dataType == LongType)
      val values = offsets.collect().map(_.getLong(0))
      val width = math.min(vertexChunk, vertexCount - p * vertexChunk)
      assert(values.length == width + 1, s"offset chunk $p")
      assert(values.head == 0 && values.last == count)
      assert(values.sliding(2).forall(w => w(0) <= w(1)))
      if (count > 0) {
        val adj = (0L until (count + edgeChunk - 1) / edgeChunk).flatMap { j =>
          spark.read
            .parquet(base.resolve(s"adj_list/part$p/chunk$j").toString)
            .collect()
            .map(r => (r.getLong(0), r.getLong(1)))
        }
        assert(adj.length == count)
        assert(adj == adj.sorted, s"part $p is sorted by (src, dst)")
        // offsets point at the edges of each vertex
        values.indices.dropRight(1).foreach { i =>
          val vertex = p * vertexChunk + i
          adj.slice(values(i).toInt, values(i + 1).toInt).foreach { e =>
            assert(e._1 == vertex)
          }
        }
      } else {
        assert(!JFiles.exists(base.resolve(s"adj_list/part$p")))
      }
    }
    assert(total == input.count())

    val output = readEdges(root, yaml, "ordered_by_source")
    assert(
      output.collect().toSet ==
        input.drop(VertexChunkIndex).collect().toSet
    )
  }

  test("CSC and COO layouts round trip") {
    val root = tempRoot()
    val yaml = edgeYaml(4, 3)
    val bySrc = edges(25, 4, bySrc = true)
    val byDst = edges(25, 4, bySrc = false)
    writeEdges(byDst, root, yaml, "ordered_by_dest", 25)
    writeEdges(bySrc, root, yaml, "unordered_by_source", 25)
    val expected = bySrc.drop(VertexChunkIndex).collect().toSet
    assert(readEdges(root, yaml, "ordered_by_dest").collect().toSet == expected)
    assert(
      readEdges(root, yaml, "unordered_by_source").collect().toSet == expected
    )
    assert(
      !JFiles.exists(
        root.resolve("edge/person_knows_person/unordered_by_source/offset")
      )
    )
  }

  test("edge groups written by separate jobs stay row-aligned") {
    val root = tempRoot()
    val yaml = edgeYaml(4, 3)
    val input = edges(25, 4, bySrc = true).cache()
    writeEdges(
      input,
      root,
      yaml,
      "ordered_by_source",
      25,
      Map("propertyGroups" -> "")
    )
    writeEdges(
      input,
      root,
      yaml,
      "ordered_by_source",
      25,
      Map("propertyGroups" -> "weight", "writeAdjList" -> "false")
    )
    writeEdges(
      input,
      root,
      yaml,
      "ordered_by_source",
      25,
      Map("propertyGroups" -> "since", "writeAdjList" -> "false")
    )
    val output = readEdges(root, yaml, "ordered_by_source")
    assert(
      output.collect().toSet == input.drop(VertexChunkIndex).collect().toSet
    )
  }

  test("edge groups written alone must match the adjacency list") {
    val root = tempRoot()
    val yaml = edgeYaml(4, 3)
    val input = edges(25, 4, bySrc = true).cache()
    def writeGroup(df: DataFrame): Unit =
      writeEdges(
        df,
        root,
        yaml,
        "ordered_by_source",
        25,
        Map("propertyGroups" -> "weight", "writeAdjList" -> "false")
      )

    // without an adjacency list the groups are written unchecked
    writeGroup(input.filter(col(VertexChunkIndex) =!= 1))

    writeEdges(
      input,
      root,
      yaml,
      "ordered_by_source",
      25,
      Map("propertyGroups" -> "")
    )
    val layout = filesUnder(root)

    // part 0 loses one edge: its task fails when the part ends
    val fewer = input.filter(!(col(SrcIndex) === 0 && col("since") === 1))
    val fewerError = intercept[Exception](writeGroup(fewer))
    assert(messages(fewerError).contains("but its adjacency list has"))
    assert(filesUnder(root) == layout)

    // part 0 gains one edge: its task fails at the extra row
    val extra = input.union(input.filter(col(SrcIndex) === 0).limit(1))
    val extraError = intercept[Exception](writeGroup(extra))
    assert(messages(extraError).contains("more edges than"))
    assert(filesUnder(root) == layout)

    // part 1 is missing: no task sees it, the driver fails before publishing
    val missing = input.filter(col(VertexChunkIndex) =!= 1)
    val missingError = intercept[Exception](writeGroup(missing))
    assert(messages(missingError).contains("part 1: 0 written"))
    assert(filesUnder(root) == layout)

    writeGroup(input)
    assert(
      readEdges(root, yaml, "ordered_by_source")
        .select(SrcIndex, DstIndex, "weight")
        .collect()
        .toSet ==
        input.select(SrcIndex, DstIndex, "weight").collect().toSet
    )
  }

  test("edge index and aligned-vertex filters") {
    val root = tempRoot()
    val yaml = edgeYaml(4, 3)
    val input = edges(25, 4, bySrc = true)
    writeEdges(input, root, yaml, "ordered_by_source", 25)
    val all = readEdges(
      root,
      yaml,
      "ordered_by_source",
      Map("withEdgeIndex" -> "true")
    ).collect()
    assert(
      all.map(_.getAs[Long](EdgeIndex)).sorted.toSeq == (0L until all.length)
    )
    val everything = readEdges(root, yaml, "ordered_by_source")
    val some = everything.filter(col(SrcIndex) === 13)
    // only the edge chunks of part 13 / 4 = 3 are planned
    val part3 = readLong(
      root.resolve("edge/person_knows_person/ordered_by_source/edge_count3")
    )
    assert(some.rdd.getNumPartitions == (part3 + 2) / 3)
    assert(some.rdd.getNumPartitions < everything.rdd.getNumPartitions)
    assert(
      some.collect().toSet ==
        input
          .drop(VertexChunkIndex)
          .filter(col(SrcIndex) === 13)
          .collect()
          .toSet
    )
  }

  test("read the ldbc sample written by other implementations") {
    val path = testData + "/ldbc_sample/parquet/ldbc_sample.graph.yml"
    val people = spark.read
      .format("graphar")
      .option("path", path)
      .option("vertexType", "person")
      .load()
    assert(people.count() == 903)
    assert(
      people
        .filter(col(VertexIndex) === 0)
        .select("id")
        .head()
        .getLong(0) == 933L
    )
    val knows = spark.read
      .format("graphar")
      .option("path", path)
      .option("srcType", "person")
      .option("edgeType", "knows")
      .option("dstType", "person")
      .option("adjListType", "ordered_by_source")
      .load()
    assert(knows.count() == 6626)
    assert(knows.columns.contains("creationDate"))
  }

  test(
    "an edge write is a constant number of Spark jobs, whatever the chunks"
  ) {
    val root = tempRoot()
    // 2000 parts of one vertex each, edge chunks of 2 rows
    val yaml = edgeYaml(1, 2)
    val input = spark
      .range(20000)
      .select(
        (col("id") % 2000).as(SrcIndex),
        ((col("id") * 7) % 2000).as(DstIndex),
        rand(1).as("weight"),
        col("id").as("since")
      )
      .withColumn(VertexChunkIndex, col(SrcIndex))
    val sc = spark.sparkContext
    sc.setJobGroup("graphar-job-count", "count the jobs of one write")
    try writeEdges(input, root, yaml, "ordered_by_source", 2000)
    finally sc.clearJobGroup()
    val jobs = sc.statusTracker.getJobIdsForGroup("graphar-job-count").length
    // the shuffle-map stage and the write stage (AQE may split them in jobs)
    assert(jobs <= 3, s"$jobs jobs")
    assert(readEdges(root, yaml, "ordered_by_source").count() == 20000)
  }

  // ---------------------------------------------------------------------
  // commit protocol and input validation
  // ---------------------------------------------------------------------

  private def messages(e: Throwable): String =
    Iterator
      .iterate(e)(_.getCause)
      .takeWhile(_ != null)
      .map(t => String.valueOf(t.getMessage))
      .mkString(" | ")

  private def filesUnder(root: JPath): Seq[String] = {
    val stream = JFiles.walk(root)
    try {
      stream
        .filter(p => JFiles.isRegularFile(p))
        .map[String](p => root.relativize(p).toString)
        .toArray
        .toSeq
        .map(_.toString)
        .filterNot(_.endsWith(".crc"))
        .sorted
    } finally stream.close()
  }

  test("a failed overwrite leaves the previous layout in place") {
    val root = tempRoot()
    val yaml = vertexYaml(4)
    val before = vertices(10, 4)
    writeVertices(before, root, yaml)
    val expected = readVertices(root, yaml).collect().toSet
    val layout = filesUnder(root)

    // a task fails after the tasks of other chunks have finished
    val renamed = vertices(10, 4).withColumn("name", lit("new"))
    val failing = renamed.withColumn(
      VertexIndex,
      when(col(VertexIndex) === 9, lit(null)).otherwise(col(VertexIndex))
    )
    val taskError = intercept[Exception](writeVertices(failing, root, yaml))
    assert(messages(taskError).contains("must not be null"))
    assert(readVertices(root, yaml).collect().toSet == expected)
    assert(filesUnder(root) == layout)

    // the driver rejects the write after every task has finished
    val gappy = renamed.filter(col(VertexIndex) =!= 5)
    intercept[Exception](writeVertices(gappy, root, yaml))
    assert(readVertices(root, yaml).collect().toSet == expected)
    assert(filesUnder(root) == layout)
  }

  test("an overwrite removes the chunks of the previous layout") {
    val root = tempRoot()
    val yaml = vertexYaml(2)
    writeVertices(vertices(10, 2), root, yaml)
    writeVertices(vertices(3, 2), root, yaml)
    val groupDir = root.resolve("vertex/person/name_age")
    assert(
      filesUnder(groupDir) == Seq("chunk0", "chunk1"),
      filesUnder(groupDir)
    )
    assert(spark.read.parquet(groupDir.toString).count() == 3)
    assert(readVertices(root, yaml).count() == 3)

    val edgeYml = edgeYaml(4, 3)
    writeEdges(
      edges(25, 4, bySrc = true),
      root,
      edgeYml,
      "ordered_by_source",
      25
    )
    val small = edges(25, 4, bySrc = true).filter(col(SrcIndex) < 9)
    writeEdges(
      small.filter(col(DstIndex) < 9),
      root,
      edgeYml,
      "ordered_by_source",
      9
    )
    val base = root.resolve("edge/person_knows_person/ordered_by_source")
    val left = filesUnder(base)
    val partOf = "(?:adj_list|weight|since)/part(\\d+)/.*".r
    val chunkOf = "offset/chunk(\\d+)".r
    val countOf = "edge_count(\\d+)".r
    left.foreach {
      case partOf(p)  => assert(p.toInt < 3, left)
      case chunkOf(p) => assert(p.toInt < 3, left)
      case countOf(p) => assert(p.toInt < 3, left)
      case other      => assert(other == "vertex_count", left)
    }
    assert(
      readEdges(root, edgeYml, "ordered_by_source").collect().toSet ==
        small.filter(col(DstIndex) < 9).drop(VertexChunkIndex).collect().toSet
    )
  }

  test("null ids and edge endpoints are rejected") {
    val root = tempRoot()
    val nullId = vertices(10, 4).withColumn(
      VertexIndex,
      when(col(VertexIndex) === 3, lit(null)).otherwise(col(VertexIndex))
    )
    val vertexError =
      intercept[Exception](writeVertices(nullId, root, vertexYaml(4)))
    assert(messages(vertexError).contains(s"'$VertexIndex' is null"))

    val nullDst = edges(25, 4, bySrc = true).withColumn(
      DstIndex,
      when(col(SrcIndex) === 0, lit(null)).otherwise(col(DstIndex))
    )
    val edgeError = intercept[Exception](
      writeEdges(nullDst, root, edgeYaml(4, 3), "ordered_by_source", 25)
    )
    assert(messages(edgeError).contains(s"'$DstIndex' is null"))
  }

  test("CSV groups keep rows whose values are all null") {
    val root = tempRoot()
    val yaml = vertexYaml(3, "csv")
    // a null in the two-column group is written as "," and read back
    val nulls = vertices(11, 3)
      .withColumn(
        "name",
        when(col(VertexIndex) % 4 === 1, lit(null)).otherwise(col("name"))
      )
      .withColumn(
        "age",
        when(col(VertexIndex) % 4 === 1, lit(null)).otherwise(col("age"))
      )
    writeVertices(nulls, root, yaml)
    assert(
      readVertices(root, yaml).collect().toSet ==
        nulls.drop(VertexChunkIndex).collect().toSet
    )
    // a null in a single-column group would be dropped by the CSV writer
    val nullKey = vertices(11, 3).withColumn(
      "id",
      when(col(VertexIndex) === 4, lit(null)).otherwise(col("id"))
    )
    val error = intercept[Exception](writeVertices(nullKey, root, yaml))
    assert(messages(error).contains("single column"))
    assert(
      readVertices(root, yaml).collect().toSet ==
        nulls.drop(VertexChunkIndex).collect().toSet
    )
  }

  // ---------------------------------------------------------------------
  // planning: scan reuse, statistics, chunk column
  // ---------------------------------------------------------------------

  test("equal scans reuse an exchange and report statistics") {
    val root = tempRoot()
    val yaml = vertexYaml(4)
    writeVertices(vertices(25, 4), root, yaml)

    def ages = readVertices(root, yaml).groupBy("age").count()
    val both = ages.union(ages)
    assert(both.count() == 50)
    both.collect()
    assert(
      both.queryExecution.executedPlan.toString.contains("ReusedExchange"),
      both.queryExecution.executedPlan
    )

    def scanStats(df: DataFrame) =
      df.queryExecution.optimizedPlan.collectLeaves().head.stats
    val all = scanStats(readVertices(root, yaml))
    val pruned =
      scanStats(readVertices(root, yaml).filter(col(VertexIndex) < 8))
    assert(pruned.sizeInBytes > 0 && pruned.sizeInBytes < all.sizeInBytes)
    // Spark 4 keeps the reported row count only with the cost-based optimizer
    val cbo = spark.conf.get("spark.sql.cbo.enabled")
    spark.conf.set("spark.sql.cbo.enabled", "true")
    try {
      // the pushed id filter prunes to two chunks of four vertices
      val rows = scanStats(
        readVertices(root, yaml).filter(col(VertexIndex) < 8)
      ).rowCount
      assert(rows.contains(BigInt(8)), rows)
    } finally spark.conf.set("spark.sql.cbo.enabled", cbo)

    // small enough to broadcast, which Spark never does without statistics
    val joined = spark
      .range(1000)
      .withColumnRenamed("id", "n")
      .join(readVertices(root, yaml), col("n") === col(VertexIndex))
    joined.collect()
    assert(
      joined.queryExecution.executedPlan.toString.contains("BroadcastHashJoin"),
      joined.queryExecution.executedPlan
    )
  }

  test("the chunk column uses exact integer division") {
    val big = 9007199254740995L // 2^53 + 3, not exact as a double
    val row = spark
      .range(1)
      .select(lit(big).as("id"))
      .transform(GraphArFunctions.withVertexChunkIndex(_, "id", 3))
      .head()
    assert(row.getLong(1) == big / 3)
    // floor(id / 3) divides as double and gives the next chunk
    assert(
      spark.range(1).select(floor(lit(big) / 3)).head().getLong(0) != big / 3
    )
  }
}
