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

import java.nio.channels.FileChannel
import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.util.Comparator
import java.util.concurrent.{Callable, Executors}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

import scala.collection.JavaConverters._
import scala.util.control.NonFatal

import org.apache.graphar.{AdjListType, EdgeInfo, VertexInfo}
import org.apache.graphar.reader.{EdgeReader, VertexReader}
import org.apache.graphar.writer.{EdgeWriter, VertexWriter}
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.functions.{col, count, lit, sum, udf}
import org.apache.spark.sql.types._

/** The formula of the graph, see ../../../../README.md. */
object Formula extends Serializable {
  val mul = 1000003L

  def mix(seed: Long): Long = {
    var x = seed + 0x9e3779b97f4a7c15L
    x = (x ^ (x >>> 30)) * 0xbf58476d1ce4e5b9L
    x = (x ^ (x >>> 27)) * 0x94d049bb133111ebL
    x ^ (x >>> 31)
  }

  /** A vertex by its rank: rank 0 has the most edges. */
  def rank(h: Long, vertices: Long): Long = {
    val level = java.lang.Long.numberOfTrailingZeros(h | 1 << 20)
    ((h >>> 32) * math.max(1, vertices >> (2 * level))) >>> 32
  }
  def scatter(rank: Long, vertices: Long): Long = rank * 2654435761L % vertices
  def age(v: Long): Int = java.lang.Long.remainderUnsigned(mix(v), 100).toInt

  def edge(e: Long, vertices: Long): (Long, Long) = (
    scatter(rank(mix(2 * e), vertices), vertices),
    scatter(rank(mix(2 * e + 1), vertices), vertices)
  )

  // Sums wrap around, as in the other languages.
  def edgeTerm(src: Long, dst: Long, since: Long): Long =
    (src * mul + dst) * (since + 1)
  def vertexTerm(v: Long, id: Long, age: Int, name: String): Long =
    (v + 1) * (id + age * mul + name.hashCode)
}

/** The benchmark of the Spark library, see ../../../../README.md. */
object Bench {
  import Formula._

  /** The timed part of an operation returns its check, which is not timed. */
  type Check = () => Boolean

  private def setting(name: String, otherwise: String): String =
    sys.env.getOrElse(name, otherwise)

  /** Hadoop's name for S3 is s3a. */
  private def place(name: String, otherwise: String): String =
    setting(name, otherwise).replaceFirst("^s3:", "s3a:")

  private val vertices = setting("VERTICES", "10000").toLong
  private val edges = 10 * vertices
  private val data = place("DATA", "/data/reference/")
  private val out = place("OUT", "/data/spark/")
  private val list = AdjListType.ordered_by_source
  private val next = new AtomicLong()

  private lazy val spark = SparkSession
    .builder()
    .config("spark.hadoop.fs.s3a.endpoint", setting("AWS_ENDPOINT_URL", ""))
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .getOrCreate()
  private lazy val graph = "file://" + setting("GRAPH", "/graph")
  private lazy val person =
    VertexInfo.loadVertexInfo(s"$graph/person.vertex.yml", spark)
  private lazy val knows =
    EdgeInfo.loadEdgeInfo(s"$graph/person_knows_person.edge.yml", spark)
  private lazy val edgeSum = (0L until edges).foldLeft(0L) { (sum, e) =>
    val (src, dst) = edge(e, vertices)
    sum + edgeTerm(src, dst, e)
  }
  private lazy val vertexSum = (0L until vertices).foldLeft(0L) { (sum, v) =>
    sum + vertexTerm(v, v, age(v), s"person_$v")
  }

  // ----------------------------------------------------------- the operations

  /** The rows the writers get, in memory. */
  private def people(): RDD[Row] = {
    val n = vertices
    inMemory(
      spark.sparkContext
        .range(0, n)
        .map(v => Row(v, v, age(v), s"person_$v"))
    )
  }
  private def knowsRows(): RDD[Row] = {
    val n = vertices
    inMemory(spark.sparkContext.range(0, edges).map { e =>
      val (src, dst) = edge(e, n)
      Row(src, dst, e)
    })
  }
  private def inMemory(rows: RDD[Row]): RDD[Row] = {
    rows.persist()
    rows.count()
    rows
  }

  private def writeVertices(base: String, rows: RDD[Row]): Unit = {
    val schema = new StructType()
      .add("_graphArVertexIndex", LongType)
      .add("id", LongType)
      .add("age", IntegerType)
      .add("name", StringType)
    val table = spark.createDataFrame(rows, schema)
    new VertexWriter(base, person, table, vertices).writeVertexProperties()
  }

  private def writeEdges(base: String, rows: RDD[Row]): Unit = {
    val schema = new StructType()
      .add("_graphArSrcIndex", LongType)
      .add("_graphArDstIndex", LongType)
      .add("since", LongType)
    val table = spark.createDataFrame(rows, schema)
    new EdgeWriter(base, knows, list, vertices, table).writeEdges()
  }

  private def sumOf(table: DataFrame, term: org.apache.spark.sql.Column) = {
    val row = table.agg(count(lit(1)), sum(term)).head()
    (row.getLong(0), row.getLong(1))
  }

  private def edgesRight(base: String): Boolean = {
    val table = new EdgeReader(base, knows, list, spark).readEdges(false)
    val ends = col("_graphArSrcIndex") * mul + col("_graphArDstIndex")
    sumOf(table, ends * (col("since") + 1)) == ((edges, edgeSum))
  }

  private def verticesRight(base: String): Boolean = {
    val table =
      new VertexReader(base, person, spark).readAllVertexPropertyGroups()
    val term = udf(vertexTerm _)
    val columns = Seq("_graphArVertexIndex", "id", "age", "name").map(col)
    sumOf(table, term(columns: _*)) == ((vertices, vertexSum))
  }

  /** One count is too short for the clock, so a run is 100 of them. */
  private def countAll(): Check = {
    val right = (1 to 100).forall { _ =>
      val v = new VertexReader(data, person, spark).readVerticesNumber()
      val e = new EdgeReader(data, knows, list, spark).readEdgesNumber()
      v == vertices && e == edges
    }
    () => right
  }

  private def write(
      write: String => Unit,
      right: String => Boolean,
      keep: RDD[Row]
  ): Check = {
    val place = s"${out}run${next.getAndIncrement()}/"
    val folder = !place.contains("://")
    write(place)
    if (folder) sync(Paths.get(place))
    () => {
      // what the writer left in the cache would fill the memory
      spark.catalog.clearCache()
      spark.sparkContext.getPersistentRDDs.values
        .filter(_.id != keep.id)
        .foreach(_.unpersist())
      val answer = right(place)
      if (folder) walk(Paths.get(place)).foreach(Files.delete)
      answer
    }
  }

  /**
   * On a folder a write is done when the files are on the disk: 32 at the same
   * time, as the disk is quicker then.
   */
  private def sync(folder: Path): Unit = {
    val threads = Executors.newFixedThreadPool(32)
    try {
      val all = walk(folder).map { path =>
        threads.submit(new Callable[Unit] {
          def call(): Unit = {
            val file = FileChannel.open(path, StandardOpenOption.READ)
            try file.force(true)
            finally file.close()
          }
        })
      }
      all.foreach(_.get())
    } finally threads.shutdown()
  }

  private def walk(folder: Path): Seq[Path] = {
    val all = Files.walk(folder)
    try all.sorted(Comparator.reverseOrder[Path]()).iterator.asScala.toList
    finally all.close()
  }

  // ------------------------------------------------------------ the measuring

  /**
   * Runs `op` for the warm-up and the measured time, the checks not counted.
   */
  private def measure(
      items: Long,
      reader: Int,
      time: Long,
      op: () => Check
  ): Boolean = {
    var busy, runs = 0L
    var right = true
    val lines = new StringBuilder
    while (right && (busy < time || runs < 2)) {
      val start = System.nanoTime()
      var took = 0L
      try {
        val check = op()
        took = System.nanoTime() - start
        right = check()
      } catch {
        case e @ (NonFatal(_) | _: OutOfMemoryError) =>
          if (took == 0) took = System.nanoTime() - start
          right = false
          lines ++= s"error,${oneLine(e)}\n"
      }
      took = math.max(took / 1000, 1)
      busy += took
      runs += 1
      lines ++= s"run,$reader,$took,$items,${if (right) 1 else 0}\n"
    }
    Console.out.synchronized { print(lines) }
    right
  }

  private def oneLine(e: Throwable): String =
    e.toString.linesIterator.take(3).mkString(" ")

  private def report(what: String, check: String => Boolean): Unit = {
    val answer =
      try { if (check(data)) "right" else "WRONG" }
      catch { case NonFatal(e) => "FAILED: " + oneLine(e) }
    println(s"check,$what,$answer")
  }

  def main(args: Array[String]): Unit = {
    if (Set("csr", "neighbors")(args(0))) {
      println("unsupported,the Spark library has no such reader")
      return
    }
    spark.sparkContext // the session is part of the start
    val started = setting("STARTED", "0").toDouble
    println(s"startup,${(System.currentTimeMillis() - started * 1000).toLong}")

    val same = (right: Boolean) => () => right
    val (items, op): (Long, () => Check) = args(0) match {
      case "generate" =>
        writeVertices(out, people())
        writeEdges(out, knowsRows())
        return
      case "check" =>
        report("vertices", verticesRight)
        report("edges", edgesRight)
        return
      case "write_vertices" =>
        val rows = people()
        (vertices, () => write(writeVertices(_, rows), verticesRight, rows))
      case "write_edges" =>
        val rows = knowsRows()
        (edges, () => write(writeEdges(_, rows), edgesRight, rows))
      case "read_edges" => (edges, () => same(edgesRight(data)))
      case "count"      => (100L, () => countAll())
    }
    edgeSum + vertexSum // before the time starts
    val time = setting("SECONDS_TOTAL", "12").toLong * 1000000
    val right = new AtomicBoolean(true)
    val readers = (0 until setting("READERS", "1").toInt).map { r =>
      new Thread(() => if (!measure(items, r, time, op)) right.set(false))
    }
    readers.foreach(_.start())
    readers.foreach(_.join())
    Files
      .readAllLines(Paths.get("/proc/self/status"))
      .asScala
      .filter(_.startsWith("VmHWM:"))
      .foreach(line => println("peak_kb," + line.replaceAll("\\D", "")))
    System.out.flush()
    sys.exit(if (right.get) 0 else 1)
  }
}
