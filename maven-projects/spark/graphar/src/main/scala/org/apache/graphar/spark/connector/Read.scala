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

import scala.collection.JavaConverters._

import org.apache.graphar.core.ChunkMath
import org.apache.graphar.info.PropertyGroup
import org.apache.graphar.info.`type`.FileType
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  BoundReference,
  GenericInternalRow,
  UnsafeProjection
}
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.execution.datasources.PartitionedFile
import org.apache.spark.sql.sources._
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * A set of row-aligned files read together: the property group files of one
 * vertex chunk, or the adjacency and property group files of one edge chunk.
 *
 * @param rows
 *   the number of rows every file must have
 * @param indexBase
 *   the id of the first row (vertex id or global edge position)
 * @param files
 *   one path per opened source
 * @param sizes
 *   the length of each file
 */
private[connector] case class AlignedChunk(
    rows: Long,
    indexBase: Long,
    files: Array[String],
    sizes: Array[Long]
) extends InputPartition

/** A column source: the files of one group, read with one Spark format. */
private[connector] case class ColumnSource(
    fileType: FileType,
    dataSchema: StructType,
    requiredSchema: StructType,
    directory: Path
)

/** Bounds on an id column, collected from pushed filters. */
private[connector] case class IdBounds(lower: Long, upper: Long) {
  def intersects(begin: Long, end: Long): Boolean =
    begin <= upper && end - 1 >= lower
}

private[connector] object IdBounds {
  val All: IdBounds = IdBounds(Long.MinValue, Long.MaxValue)

  def from(column: String, filters: Seq[Filter]): IdBounds =
    filters.foldLeft(All) { (b, f) =>
      def num(v: Any): Option[Long] = v match {
        case n: java.lang.Number => Some(n.longValue())
        case _                   => None
      }
      f match {
        case EqualTo(`column`, v) =>
          num(v).map(x => IdBounds(b.lower max x, b.upper min x)).getOrElse(b)
        case GreaterThan(`column`, v) =>
          num(v).map(x => b.copy(lower = b.lower max (x + 1))).getOrElse(b)
        case GreaterThanOrEqual(`column`, v) =>
          num(v).map(x => b.copy(lower = b.lower max x)).getOrElse(b)
        case LessThan(`column`, v) =>
          num(v).map(x => b.copy(upper = b.upper min (x - 1))).getOrElse(b)
        case LessThanOrEqual(`column`, v) =>
          num(v).map(x => b.copy(upper = b.upper min x)).getOrElse(b)
        case In(`column`, values) if values.nonEmpty =>
          val ns = values.flatMap(num)
          if (ns.length == values.length) {
            IdBounds(b.lower max ns.min, b.upper min ns.max)
          } else b
        case _ => b
      }
    }
}

/** A `graphar` table: one vertex group or one edge adjacency list. */
private[connector] class GraphArTable(
    target: GroupTarget,
    options: CaseInsensitiveStringMap
) extends org.apache.spark.sql.connector.catalog.Table
    with org.apache.spark.sql.connector.catalog.SupportsRead
    with org.apache.spark.sql.connector.catalog.SupportsWrite {
  import org.apache.spark.sql.connector.catalog.TableCapability
  import org.apache.spark.sql.connector.write.{LogicalWriteInfo, WriteBuilder}

  private val withEdgeIndex =
    GraphArOptions.bool(options, GraphArOptions.WithEdgeIndex, default = false)

  override def name(): String = target.name

  override def schema(): StructType = target match {
    case _: VertexTarget =>
      StructType(
        StructField(GraphArColumns.VertexIndex, LongType, nullable = false) +:
          target.groups.flatMap(TypeMapping.groupSchema(_).fields)
      )
    case _: EdgeTarget =>
      StructType(
        Seq(
          StructField(GraphArColumns.SrcIndex, LongType, nullable = false),
          StructField(GraphArColumns.DstIndex, LongType, nullable = false)
        ) ++
          (if (withEdgeIndex) {
             Seq(StructField(GraphArColumns.EdgeIndex, LongType, false))
           } else Nil) ++
          target.groups.flatMap(TypeMapping.groupSchema(_).fields)
      )
  }

  override def capabilities(): java.util.Set[TableCapability] =
    Set(
      TableCapability.BATCH_READ,
      TableCapability.BATCH_WRITE,
      TableCapability.TRUNCATE,
      TableCapability.ACCEPT_ANY_SCHEMA
    ).asJava

  override def newScanBuilder(
      scanOptions: CaseInsensitiveStringMap
  ): ScanBuilder = new GraphArScanBuilder(target, schema(), scanOptions)

  override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder =
    new GraphArWriteBuilder(target, info)
}

private[connector] class GraphArScanBuilder(
    target: GroupTarget,
    fullSchema: StructType,
    options: CaseInsensitiveStringMap
) extends ScanBuilder
    with SupportsPushDownRequiredColumns
    with SupportsPushDownFilters {
  private var required: StructType = fullSchema
  private var pushed: Array[Filter] = Array.empty

  override def pruneColumns(requiredSchema: StructType): Unit =
    required = requiredSchema

  /** Filters on the id column prune chunks; Spark re-checks all of them. */
  override def pushFilters(filters: Array[Filter]): Array[Filter] = {
    val column = target match {
      case _: VertexTarget => GraphArColumns.VertexIndex
      case e: EdgeTarget   => e.alignedColumn
    }
    pushed = filters.filter(_.references.toSeq == Seq(column))
    filters
  }

  override def pushedFilters(): Array[Filter] = pushed

  override def build(): Scan =
    new GraphArScan(target, required, pushed.toSeq, options)
}

private[connector] class GraphArScan(
    target: GroupTarget,
    readSchema: StructType,
    filters: Seq[Filter],
    options: CaseInsensitiveStringMap
) extends Scan
    with Batch
    with SupportsReportStatistics {
  import GraphArColumns._

  private val spark = SparkSession.active
  private val formatOptions = GraphArOptions.formatOptions(options)
  private val conf: Configuration =
    spark.sessionState.newHadoopConfWithOptions(formatOptions)

  /**
   * What the scan reads, without any I/O. Two scans with the same key read the
   * same rows, so Spark can reuse the exchange or subquery of one for the
   * other, as it does for its own file scans.
   */
  private lazy val key: Seq[Any] = {
    val (kind, yaml, adj) = target match {
      case v: VertexTarget => ("vertex", v.info.dump(), "")
      case e: EdgeTarget   => ("edge", e.info.dump(), e.adjList.toString)
    }
    Seq(
      kind,
      target.root,
      yaml,
      adj,
      target.groups.map(GroupNames.name),
      readSchema,
      filters.toSet,
      formatOptions
    )
  }

  override def equals(other: Any): Boolean = other match {
    case that: GraphArScan => key == that.key
    case _                 => false
  }

  override def hashCode(): Int = key.hashCode()

  override def readSchema(): StructType = readSchema
  override def description(): String =
    s"${target.name} [${readSchema.fieldNames.mkString(", ")}]"
  override def toBatch: Batch = this

  /** The groups with at least one required column, and their columns. */
  private lazy val sources: Seq[ColumnSource] = {
    val groupSources = target.groups.flatMap { group =>
      val schema = TypeMapping.groupSchema(group)
      val needed = StructType(
        schema.fields.filter(f => readSchema.fieldNames.contains(f.name))
      )
      if (needed.isEmpty) None
      else {
        val dir = target match {
          case v: VertexTarget =>
            Files.resolve(v.root, v.info.getPropertyGroupUri(group))
          case e: EdgeTarget =>
            Files.resolve(e.root, e.info.getPropertyGroupUri(group, e.adjList))
        }
        Some(
          ColumnSource(
            group.getFileType,
            dataSchema(group.getFileType, schema, dir),
            needed,
            dir
          )
        )
      }
    }
    target match {
      case e: EdgeTarget =>
        val adjSchema = StructType(
          Seq(
            StructField(SrcIndex, LongType, nullable = false),
            StructField(DstIndex, LongType, nullable = false)
          )
        )
        val needed = StructType(
          adjSchema.fields.filter(f => readSchema.fieldNames.contains(f.name))
        )
        if (needed.isEmpty) groupSources
        else {
          val dir = Files.resolve(e.root, e.info.getAdjacentListUri(e.adjList))
          ColumnSource(
            e.fileType,
            dataSchema(e.fileType, adjSchema, dir),
            needed,
            dir
          ) +: groupSources
        }
      case _ => groupSources
    }
  }

  /**
   * The schema of the files. Parquet, ORC and JSON are read by column name; CSV
   * is positional, so its columns come from the header of a chunk file.
   */
  private def dataSchema(
      fileType: FileType,
      schema: StructType,
      dir: Path
  ): StructType = fileType match {
    case FileType.CSV =>
      val fs = dir.getFileSystem(conf)
      val files = fs.listFiles(dir, true)
      var header: Option[String] = None
      while (header.isEmpty && files.hasNext) {
        val status = files.next()
        if (!status.getPath.getName.startsWith(".") && status.getLen > 0) {
          val in = fs.open(status.getPath)
          try {
            header = Option(
              new java.io.BufferedReader(
                new java.io.InputStreamReader(in, "UTF-8")
              ).readLine()
            )
          } finally in.close()
        }
      }
      val delimiter = formatOptions.getOrElse("sep", ",")
      header match {
        case None => schema
        case Some(line) =>
          StructType(
            line.split(java.util.regex.Pattern.quote(delimiter)).map { name =>
              val clean = name.trim.stripPrefix("\"").stripSuffix("\"")
              schema
                .find(_.name == clean)
                .getOrElse(StructField(clean, StringType))
            }
          )
      }
    case _ => schema
  }

  /** The sizes of the files under the source directories, by path. */
  private def listSizes(): Map[Path, Long] =
    sources
      .map(_.directory)
      .distinct
      .flatMap { dir =>
        val fs = dir.getFileSystem(conf)
        if (!fs.exists(dir)) Nil
        else {
          val it = fs.listFiles(dir, true)
          val out = scala.collection.mutable.ArrayBuffer.empty[(Path, Long)]
          while (it.hasNext) {
            val s = it.next()
            out += fs.makeQualified(s.getPath) -> s.getLen
          }
          out
        }
      }
      .toMap

  /** The chunks to read; planned once, for the statistics and the batch. */
  private lazy val planned: Array[AlignedChunk] = (target match {
    case v: VertexTarget => planVertices(v)
    case e: EdgeTarget   => planEdges(e)
  })

  override def planInputPartitions(): Array[InputPartition] =
    planned.map(c => c: InputPartition)

  /**
   * The row count is exact: it comes from the vertex and edge counts of the
   * pruned chunks. The size follows Spark's file scans (the bytes of the files
   * read, times `spark.sql.sources.fileCompressionFactor`), plus 8 bytes per
   * row for each id column that is generated rather than read from a file.
   */
  override def estimateStatistics(): Statistics = {
    val rows = planned.map(_.rows).sum
    val fileBytes = planned.map(_.sizes.sum).sum
    val factor = spark.sessionState.conf.fileCompressionFactor
    val fromFiles = sources.flatMap(_.requiredSchema.fieldNames).toSet
    val generated = readSchema.fieldNames.count(n => !fromFiles.contains(n))
    val size = (fileBytes * factor).toLong + rows * 8L * generated
    new Statistics {
      override def sizeInBytes(): java.util.OptionalLong =
        java.util.OptionalLong.of(math.max(size, 1L))
      override def numRows(): java.util.OptionalLong =
        java.util.OptionalLong.of(rows)
    }
  }

  private def qualified(path: Path): Path =
    path.getFileSystem(conf).makeQualified(path)

  private def sizesOf(
      sizes: Map[Path, Long],
      paths: Array[Path]
  ): Array[Long] =
    paths.map { p =>
      sizes.getOrElse(
        qualified(p),
        throw new IllegalStateException(s"Missing GraphAr chunk file $p.")
      )
    }

  private def planVertices(v: VertexTarget): Array[AlignedChunk] = {
    val count = Files.readLong(v.vertexCountPath, conf)
    val chunks = ChunkMath.chunkCount(count, v.chunkSize)
    val bounds = IdBounds.from(VertexIndex, filters)
    val sizes = listSizes()
    val groups: Seq[PropertyGroup] = sources.flatMap { s =>
      v.groups.find(g =>
        qualified(Files.resolve(v.root, v.info.getPropertyGroupUri(g))) ==
          qualified(s.directory)
      )
    }
    (0L until chunks).flatMap { chunk =>
      val first = chunk * v.chunkSize
      val width = ChunkMath.chunkWidth(count, v.chunkSize, chunk)
      if (!bounds.intersects(first, first + width)) None
      else {
        val paths = groups
          .map(g =>
            Files.resolve(v.root, v.info.getPropertyGroupChunkUri(g, chunk))
          )
          .toArray
        Some(
          AlignedChunk(
            width,
            first,
            paths.map(_.toString),
            sizesOf(sizes, paths)
          )
        )
      }
    }.toArray
  }

  private def planEdges(e: EdgeTarget): Array[AlignedChunk] = {
    val vertexCount = Files.readLong(e.vertexCountPath, conf)
    val parts = ChunkMath.chunkCount(vertexCount, e.alignedChunkSize)
    val counts = readEdgeCounts(e, parts)
    val bounds = IdBounds.from(e.alignedColumn, filters)
    val sizes = listSizes()
    val withAdj = sources.headOption.exists(s =>
      qualified(s.directory) ==
        qualified(Files.resolve(e.root, e.info.getAdjacentListUri(e.adjList)))
    )
    val groups = sources.drop(if (withAdj) 1 else 0).flatMap { s =>
      e.groups.find(g =>
        qualified(
          Files.resolve(e.root, e.info.getPropertyGroupUri(g, e.adjList))
        ) ==
          qualified(s.directory)
      )
    }
    var base = 0L
    (0L until parts).flatMap { part =>
      val partBase = base
      base += counts(part.toInt)
      val first = part * e.alignedChunkSize
      val last = math.min(first + e.alignedChunkSize, vertexCount)
      if (!bounds.intersects(first, last)) Nil
      else {
        val edgeChunks =
          ChunkMath.chunkCount(counts(part.toInt), e.edgeChunkSize)
        (0L until edgeChunks).map { j =>
          val rows =
            ChunkMath.chunkWidth(counts(part.toInt), e.edgeChunkSize, j)
          val adj =
            if (withAdj) {
              Seq(
                Files.resolve(
                  e.root,
                  e.info.getAdjacentListChunkUri(e.adjList, part, j)
                )
              )
            } else Nil
          val paths = (adj ++ groups.map { g =>
            Files.resolve(
              e.root,
              e.info.getPropertyGroupChunkUri(g, e.adjList, part, j)
            )
          }).toArray
          AlignedChunk(
            rows,
            partBase + j * e.edgeChunkSize,
            paths.map(_.toString),
            sizesOf(sizes, paths)
          )
        }
      }
    }.toArray
  }

  /** Reads the `edge_count` files of all parts in parallel. */
  private def readEdgeCounts(e: EdgeTarget, parts: Long): Array[Long] =
    Parallel
      .map(0L until parts)(p => Files.readLong(e.edgeCountPath(p), conf))
      .toArray

  override def createReaderFactory(): PartitionReaderFactory = {
    val readers = sources.map { s =>
      PhysicalFormat.readerFunction(
        spark,
        s.fileType,
        s.dataSchema,
        s.requiredSchema,
        formatOptions
      )
    }
    // Where every output column comes from: (source, ordinal) or the index.
    val indexColumn = target match {
      case _: VertexTarget => VertexIndex
      case _: EdgeTarget   => EdgeIndex
    }
    val mapping: Seq[(Int, Int)] = readSchema.fields.toSeq.map { f =>
      if (f.name == indexColumn) (-1, 0)
      else {
        val s = sources.indexWhere(_.requiredSchema.fieldNames.contains(f.name))
        (s, sources(s).requiredSchema.fieldIndex(f.name))
      }
    }
    new AlignedChunkReaderFactory(
      readers,
      sources.map(_.requiredSchema),
      mapping,
      readSchema
    )
  }
}

private[connector] class AlignedChunkReaderFactory(
    readers: Seq[PartitionedFile => Iterator[InternalRow]],
    sourceSchemas: Seq[StructType],
    mapping: Seq[(Int, Int)],
    outputSchema: StructType
) extends PartitionReaderFactory {
  override def createReader(
      partition: InputPartition
  ): PartitionReader[InternalRow] =
    new AlignedChunkReader(
      partition.asInstanceOf[AlignedChunk],
      readers,
      sourceSchemas,
      mapping,
      outputSchema
    )
}

/**
 * Reads the files of one chunk in lockstep and joins their columns by row
 * position. The index column is the row position plus the chunk's base, so no
 * stored id column is needed.
 */
private[connector] class AlignedChunkReader(
    chunk: AlignedChunk,
    readers: Seq[PartitionedFile => Iterator[InternalRow]],
    sourceSchemas: Seq[StructType],
    mapping: Seq[(Int, Int)],
    outputSchema: StructType
) extends PartitionReader[InternalRow] {
  private val iterators: Array[Iterator[InternalRow]] =
    chunk.files.indices.map { i =>
      val file = PartitionedFile(
        InternalRow.empty,
        SparkPath.fromPathString(chunk.files(i)),
        0L,
        chunk.sizes(i),
        Array.empty[String],
        0L,
        chunk.sizes(i)
      )
      readers(i)(file)
    }.toArray
  private val current = new Array[InternalRow](iterators.length)
  private val buffer = new GenericInternalRow(outputSchema.length)
  private val projection = UnsafeProjection.create(
    outputSchema.fields.zipWithIndex.map { case (f, i) =>
      BoundReference(i, f.dataType, f.nullable)
    }
  )
  private var position = 0L

  override def next(): Boolean = {
    if (position == chunk.rows) {
      iterators.zipWithIndex.foreach { case (it, i) =>
        if (it.hasNext) {
          throw new IllegalStateException(
            s"${chunk.files(i)} has more than ${chunk.rows} rows."
          )
        }
      }
      return false
    }
    var i = 0
    while (i < iterators.length) {
      if (!iterators(i).hasNext) {
        throw new IllegalStateException(
          s"${chunk.files(i)} has $position rows, expected ${chunk.rows}."
        )
      }
      current(i) = iterators(i).next()
      i += 1
    }
    var c = 0
    while (c < mapping.length) {
      val (source, ordinal) = mapping(c)
      if (source < 0) buffer.setLong(c, chunk.indexBase + position)
      else {
        val row = current(source)
        buffer.update(
          c,
          if (row.isNullAt(ordinal)) null
          else row.get(ordinal, sourceSchemas(source)(ordinal).dataType)
        )
      }
      c += 1
    }
    position += 1
    true
  }

  override def get(): InternalRow = projection(buffer)

  override def close(): Unit = iterators.foreach {
    case c: java.io.Closeable => c.close()
    case _                    =>
  }
}
