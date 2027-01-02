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

import java.net.URI
import java.util.UUID

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer

import org.apache.graphar.core.{ChunkMath, EdgeChunkPlacement, OffsetBuilder}
import org.apache.graphar.info.{EdgeInfo, VertexInfo}
import org.apache.graphar.info.`type`.{AdjListType => SdkAdjListType}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.TaskContext
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  BoundReference,
  Cast,
  Expression,
  RowOrdering,
  UnsafeProjection
}
import org.apache.spark.sql.connector.distributions.{
  Distribution,
  Distributions
}
import org.apache.spark.sql.connector.expressions.{
  Expressions,
  SortDirection,
  SortOrder
}
import org.apache.spark.sql.connector.write._
import org.apache.spark.sql.execution.datasources.OutputWriter
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * One file written by a task, shaped like a row of a GraphAr v2 type manifest
 * so that a snapshot committer can consume the same messages later.
 */
case class GraphArFileEntry(
    kind: String,
    adjList: String,
    group: String,
    chunk: Long,
    edgeChunk: Long,
    path: String,
    rowCount: Long
)

private[connector] object GraphArFileEntry {
  val VertexGroup = "vertex_group"
  val Adjacency = "adj"
  val Offset = "offset"
  val EdgeGroup = "edge_group"
}

/**
 * The result of one write task: the files it wrote, the edge count of every
 * part it wrote, and the `(target, staging)` pairs the driver publishes.
 */
case class GraphArCommitMessage(
    entries: Array[GraphArFileEntry],
    partEdgeCounts: Array[(Long, Long)],
    staged: Array[(String, String)]
) extends WriterCommitMessage

private[connector] object GraphArCommitMessage {
  def of(messages: Array[WriterCommitMessage]): Array[GraphArCommitMessage] =
    messages.collect { case m: GraphArCommitMessage => m }

  def staged(messages: Array[WriterCommitMessage]): Seq[(String, String)] =
    of(messages).flatMap(_.staged).toSeq
}

/** Vertex or edge metadata shipped to executors as YAML. */
private[connector] case class ShippedVertexInfo(yaml: String) {
  @transient lazy val info: VertexInfo =
    new InlineGraphInfoLoader(yaml).loadVertexInfo(URI.create("v.yml"))
}

private[connector] case class ShippedEdgeInfo(yaml: String) {
  @transient lazy val info: EdgeInfo =
    new InlineGraphInfoLoader(yaml).loadEdgeInfo(URI.create("e.yml"))
}

/** Builds input-to-file projections, casting where the types differ. */
private[connector] object Projections {
  def fieldIndex(schema: StructType, name: String): Option[Int] = {
    val index = schema.fieldNames.indexOf(name)
    if (index < 0) None else Some(index)
  }

  def columns(
      input: StructType,
      target: StructType,
      timeZone: String
  ): Seq[Expression] =
    target.fields.toSeq.map { field =>
      val index = Projections
        .fieldIndex(input, field.name)
        .getOrElse(
          throw new IllegalArgumentException(
            s"The input has no column '${field.name}'. Input columns: " +
              input.fieldNames.mkString(", ")
          )
        )
      val source = input(index)
      val ref = BoundReference(index, source.dataType, source.nullable)
      if (source.dataType == field.dataType) ref
      else if (Cast.canUpCast(source.dataType, field.dataType)) {
        Cast(ref, field.dataType, Some(timeZone))
      } else {
        throw new IllegalArgumentException(
          s"Column '${field.name}' has type ${source.dataType.simpleString}, " +
            s"which cannot be written as ${field.dataType.simpleString}."
        )
      }
    }

  /** Fails on a null in a required id column, which the format cannot hold. */
  def requireNotNull(row: InternalRow, ordinal: Int, name: String): Unit =
    if (row.isNullAt(ordinal)) {
      throw new IllegalArgumentException(
        s"Column '$name' is null in a row; GraphAr ids and edge endpoints " +
          "must not be null."
      )
    }

  def requireLong(input: StructType, name: String): Int = {
    val index = Projections
      .fieldIndex(input, name)
      .getOrElse(
        throw new IllegalArgumentException(
          s"The input must have the column '$name'. Input columns: " +
            input.fieldNames.mkString(", ")
        )
      )
    if (input(index).dataType != LongType) {
      throw new IllegalArgumentException(
        s"Column '$name' must be of type bigint, not " +
          input(index).dataType.simpleString
      )
    }
    index
  }
}

private[connector] class GraphArWriteBuilder(
    target: GroupTarget,
    info: LogicalWriteInfo
) extends WriteBuilder
    with SupportsTruncate {
  private var truncated = false

  override def truncate(): WriteBuilder = {
    truncated = true
    this
  }

  override def build(): Write = {
    if (!truncated) {
      throw new UnsupportedOperationException(
        "A GraphAr v1 group cannot be appended to; write it with " +
          "mode(\"overwrite\"), which rewrites the selected groups."
      )
    }
    target match {
      case v: VertexTarget => new VertexGroupWrite(v, info)
      case e: EdgeTarget   => new EdgeGroupWrite(e, info)
    }
  }
}

/** Shared parts of the vertex and edge writes. */
private[connector] abstract class GraphArWrite(info: LogicalWriteInfo)
    extends Write
    with RequiresDistributionAndOrdering {
  protected val options: CaseInsensitiveStringMap = info.options()
  protected val inputSchema: StructType = info.schema()
  protected val spark: SparkSession = SparkSession.active
  protected val formatOptions: Map[String, String] =
    GraphArOptions.formatOptions(options)
  protected val writeId: String = UUID.randomUUID().toString.take(8)

  override def requiredDistribution(): Distribution =
    Distributions.clustered(
      Array(Expressions.column(GraphArColumns.VertexChunkIndex))
    )

  override def distributionStrictlyRequired(): Boolean = true

  override def requiredNumPartitions(): Int =
    GraphArOptions
      .long(options, GraphArOptions.NumPartitions)
      .map(_.toInt)
      .getOrElse(0)

  protected def ascending(column: String): SortOrder =
    Expressions.sort(Expressions.column(column), SortDirection.ASCENDING)

  protected def hadoopConf: Configuration =
    spark.sessionState.newHadoopConfWithOptions(formatOptions)

  protected def timeZone: String = spark.sessionState.conf.sessionLocalTimeZone
}

// ---------------------------------------------------------------------------
// Vertices
// ---------------------------------------------------------------------------

private[connector] class VertexGroupWrite(
    target: VertexTarget,
    info: LogicalWriteInfo
) extends GraphArWrite(info) {
  import GraphArColumns._

  private val idOrdinal = Projections.requireLong(inputSchema, VertexIndex)
  private val chunkOrdinal =
    Projections.requireLong(inputSchema, VertexChunkIndex)
  private val writeIndex = GraphArOptions.bool(
    options,
    GraphArOptions.WriteVertexIndexColumn,
    default = false
  )

  override def description(): String = s"Write ${target.name}"

  override def requiredOrdering(): Array[SortOrder] =
    Array(ascending(VertexChunkIndex), ascending(VertexIndex))

  override def toBatch: BatchWrite = new BatchWrite {
    private val conf = hadoopConf
    private val groupIndexes = target.groups.map { g =>
      target.info.getPropertyGroups.indexOf(g)
    }
    private val fileSchemas = target.groups.map { g =>
      val schema = TypeMapping.groupSchema(g)
      if (writeIndex) {
        StructType(StructField(VertexIndex, LongType, false) +: schema.fields)
      } else schema
    }
    private val specs = target.groups.zip(fileSchemas).map { case (g, schema) =>
      PhysicalFormat.writerSpec(spark, g.getFileType, schema, formatOptions)
    }
    private val projections =
      fileSchemas.map(Projections.columns(inputSchema, _, timeZone))

    override def createBatchWriterFactory(
        physical: PhysicalWriteInfo
    ): DataWriterFactory = {
      val shipped = ShippedVertexInfo(target.info.dump())
      val root = target.root
      val chunkSize = target.chunkSize
      val specs = this.specs
      val projections = this.projections
      val groupIndexes = this.groupIndexes
      val conf = new SerializableConf(this.conf)
      val (idOrd, chunkOrd, id) = (idOrdinal, chunkOrdinal, writeId)
      new DataWriterFactory {
        override def createWriter(
            partitionId: Int,
            taskId: Long
        ): DataWriter[InternalRow] =
          new VertexChunkWriter(
            shipped,
            root,
            chunkSize,
            groupIndexes,
            specs,
            projections,
            idOrd,
            chunkOrd,
            conf.value,
            id,
            partitionId
          )
      }
    }

    override def commit(messages: Array[WriterCommitMessage]): Unit = {
      val entries = GraphArCommitMessage.of(messages).flatMap(_.entries)
      entries.groupBy(e => (e.group, e.chunk)).foreach {
        case ((group, chunk), es) if es.length > 1 =>
          throw new IllegalStateException(
            s"Vertex chunk $chunk of group $group was written by " +
              s"${es.length} tasks; the rows of a chunk must be in one task."
          )
        case _ =>
      }
      val rowsPerChunk = entries
        .groupBy(_.chunk)
        .map { case (chunk, es) => chunk -> es.map(_.rowCount).max }
      val chunks = rowsPerChunk.keys.toSeq.sorted
      chunks.zipWithIndex.foreach { case (chunk, expected) =>
        if (chunk != expected) {
          throw new IllegalStateException(
            s"Vertex chunk $expected of ${target.info.getType} has no rows; " +
              "vertex ids must be dense, from 0 to the vertex count - 1."
          )
        }
      }
      chunks.dropRight(1).foreach { chunk =>
        if (rowsPerChunk(chunk) != chunkSize) {
          throw new IllegalStateException(
            s"Vertex chunk $chunk has ${rowsPerChunk(chunk)} rows but only " +
              s"the last chunk may have fewer than $chunkSize."
          )
        }
      }
      val vertexCount =
        chunks.lastOption
          .map(c => c * chunkSize + rowsPerChunk(c))
          .getOrElse(0L)
      GraphArOptions.long(options, GraphArOptions.VertexCount).foreach {
        expected =>
          if (expected != vertexCount) {
            throw new IllegalStateException(
              s"Expected $expected vertices but the ids cover $vertexCount."
            )
          }
      }
      val countPath = target.vertexCountPath
      if (
        target.groups.size < target.info.getPropertyGroups.size &&
        Files.exists(countPath, conf)
      ) {
        val existing = Files.readLong(countPath, conf)
        if (existing != vertexCount) {
          throw new IllegalStateException(
            s"The other property groups of ${target.info.getType} hold " +
              s"$existing vertices, but this write holds $vertexCount. " +
              "The written chunks are inconsistent; rewrite all groups."
          )
        }
      }
      // everything is validated; from here on the layout is replaced
      val staged = GraphArCommitMessage.staged(messages)
      if (Files.exists(countPath, conf)) {
        countPath.getFileSystem(conf).delete(countPath, false)
      }
      StagedCommit.publish(staged, conf)
      val keep = staged.map(p => new Path(p._1)).toSet
      Parallel.map(groupDirs)(dir =>
        StagedCommit.tidy(dir, keep, writeId, conf, StagedCommit.Chunks)
      )
      Files.writeLong(countPath, vertexCount, conf)
    }

    override def abort(messages: Array[WriterCommitMessage]): Unit = {
      StagedCommit.discard(GraphArCommitMessage.staged(messages), conf)
      Parallel.map(groupDirs)(dir =>
        StagedCommit.tidy(dir, Set.empty, writeId, conf, None)
      )
      ()
    }

    private def groupDirs: Seq[Path] =
      target.groups.map(g =>
        Files.resolve(target.root, target.info.getPropertyGroupUri(g))
      )

    private def chunkSize = target.chunkSize
  }
}

/** Writes the chunks of the selected vertex property groups. */
private[connector] class VertexChunkWriter(
    shipped: ShippedVertexInfo,
    root: URI,
    chunkSize: Long,
    groupIndexes: Seq[Int],
    specs: Seq[FileWriterSpec],
    projectionExprs: Seq[Seq[Expression]],
    idOrdinal: Int,
    chunkOrdinal: Int,
    conf: Configuration,
    writeId: String,
    partitionId: Int
) extends DataWriter[InternalRow] {
  private val context = TaskContext.get()
  private val files = new StagedFiles(conf, writeId)
  private val contexts = TaskContexts.forTask(context, partitionId)
  private val projections = projectionExprs.map(UnsafeProjection.create)
  private val entries = ArrayBuffer.empty[GraphArFileEntry]
  private var chunk = -1L
  private var nextId = 0L
  private var writers: Seq[(OutputWriter, Path)] = Seq.empty

  override def write(row: InternalRow): Unit = {
    Projections.requireNotNull(row, idOrdinal, GraphArColumns.VertexIndex)
    Projections.requireNotNull(
      row,
      chunkOrdinal,
      GraphArColumns.VertexChunkIndex
    )
    val id = row.getLong(idOrdinal)
    val rowChunk = row.getLong(chunkOrdinal)
    if (id < 0 || rowChunk != id / chunkSize) {
      throw new IllegalArgumentException(
        s"Vertex $id must be in vertex chunk ${id / chunkSize}, " +
          s"not $rowChunk."
      )
    }
    if (rowChunk != chunk) {
      finishChunk()
      openChunk(rowChunk)
    }
    if (id != nextId) {
      throw new IllegalArgumentException(
        s"Vertex ids must be dense and unique: expected $nextId, got $id."
      )
    }
    var i = 0
    while (i < writers.size) {
      val out = projections(i)(row)
      specs(i).check(out, writers(i)._2)
      writers(i)._1.write(out)
      i += 1
    }
    nextId += 1
  }

  private def openChunk(index: Long): Unit = {
    val info = shipped.info
    chunk = index
    nextId = index * chunkSize
    writers = groupIndexes.zip(specs).map { case (g, spec) =>
      val group = info.getPropertyGroups.get(g)
      val path =
        Files.resolve(root, info.getPropertyGroupChunkUri(group, index))
      (files.openWriter(spec, path, contexts(spec)), path)
    }
  }

  private def finishChunk(): Unit = {
    if (chunk >= 0) {
      val rows = nextId - chunk * chunkSize
      val info = shipped.info
      writers.zip(groupIndexes).foreach { case ((writer, path), g) =>
        files.close(writer)
        entries += GraphArFileEntry(
          GraphArFileEntry.VertexGroup,
          null,
          GroupNames.name(info.getPropertyGroups.get(g)),
          chunk,
          -1L,
          path.toString,
          rows
        )
      }
      writers = Seq.empty
      chunk = -1L
    }
  }

  override def commit(): WriterCommitMessage = {
    finishChunk()
    GraphArCommitMessage(entries.toArray, Array.empty, files.finish())
  }

  override def abort(): Unit = files.abort()

  override def close(): Unit = ()
}

// ---------------------------------------------------------------------------
// Edges
// ---------------------------------------------------------------------------

private[connector] class EdgeGroupWrite(
    target: EdgeTarget,
    info: LogicalWriteInfo
) extends GraphArWrite(info)
    with Logging {
  import GraphArColumns._

  private val srcOrdinal = Projections.requireLong(inputSchema, SrcIndex)
  private val dstOrdinal = Projections.requireLong(inputSchema, DstIndex)
  private val chunkOrdinal =
    Projections.requireLong(inputSchema, VertexChunkIndex)
  private val writeAdjList =
    GraphArOptions.bool(options, GraphArOptions.WriteAdjList, default = true)

  private val alignedVertexCount: Long =
    GraphArOptions
      .long(options, GraphArOptions.AlignedVertexCount)
      .orElse(target.graphInfo.flatMap { graph =>
        val path = Files.resolve(
          target.root,
          graph.getVertexInfo(target.alignedType).getVerticesNumFileUri
        )
        if (Files.exists(path, hadoopConf)) {
          Some(Files.readLong(path, hadoopConf))
        } else None
      })
      .getOrElse(
        throw new IllegalArgumentException(
          s"The number of ${target.alignedType} vertices is unknown; set " +
            s"option '${GraphArOptions.AlignedVertexCount}' or write the " +
            "vertices first."
        )
      )

  /**
   * The order of the rows in a part: by aligned vertex, then by the other
   * vertex, then by every orderable edge property of the input. The order is
   * deterministic for one input, so groups written by separate jobs stay
   * row-aligned with the adjacency list.
   */
  override def requiredOrdering(): Array[SortOrder] = {
    val properties = target.info.getPropertyGroups.asScala
      .flatMap(_.getPropertyList.asScala.map(_.getName))
      .filter { name =>
        Projections.fieldIndex(inputSchema, name).exists { i =>
          RowOrdering.isOrderable(inputSchema(i).dataType)
        }
      }
    (Seq(VertexChunkIndex, target.alignedColumn, target.otherColumn) ++
      properties).map(ascending).toArray
  }

  override def description(): String = s"Write ${target.name}"

  override def toBatch: BatchWrite = new BatchWrite {
    private val conf = hadoopConf
    private val fileType = target.fileType
    private val adjSchema = StructType(
      Seq(
        StructField(SrcIndex, LongType, nullable = false),
        StructField(DstIndex, LongType, nullable = false)
      )
    )
    private val offsetSchema =
      StructType(Seq(StructField(Offset, LongType, nullable = false)))
    private val groupIndexes =
      target.groups.map(g => target.info.getPropertyGroups.indexOf(g))
    private val groupSchemas = target.groups.map(TypeMapping.groupSchema)
    private val adjSpec =
      if (writeAdjList) {
        Some(
          PhysicalFormat.writerSpec(spark, fileType, adjSchema, formatOptions)
        )
      } else None
    private val offsetSpec =
      if (writeAdjList && target.adjList.isOrdered) {
        Some(
          PhysicalFormat
            .writerSpec(spark, fileType, offsetSchema, formatOptions)
        )
      } else None
    private val groupSpecs =
      target.groups.zip(groupSchemas).map { case (g, schema) =>
        PhysicalFormat.writerSpec(spark, g.getFileType, schema, formatOptions)
      }
    private val adjProjection =
      Projections.columns(inputSchema, adjSchema, "UTC")
    private val groupProjections =
      groupSchemas.map(Projections.columns(inputSchema, _, timeZone))

    /**
     * The edge counts of the parts of the existing adjacency list, which a
     * write of property groups alone must match. Read on the driver before any
     * task starts and broadcast to the tasks.
     */
    private var existingCounts: Option[Broadcast[Array[Long]]] = None

    /**
     * Reads the edge counts of the existing adjacency list, or None when there
     * is no complete one yet: groups may be written before the adjacency list
     * (as the legacy writer API allows), and are then not checked.
     */
    private def readExistingCounts(): Option[Array[Long]] = {
      val countPath = target.vertexCountPath
      if (!Files.exists(countPath, conf)) {
        logWarning(
          s"${target.name} has no complete adjacency list ($countPath is " +
            "missing); the property groups are written without checking " +
            "their edge counts against it."
        )
        return None
      }
      val existing = Files.readLong(countPath, conf)
      if (existing != alignedVertexCount) {
        throw new IllegalStateException(
          s"The adjacency list of ${target.name} was written for $existing " +
            s"vertices, not $alignedVertexCount."
        )
      }
      val parts =
        ChunkMath.chunkCount(alignedVertexCount, target.alignedChunkSize)
      Some(
        Parallel
          .map(0L until parts)(p =>
            Files.readLong(target.edgeCountPath(p), conf)
          )
          .toArray
      )
    }

    private def releaseExistingCounts(): Unit = {
      existingCounts.foreach(_.destroy())
      existingCounts = None
    }

    override def createBatchWriterFactory(
        physical: PhysicalWriteInfo
    ): DataWriterFactory = {
      if (!writeAdjList && existingCounts.isEmpty) {
        existingCounts =
          readExistingCounts().map(spark.sparkContext.broadcast(_))
      }
      val args = EdgeWriterArgs(
        ShippedEdgeInfo(target.info.dump()),
        target.root,
        target.adjList,
        target.alignedChunkSize,
        alignedVertexCount,
        if (target.bySource) srcOrdinal else dstOrdinal,
        if (target.bySource) dstOrdinal else srcOrdinal,
        chunkOrdinal,
        adjSpec,
        offsetSpec,
        adjProjection,
        groupIndexes,
        groupSpecs,
        groupProjections,
        new SerializableConf(conf),
        writeId,
        existingCounts
      )
      new DataWriterFactory {
        override def createWriter(
            partitionId: Int,
            taskId: Long
        ): DataWriter[InternalRow] = new EdgePartWriter(args, partitionId)
      }
    }

    override def commit(messages: Array[WriterCommitMessage]): Unit =
      try commitLayout(messages)
      finally releaseExistingCounts()

    private def commitLayout(messages: Array[WriterCommitMessage]): Unit = {
      val counts = GraphArCommitMessage.of(messages).flatMap(_.partEdgeCounts)
      counts.groupBy(_._1).foreach {
        case (part, cs) if cs.length > 1 =>
          throw new IllegalStateException(
            s"Part $part of ${target.name} was written by ${cs.length} " +
              "tasks; the edges of a part must be in one task."
          )
        case _ =>
      }
      val parts =
        ChunkMath.chunkCount(alignedVertexCount, target.alignedChunkSize)
      val outside = counts.map(_._1).filter(p => p < 0 || p >= parts)
      if (outside.nonEmpty) {
        throw new IllegalStateException(
          s"Parts ${outside.sorted.mkString(", ")} of ${target.name} are " +
            s"outside the $parts parts of $alignedVertexCount vertices."
        )
      }
      val seen = counts.map(_._1).toSet
      existingCounts.foreach(e => checkExistingCounts(counts.toMap, e.value))
      checkEntries(GraphArCommitMessage.of(messages), counts.toMap)
      // everything is validated; from here on the layout is replaced
      val empty =
        if (writeAdjList) {
          stageEmptyParts((0L until parts).filterNot(seen.contains))
        } else Seq.empty
      val staged = GraphArCommitMessage.staged(messages) ++ empty
      val countPath = target.vertexCountPath
      if (writeAdjList && Files.exists(countPath, conf)) {
        countPath.getFileSystem(conf).delete(countPath, false)
      }
      StagedCommit.publish(staged, conf)
      val keep = staged.map(p => new Path(p._1)).toSet
      Parallel.map(ownedDirs) { case (dir, stale) =>
        StagedCommit.tidy(dir, keep, writeId, conf, stale)
      }
      // The vertex count of the layout is written last and marks it complete.
      if (writeAdjList) Files.writeLong(countPath, alignedVertexCount, conf)
    }

    /**
     * Fails when the edge counts of the written property groups differ from the
     * edge counts of the existing adjacency list; parts that no task wrote have
     * no edges.
     */
    private def checkExistingCounts(
        written: Map[Long, Long],
        existing: Array[Long]
    ): Unit = {
      val diverged = existing.indices.filter { p =>
        written.getOrElse(p.toLong, 0L) != existing(p)
      }
      if (diverged.nonEmpty) {
        val shown = diverged.take(10).map { p =>
          s"part $p: ${written.getOrElse(p.toLong, 0L)} written, " +
            s"${existing(p)} in the adjacency list"
        }
        throw new IllegalStateException(
          s"The property groups of ${target.name} do not match its " +
            s"adjacency list in ${diverged.size} parts (" +
            shown.mkString("; ") +
            (if (diverged.size > shown.size) "; ..." else "") +
            "). Write the groups from the same edges as the adjacency list."
        )
      }
    }

    /**
     * Fails when the files the tasks report do not add up to the edge counts of
     * their parts: every file kind of a part with edges has the chunks 0 to
     * k-1, all but the last full, holding the edges of the part, and every
     * offset chunk has one row per vertex of the part plus one.
     */
    private def checkEntries(
        messages: Array[GraphArCommitMessage],
        counts: Map[Long, Long]
    ): Unit = {
      val entries = messages.flatMap(_.entries)
      def fail(message: String): Nothing =
        throw new IllegalStateException(s"${target.name}: $message")
      entries.filter(_.kind == GraphArFileEntry.Offset).foreach { e =>
        val width = ChunkMath.chunkWidth(
          alignedVertexCount,
          target.alignedChunkSize,
          e.chunk
        )
        if (e.rowCount != width + 1) {
          fail(
            s"the offsets of part ${e.chunk} have ${e.rowCount} rows, " +
              s"expected ${width + 1}."
          )
        }
      }
      val kinds = (if (writeAdjList) 1 else 0) + target.groups.size
      val chunks = entries
        .filter(_.kind != GraphArFileEntry.Offset)
        .groupBy(_.chunk)
      counts.foreach { case (part, edges) =>
        val files = chunks.getOrElse(part, Array.empty[GraphArFileEntry])
        val byKind = files.groupBy(e => (e.kind, e.group))
        if (edges > 0 && byKind.size != kinds) {
          fail(
            s"part $part has $edges edges in ${byKind.size} of $kinds " +
              "file kinds."
          )
        }
        byKind.foreach { case ((kind, group), cs) =>
          val sorted = cs.sortBy(_.edgeChunk)
          val name = Option(group).fold(kind)(g => s"$kind $g")
          if (sorted.map(_.edgeChunk).toSeq != (0L until sorted.length)) {
            fail(
              s"the $name chunks of part $part are " +
                sorted.map(_.edgeChunk).mkString(", ") + "."
            )
          }
          if (!sorted.init.forall(_.rowCount == target.edgeChunkSize)) {
            fail(s"a $name chunk of part $part before the last is not full.")
          }
          val rows = sorted.map(_.rowCount).sum
          if (rows != edges) {
            fail(
              s"the $name chunks of part $part hold $rows rows, but the " +
                s"part has $edges edges."
            )
          }
        }
      }
      val unreported = chunks.keySet.diff(counts.keySet)
      if (unreported.nonEmpty) {
        fail(
          s"parts ${unreported.toSeq.sorted.mkString(", ")} have chunks but " +
            "no edge count."
        )
      }
    }

    /**
     * The directories this write owns, with the names of the files in them that
     * belong to the layout and are removed when the new layout lacks them.
     */
    private def ownedDirs: Seq[(Path, Option[scala.util.matching.Regex])] = {
      val groups = target.groups.map { g =>
        Files.resolve(
          target.root,
          target.info.getPropertyGroupUri(g, target.adjList)
        ) -> StagedCommit.Chunks
      }
      val adj =
        if (writeAdjList) {
          Seq(
            Files.resolve(
              target.root,
              target.info.getAdjacentListUri(target.adjList)
            ) -> StagedCommit.Chunks,
            target.edgeCountPath(0).getParent -> Some(StagedCommit.EdgeCount)
          ) ++ offsetSpec.map(_ =>
            Files.resolve(
              target.root,
              target.info.getOffsetUri(target.adjList)
            ) -> StagedCommit.Chunks
          )
        } else Nil
      adj ++ groups
    }

    /**
     * Stages the files of the parts without edges: zero offsets and an edge
     * count of 0.
     */
    private def stageEmptyParts(parts: Seq[Long]): Seq[(String, String)] = {
      if (parts.nonEmpty) {
        logInfo(s"Writing ${parts.size} parts without edges of ${target.name}.")
      }
      Parallel
        .map(parts) { part =>
          val files = new StagedFiles(conf, writeId)
          try {
            offsetSpec.foreach { spec =>
              val path = Files.resolve(
                target.root,
                target.info.getOffsetChunkUri(target.adjList, part)
              )
              val ctx = PhysicalFormat.taskContext(spec, 0, part.toInt, 0)
              val writer = files.openWriter(spec, path, ctx)
              val width = ChunkMath.chunkWidth(
                alignedVertexCount,
                target.alignedChunkSize,
                part
              )
              val zero = InternalRow(0L)
              var i = 0L
              while (i <= width) { writer.write(zero); i += 1 }
              files.close(writer)
            }
            files.writeLong(target.edgeCountPath(part), 0L)
            files.finish().toSeq
          } catch {
            case e: Throwable => files.abort(); throw e
          }
        }
        .flatten
    }

    override def abort(messages: Array[WriterCommitMessage]): Unit = {
      releaseExistingCounts()
      StagedCommit.discard(GraphArCommitMessage.staged(messages), conf)
      Parallel.map(ownedDirs) { case (dir, _) =>
        StagedCommit.tidy(dir, Set.empty, writeId, conf, None)
      }
      ()
    }
  }
}

/** Serializable arguments of [[EdgePartWriter]]. */
private[connector] case class EdgeWriterArgs(
    info: ShippedEdgeInfo,
    root: URI,
    adjList: SdkAdjListType,
    alignedChunkSize: Long,
    alignedVertexCount: Long,
    alignedOrdinal: Int,
    otherOrdinal: Int,
    chunkOrdinal: Int,
    adjSpec: Option[FileWriterSpec],
    offsetSpec: Option[FileWriterSpec],
    adjProjection: Seq[Expression],
    groupIndexes: Seq[Int],
    groupSpecs: Seq[FileWriterSpec],
    groupProjections: Seq[Seq[Expression]],
    conf: SerializableConf,
    writeId: String,
    existingCounts: Option[Broadcast[Array[Long]]]
)

/**
 * Writes whole parts (the edges whose aligned vertex is in one vertex chunk)
 * from rows clustered by part and sorted by aligned vertex. The SDK decides
 * where the edge chunks end and what the offsets are; this class only moves
 * rows into Spark file writers.
 */
private[connector] class EdgePartWriter(args: EdgeWriterArgs, partitionId: Int)
    extends DataWriter[InternalRow] {
  private val context = TaskContext.get()
  private val conf = args.conf.value
  private val files = new StagedFiles(conf, args.writeId)
  private val adjProjection =
    if (args.adjSpec.isDefined)
      Some(UnsafeProjection.create(args.adjProjection))
    else None
  private val groupProjections =
    args.groupProjections.map(UnsafeProjection.create)
  private val entries = ArrayBuffer.empty[GraphArFileEntry]
  private val partCounts = ArrayBuffer.empty[(Long, Long)]
  private val adjListName = args.adjList.toString
  private val (alignedName, otherName) =
    if (args.adjList.getAlignedBy == "src") {
      (GraphArColumns.SrcIndex, GraphArColumns.DstIndex)
    } else (GraphArColumns.DstIndex, GraphArColumns.SrcIndex)

  private var part = -1L
  private var placement: EdgeChunkPlacement = _
  private var offsets: Option[OffsetBuilder] = None
  private var offsetWriter: Option[(OutputWriter, Path)] = None
  private var chunkWriters: Seq[(OutputWriter, Path, String, String)] =
    Seq.empty
  private var edges = 0L

  private def info: EdgeInfo = args.info.info

  /** The edge counts of the existing adjacency list, for group-only writes. */
  private lazy val existingCounts = args.existingCounts.map(_.value)

  private def existingCount(part: Long): Option[Long] =
    existingCounts.map(_(part.toInt))

  private val taskContext = TaskContexts.forTask(context, partitionId)

  override def write(row: InternalRow): Unit = {
    Projections.requireNotNull(row, args.alignedOrdinal, alignedName)
    Projections.requireNotNull(
      row,
      args.chunkOrdinal,
      GraphArColumns.VertexChunkIndex
    )
    if (args.adjSpec.isDefined) {
      Projections.requireNotNull(row, args.otherOrdinal, otherName)
      if (row.getLong(args.otherOrdinal) < 0) {
        throw new IllegalArgumentException(
          s"Column '$otherName' must not be negative, got " +
            s"${row.getLong(args.otherOrdinal)}."
        )
      }
    }
    val aligned = row.getLong(args.alignedOrdinal)
    val rowPart = row.getLong(args.chunkOrdinal)
    if (aligned < 0 || aligned >= args.alignedVertexCount) {
      throw new IllegalArgumentException(
        s"Aligned vertex $aligned is outside [0, ${args.alignedVertexCount})."
      )
    }
    if (rowPart != aligned / args.alignedChunkSize) {
      throw new IllegalArgumentException(
        s"An edge of vertex $aligned must be in part " +
          s"${aligned / args.alignedChunkSize}, not $rowPart."
      )
    }
    if (rowPart != part) {
      finishPart()
      startPart(rowPart)
    }
    existingCount(part).foreach { expected =>
      if (edges >= expected) {
        throw new IllegalStateException(
          s"Part $part of ${info.getConcat} has more edges than the " +
            s"$expected of its adjacency list; write the property groups " +
            "from the same edges as the adjacency list."
        )
      }
    }
    offsets.foreach(_.place(aligned, edges))
    if (chunkWriters.isEmpty) openChunk()
    var i = 0
    if (adjProjection.isDefined) {
      chunkWriters.head._1.write(adjProjection.get(row))
      i = 1
    }
    var g = 0
    while (g < groupProjections.size) {
      val out = groupProjections(g)(row)
      args.groupSpecs(g).check(out, chunkWriters(i + g)._2)
      chunkWriters(i + g)._1.write(out)
      g += 1
    }
    edges += 1
    if (placement.placeRow()) {
      closeChunk()
      placement.nextChunk()
    }
  }

  private def startPart(index: Long): Unit = {
    part = index
    edges = 0
    placement = new EdgeChunkPlacement(info.getChunkSize)
    offsets = args.offsetSpec.map { spec =>
      val path =
        Files.resolve(args.root, info.getOffsetChunkUri(args.adjList, index))
      val writer = files.openWriter(spec, path, taskContext(spec))
      offsetWriter = Some((writer, path))
      val row =
        new org.apache.spark.sql.catalyst.expressions.GenericInternalRow(1)
      OffsetBuilder.forVertexChunk(
        index,
        args.alignedChunkSize,
        args.alignedVertexCount,
        (offset: Long) => { row.setLong(0, offset); writer.write(row) }
      )
    }
  }

  private def openChunk(): Unit = {
    val edgeChunk = placement.chunkIndex()
    val adj = args.adjSpec.map { spec =>
      val path = Files.resolve(
        args.root,
        info.getAdjacentListChunkUri(args.adjList, part, edgeChunk)
      )
      (
        files.openWriter(spec, path, taskContext(spec)),
        path,
        GraphArFileEntry.Adjacency,
        null: String
      )
    }
    val groups = args.groupIndexes.zip(args.groupSpecs).map { case (g, spec) =>
      val group = info.getPropertyGroups.get(g)
      val path = Files.resolve(
        args.root,
        info.getPropertyGroupChunkUri(group, args.adjList, part, edgeChunk)
      )
      (
        files.openWriter(spec, path, taskContext(spec)),
        path,
        GraphArFileEntry.EdgeGroup,
        GroupNames.name(group)
      )
    }
    chunkWriters = adj.toSeq ++ groups
  }

  private def closeChunk(): Unit = {
    chunkWriters.foreach { case (writer, path, kind, group) =>
      files.close(writer)
      entries += GraphArFileEntry(
        kind,
        adjListName,
        group,
        part,
        placement.chunkIndex(),
        path.toString,
        placement.rowsInChunk()
      )
    }
    chunkWriters = Seq.empty
  }

  private def finishPart(): Unit = {
    if (part < 0) return
    existingCount(part).foreach { expected =>
      if (edges != expected) {
        throw new IllegalStateException(
          s"Part $part of ${info.getConcat} has $edges edges, but its " +
            s"adjacency list has $expected; write the property groups from " +
            "the same edges as the adjacency list."
        )
      }
    }
    if (chunkWriters.nonEmpty) closeChunk()
    offsets.foreach(_.finish(edges))
    offsetWriter.foreach { case (writer, path) =>
      files.close(writer)
      entries += GraphArFileEntry(
        GraphArFileEntry.Offset,
        adjListName,
        null,
        part,
        -1L,
        path.toString,
        offsets.get.offsetCount()
      )
    }
    offsetWriter = None
    if (args.adjSpec.isDefined) {
      files.writeLong(
        Files.resolve(args.root, info.getEdgesNumFileUri(args.adjList, part)),
        edges
      )
    }
    partCounts += part -> edges
    part = -1L
  }

  override def commit(): WriterCommitMessage = {
    finishPart()
    GraphArCommitMessage(entries.toArray, partCounts.toArray, files.finish())
  }

  override def abort(): Unit = files.abort()

  override def close(): Unit = ()
}
