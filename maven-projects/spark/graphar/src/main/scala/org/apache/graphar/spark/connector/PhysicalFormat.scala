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

import java.io.{IOException, ObjectInputStream, ObjectOutputStream}
import java.text.SimpleDateFormat
import java.util.{Date, Locale, UUID}
import java.util.concurrent.{Executors, TimeUnit}

import scala.collection.mutable.ArrayBuffer
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration.Duration

import org.apache.graphar.info.`type`.FileType
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.hadoop.mapreduce.{
  Job,
  JobID,
  TaskAttemptContext,
  TaskAttemptID,
  TaskID,
  TaskType
}
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.datasources.{
  FileFormat,
  OutputWriter,
  OutputWriterFactory,
  PartitionedFile
}
import org.apache.spark.sql.execution.datasources.csv.CSVFileFormat
import org.apache.spark.sql.execution.datasources.json.JsonFileFormat
import org.apache.spark.sql.execution.datasources.orc.OrcFileFormat
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.types.StructType

/** A Hadoop configuration that can be shipped to executors. */
private[connector] class SerializableConf(@transient var value: Configuration)
    extends Serializable {
  private def writeObject(out: ObjectOutputStream): Unit = {
    out.defaultWriteObject()
    value.write(out)
  }

  private def readObject(in: ObjectInputStream): Unit = {
    value = new Configuration(false)
    value.readFields(in)
  }
}

/**
 * Everything an executor needs to write one kind of file: the schema, the
 * writer factory of the Spark file format and the job configuration that
 * `prepareWrite` filled in for this schema.
 *
 * `rejectsNullRows` is set for CSV files with a single column: Spark's CSV
 * writer drops a row whose only value is null, which would shift every later
 * row of the chunk to the wrong id, so such a row must fail the write.
 */
private[connector] case class FileWriterSpec(
    schema: StructType,
    factory: OutputWriterFactory,
    conf: SerializableConf,
    rejectsNullRows: Boolean
) {

  /** Fails when `row`, already projected to [[schema]], would be dropped. */
  def check(row: InternalRow, file: Path): Unit =
    if (rejectsNullRows && row.isNullAt(0)) {
      throw new IllegalArgumentException(
        s"Column '${schema.head.name}' is null in a row of $file. A CSV " +
          "chunk with a single column cannot hold a null: the CSV writer " +
          "drops the row and the rows after it move to the wrong ids. Fill " +
          "the nulls, add a property to the group, or use Parquet or ORC."
      )
    }
}

/** Runs independent file operations of the driver on a small thread pool. */
private[connector] object Parallel {
  def map[A, B](items: Seq[A], threads: Int = 16)(f: A => B): Seq[B] = {
    if (items.isEmpty) return Seq.empty
    val pool = Executors.newFixedThreadPool(math.min(threads, items.size))
    implicit val ec: ExecutionContext =
      ExecutionContext.fromExecutorService(pool)
    try Await.result(
      Future.sequence(items.map(i => Future(f(i)))),
      Duration.Inf
    )
    finally {
      pool.shutdown()
      pool.awaitTermination(1, TimeUnit.MINUTES)
    }
  }
}

/**
 * The physical I/O of the connector. GraphAr decides which file holds which
 * rows; the files themselves are read and written by Spark's own Parquet, ORC,
 * CSV and JSON implementations.
 */
private[connector] object PhysicalFormat {

  def fileFormat(fileType: FileType): FileFormat = fileType match {
    case FileType.PARQUET => new ParquetFileFormat
    case FileType.ORC     => new OrcFileFormat
    case FileType.CSV     => new CSVFileFormat
    case FileType.JSON    => new JsonFileFormat
  }

  /** GraphAr CSV chunks have a header line. */
  def defaultOptions(fileType: FileType): Map[String, String] =
    fileType match {
      case FileType.CSV => Map("header" -> "true")
      case _            => Map.empty
    }

  /** Driver side: prepares the writer of one schema. */
  def writerSpec(
      spark: SparkSession,
      fileType: FileType,
      schema: StructType,
      options: Map[String, String]
  ): FileWriterSpec = {
    val allOptions = defaultOptions(fileType) ++ options
    val job = Job.getInstance(
      spark.sessionState.newHadoopConfWithOptions(allOptions)
    )
    val factory =
      fileFormat(fileType).prepareWrite(spark, job, allOptions, schema)
    FileWriterSpec(
      schema,
      factory,
      new SerializableConf(job.getConfiguration),
      rejectsNullRows = fileType == FileType.CSV && schema.length == 1
    )
  }

  /**
   * Driver side: prepares a function that reads the `requiredSchema` columns of
   * one file. Rows come back in file order; no filter is pushed into the file
   * reader, because skipping rows would break the alignment of the groups.
   */
  def readerFunction(
      spark: SparkSession,
      fileType: FileType,
      dataSchema: StructType,
      requiredSchema: StructType,
      options: Map[String, String]
  ): PartitionedFile => Iterator[InternalRow] = {
    val allOptions = defaultOptions(fileType) ++ options +
      (FileFormat.OPTION_RETURNING_BATCH -> "false")
    fileFormat(fileType).buildReaderWithPartitionValues(
      spark,
      dataSchema,
      new StructType(),
      requiredSchema,
      Seq.empty,
      allOptions,
      spark.sessionState.newHadoopConfWithOptions(allOptions)
    )
  }

  private val jobTrackerId: String =
    new SimpleDateFormat("yyyyMMddHHmmss", Locale.US).format(new Date)

  /**
   * Creates the Hadoop task context a Spark `OutputWriter` expects. It copies
   * the configuration of `spec` once, to add the task attempt keys; writers use
   * [[TaskContexts]] to share one context among all files of a spec.
   */
  def taskContext(
      spec: FileWriterSpec,
      stageId: Int,
      partitionId: Int,
      attemptNumber: Int
  ): TaskAttemptContext = {
    val conf = new Configuration(spec.conf.value)
    val jobId = new JobID(jobTrackerId, stageId)
    val taskId = new TaskID(jobId, TaskType.MAP, partitionId)
    val attemptId = new TaskAttemptID(taskId, attemptNumber)
    conf.set("mapreduce.job.id", jobId.toString)
    conf.set("mapreduce.task.id", taskId.toString)
    conf.set("mapreduce.task.attempt.id", attemptId.toString)
    conf.setBoolean("mapreduce.task.ismap", true)
    conf.setInt("mapreduce.task.partition", partitionId)
    new TaskAttemptContextImpl(conf, attemptId)
  }
}

/**
 * The task contexts of one write task, one per writer spec. All files of a spec
 * in a task share the task attempt and the configuration that `prepareWrite`
 * filled in for the spec's schema, so the configuration is copied once per spec
 * and task instead of once per file.
 */
private[connector] class TaskContexts(
    stageId: Int,
    partitionId: Int,
    attemptNumber: Int
) {
  // the specs are deserialized once per task, so identity is enough
  private val contexts =
    new java.util.IdentityHashMap[FileWriterSpec, TaskAttemptContext]()

  def apply(spec: FileWriterSpec): TaskAttemptContext = {
    var ctx = contexts.get(spec)
    if (ctx == null) {
      ctx =
        PhysicalFormat.taskContext(spec, stageId, partitionId, attemptNumber)
      contexts.put(spec, ctx)
    }
    ctx
  }
}

private[connector] object TaskContexts {
  def forTask(context: org.apache.spark.TaskContext, partitionId: Int) =
    new TaskContexts(context.stageId(), partitionId, context.attemptNumber())
}

/**
 * The files one task (or the driver) writes. Every file is written under a
 * hidden staging name next to its final path. A task only stages: [[finish]]
 * returns the `(target, staging)` pairs, which travel to the driver in the
 * commit message, and the driver moves them into place with
 * [[StagedCommit.publish]] after it has validated the whole write. A failed,
 * killed or speculative attempt therefore never replaces committed files.
 */
private[connector] class StagedFiles(conf: Configuration, writeId: String)
    extends Logging {
  private val staged = ArrayBuffer.empty[(Path, Path)]
  private val open = ArrayBuffer.empty[OutputWriter]
  private val attempt = UUID.randomUUID().toString.take(8)

  private def stagingPath(target: Path): Path =
    new Path(
      target.getParent,
      s".${target.getName}.$writeId-$attempt.graphar-tmp"
    )

  /** Opens a writer of `spec` whose output ends up at `target`. */
  def openWriter(
      spec: FileWriterSpec,
      target: Path,
      context: TaskAttemptContext
  ): OutputWriter = {
    val tmp = stagingPath(target)
    staged += target -> tmp
    val writer = spec.factory.newInstance(tmp.toString, spec.schema, context)
    open += writer
    writer
  }

  def close(writer: OutputWriter): Unit = {
    writer.close()
    open -= writer
  }

  /** Writes a control file under a staging name. */
  def writeLong(target: Path, value: Long): Unit = {
    val tmp = stagingPath(target)
    staged += target -> tmp
    Files.writeLong(tmp, value, conf)
  }

  /** Returns the `(target, staging)` pairs of the finished files. */
  def finish(): Array[(String, String)] = {
    require(open.isEmpty, "All writers must be closed before the commit.")
    val pairs = staged.map { case (t, tmp) => (t.toString, tmp.toString) }
    staged.clear()
    pairs.toArray
  }

  /** Closes open writers and deletes the staged files. */
  def abort(): Unit = {
    open.foreach { w =>
      try w.close()
      catch { case e: Exception => logWarning("Cannot close a writer.", e) }
    }
    open.clear()
    staged.foreach { case (_, tmp) =>
      try tmp.getFileSystem(conf).delete(tmp, false)
      catch {
        case e: Exception => logWarning(s"Cannot delete $tmp.", e)
      }
    }
    staged.clear()
  }
}

/**
 * Driver side of the commit protocol of a GraphAr v1 write.
 *
 * A v1 layout has no snapshot, so a commit cannot be atomic. The write marks
 * the layout incomplete by deleting its `vertex_count` file, publishes the
 * staged files, removes the files of the previous layout that the new one does
 * not have, and writes `vertex_count` last. A failure in between leaves a
 * layout without `vertex_count`, which readers reject instead of reading a mix
 * of old and new chunks.
 */
private[connector] object StagedCommit extends Logging {

  private val Chunk = "chunk\\d+".r
  private val Part = "part\\d+".r
  val EdgeCount = "edge_count\\d+".r

  private def isStaging(name: String, writeId: String): Boolean =
    name.startsWith(".") && name.endsWith(".graphar-tmp") &&
      name.contains(s".$writeId-")

  /** Moves every staged file to its target, replacing older files. */
  def publish(pairs: Seq[(String, String)], conf: Configuration): Unit = {
    Parallel.map(pairs) { case (target, tmp) =>
      val to = new Path(target)
      val fs = to.getFileSystem(conf)
      if (fs.exists(to) && !fs.delete(to, false)) {
        throw new IOException(s"Cannot replace $to.")
      }
      if (!fs.rename(new Path(tmp), to)) {
        throw new IOException(s"Cannot move $tmp to $to.")
      }
    }
    ()
  }

  /** Deletes staged files that were never published. */
  def discard(pairs: Seq[(String, String)], conf: Configuration): Unit = {
    Parallel.map(pairs) { case (_, tmp) =>
      val path = new Path(tmp)
      try path.getFileSystem(conf).delete(path, false)
      catch { case e: Exception => logWarning(s"Cannot delete $path.", e) }
    }
    ()
  }

  /**
   * Cleans one directory of a written group, and the `part<p>` directories in
   * it: deletes the staging files of this write that no task committed (lost
   * executors leave them behind) and, if `stale` is given, every file whose
   * name matches it but which the new layout does not have.
   */
  def tidy(
      dir: Path,
      keep: Set[Path],
      writeId: String,
      conf: Configuration,
      stale: Option[scala.util.matching.Regex]
  ): Unit = {
    val fs = dir.getFileSystem(conf)
    if (!fs.exists(dir)) return
    val qualifiedKeep = keep.map(fs.makeQualified)
    def clean(statuses: Seq[FileStatus]): Unit =
      statuses.foreach { st =>
        val name = st.getPath.getName
        if (st.isDirectory) {
          if (Part.pattern.matcher(name).matches()) {
            clean(fs.listStatus(st.getPath).toSeq)
          }
        } else if (
          isStaging(name, writeId) ||
          (stale.exists(_.pattern.matcher(name).matches()) &&
            !qualifiedKeep.contains(fs.makeQualified(st.getPath)))
        ) {
          fs.delete(st.getPath, false)
        }
      }
    clean(fs.listStatus(dir).toSeq)
  }

  /** Chunk files: `chunk<k>`. */
  val Chunks: Option[scala.util.matching.Regex] = Some(Chunk)
}
