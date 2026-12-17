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

package org.apache.graphar.connector

import java.io.{IOException, ObjectInputStream, ObjectOutputStream}
import java.text.SimpleDateFormat
import java.util.{Date, Locale, UUID}

import scala.collection.mutable.ArrayBuffer

import org.apache.graphar.info.`type`.FileType
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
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
 */
private[connector] case class FileWriterSpec(
    schema: StructType,
    factory: OutputWriterFactory,
    conf: SerializableConf
)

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
    FileWriterSpec(schema, factory, new SerializableConf(job.getConfiguration))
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

  /** Creates the Hadoop task context a Spark `OutputWriter` expects. */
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
 * The files one task (or the driver) writes. Every file is first written under
 * a hidden staging name next to its final path and only moved into place by
 * [[commit]], so the files of a failed or speculative attempt never replace the
 * files of the committed one.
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

  /** Moves every staged file to its final path, replacing older files. */
  def commit(): Unit = {
    require(open.isEmpty, "All writers must be closed before the commit.")
    staged.foreach { case (target, tmp) =>
      val fs = target.getFileSystem(conf)
      if (fs.exists(target) && !fs.delete(target, false)) {
        throw new IOException(s"Cannot replace $target.")
      }
      if (!fs.rename(tmp, target)) {
        throw new IOException(s"Cannot move $tmp to $target.")
      }
    }
    staged.clear()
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
