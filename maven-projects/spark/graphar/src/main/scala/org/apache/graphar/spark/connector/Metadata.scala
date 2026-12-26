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

import java.io.ByteArrayOutputStream
import java.net.URI
import java.nio.charset.StandardCharsets

import scala.collection.JavaConverters._

import org.apache.graphar.core.ControlFileCodec
import org.apache.graphar.info.{EdgeInfo, GraphInfo, PropertyGroup, VertexInfo}
import org.apache.graphar.info.loader.StringGraphInfoLoader
import org.apache.graphar.info.`type`.{
  AdjListType => SdkAdjListType,
  Cardinality,
  DataType => SdkDataType
}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.hadoop.io.IOUtils
import org.apache.spark.sql.types._
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/** Reads GraphAr YAML through the Hadoop file system of the Spark session. */
private[connector] class HadoopGraphInfoLoader(conf: Configuration)
    extends StringGraphInfoLoader {
  override def readYaml(uri: URI): String =
    new String(Files.readAll(new Path(uri), conf), StandardCharsets.UTF_8)
}

/** Parses one inline YAML document, whatever URI it is asked for. */
private[connector] class InlineGraphInfoLoader(yaml: String)
    extends StringGraphInfoLoader {
  override def readYaml(uri: URI): String = yaml
}

/** Small file helpers. The cached Hadoop `FileSystem` is never closed. */
private[connector] object Files {

  def readAll(path: Path, conf: Configuration): Array[Byte] = {
    val fs = path.getFileSystem(conf)
    val in = fs.open(path)
    try {
      val out = new ByteArrayOutputStream()
      IOUtils.copyBytes(in, out, 64 * 1024, false)
      out.toByteArray
    } finally in.close()
  }

  def readLong(path: Path, conf: Configuration): Long =
    ControlFileCodec.decode(readAll(path, conf))

  def writeLong(path: Path, value: Long, conf: Configuration): Unit = {
    val fs = path.getFileSystem(conf)
    val out = fs.create(path, true)
    try out.write(ControlFileCodec.encode(value))
    finally out.close()
  }

  def exists(path: Path, conf: Configuration): Boolean =
    path.getFileSystem(conf).exists(path)

  /** Turns a user path into an absolute directory URI with a trailing '/'. */
  def directoryUri(location: String, conf: Configuration): URI = {
    val uri = qualify(location, conf).toString
    URI.create(if (uri.endsWith("/")) uri else uri + "/")
  }

  def qualify(location: String, conf: Configuration): URI = {
    val path = new Path(location)
    path.getFileSystem(conf).makeQualified(path).toUri
  }

  /** Resolves an SDK URI, absolute or relative to the dataset root. */
  def resolve(root: URI, uri: URI): Path =
    new Path(if (uri.isAbsolute) uri else root.resolve(uri))
}

/** Maps GraphAr types to Spark types. */
private[connector] object TypeMapping {

  def sparkType(dataType: SdkDataType): DataType =
    if (dataType.isList) ArrayType(sparkType(dataType.getValueType))
    else
      dataType match {
        case SdkDataType.BOOL      => BooleanType
        case SdkDataType.INT32     => IntegerType
        case SdkDataType.INT64     => LongType
        case SdkDataType.FLOAT     => FloatType
        case SdkDataType.DOUBLE    => DoubleType
        case SdkDataType.STRING    => StringType
        case SdkDataType.DATE      => DateType
        case SdkDataType.TIMESTAMP => TimestampType
        case other =>
          throw new IllegalArgumentException(
            s"GraphAr type $other is not supported by Spark."
          )
      }

  /** The Spark schema of one property group, in declaration order. */
  def groupSchema(group: PropertyGroup): StructType =
    StructType(group.getPropertyList.asScala.map { property =>
      val base = sparkType(property.getDataType)
      val dataType =
        if (property.getCardinality == Cardinality.SINGLE) base
        else ArrayType(base)
      StructField(property.getName, dataType, nullable = true)
    }.toSeq)
}

/** The name of a property group: its prefix without the trailing slash. */
private[connector] object GroupNames {
  def name(group: PropertyGroup): String =
    Option(group.getPrefix).getOrElse("").stripSuffix("/")

  def select(
      groups: Seq[PropertyGroup],
      option: Option[String]
  ): Seq[PropertyGroup] = option match {
    case None => groups
    case Some(list) =>
      val names = list.split(",").map(_.trim).filter(_.nonEmpty).toSeq
      names.map { n =>
        groups
          .find(g => name(g) == n)
          .getOrElse(
            throw new IllegalArgumentException(
              s"Unknown property group '$n'. Known groups: " +
                groups.map(name).mkString(", ")
            )
          )
      }
  }
}

/** The group a `graphar` table reads or writes, with its metadata. */
private[connector] sealed trait GroupTarget {
  def root: URI
  def groups: Seq[PropertyGroup]
  def graphInfo: Option[GraphInfo]
  def name: String
}

private[connector] case class VertexTarget(
    root: URI,
    info: VertexInfo,
    groups: Seq[PropertyGroup],
    graphInfo: Option[GraphInfo]
) extends GroupTarget {
  def name: String = s"graphar vertex ${info.getType} at $root"
  def chunkSize: Long = info.getChunkSize
  def vertexCountPath: Path = Files.resolve(root, info.getVerticesNumFileUri)
}

private[connector] case class EdgeTarget(
    root: URI,
    info: EdgeInfo,
    adjList: SdkAdjListType,
    groups: Seq[PropertyGroup],
    graphInfo: Option[GraphInfo]
) extends GroupTarget {
  def name: String = s"graphar edge ${info.getConcat} $adjList at $root"
  def bySource: Boolean = adjList.getAlignedBy == "src"
  def alignedColumn: String =
    if (bySource) GraphArColumns.SrcIndex else GraphArColumns.DstIndex
  def otherColumn: String =
    if (bySource) GraphArColumns.DstIndex else GraphArColumns.SrcIndex
  def alignedType: String = if (bySource) info.getSrcType else info.getDstType
  def alignedChunkSize: Long =
    if (bySource) info.getSrcChunkSize else info.getDstChunkSize
  def edgeChunkSize: Long = info.getChunkSize
  def vertexCountPath: Path =
    Files.resolve(root, info.getVerticesNumFileUri(adjList))
  def edgeCountPath(part: Long): Path =
    Files.resolve(root, info.getEdgesNumFileUri(adjList, part))
  def fileType = info.getAdjacentList(adjList).getFileType
}

private[connector] object GroupTarget {

  def resolve(
      options: CaseInsensitiveStringMap,
      conf: Configuration
  ): GroupTarget = {
    import GraphArOptions.{get, require}
    val O = GraphArOptions
    val graphPath = get(options, O.Path)
    val inlineVertex = get(options, O.VertexInfo)
    val inlineEdge = get(options, O.EdgeInfo)
    val groupsOption = Option(options.get(O.PropertyGroups)).map(_.trim)

    def adjListType(info: EdgeInfo): SdkAdjListType = {
      val name = require(options, O.AdjListType)
      val adj = SdkAdjListType.valueOf(name)
      if (!info.hasAdjListType(adj)) {
        throw new IllegalArgumentException(
          s"Edge ${info.getConcat} does not declare adjacency list $adj."
        )
      }
      adj
    }

    (graphPath, inlineVertex, inlineEdge) match {
      case (Some(path), None, None) =>
        val graph = new HadoopGraphInfoLoader(conf)
          .loadGraphInfo(Files.qualify(path, conf))
        val root = graph.getBaseUri
        get(options, O.VertexType) match {
          case Some(vertexType) =>
            if (!graph.hasVertexInfo(vertexType)) {
              throw new IllegalArgumentException(
                s"Graph ${graph.getName} has no vertex type '$vertexType'."
              )
            }
            val info = graph.getVertexInfo(vertexType)
            VertexTarget(
              root,
              info,
              GroupNames
                .select(info.getPropertyGroups.asScala.toSeq, groupsOption),
              Some(graph)
            )
          case None =>
            val (src, edge, dst) = (
              require(options, O.SrcType),
              require(options, O.EdgeType),
              require(options, O.DstType)
            )
            if (!graph.hasEdgeInfo(src, edge, dst)) {
              throw new IllegalArgumentException(
                s"Graph ${graph.getName} has no edge type ($src, $edge, $dst)."
              )
            }
            val info = graph.getEdgeInfo(src, edge, dst)
            EdgeTarget(
              root,
              info,
              adjListType(info),
              GroupNames
                .select(info.getPropertyGroups.asScala.toSeq, groupsOption),
              Some(graph)
            )
        }
      case (None, Some(yaml), None) =>
        val info = new InlineGraphInfoLoader(yaml)
          .loadVertexInfo(URI.create("inline.vertex.yml"))
        VertexTarget(
          directoryUri(require(options, O.Root), conf),
          info,
          GroupNames.select(info.getPropertyGroups.asScala.toSeq, groupsOption),
          None
        )
      case (None, None, Some(yaml)) =>
        val info = new InlineGraphInfoLoader(yaml)
          .loadEdgeInfo(URI.create("inline.edge.yml"))
        EdgeTarget(
          directoryUri(require(options, O.Root), conf),
          info,
          adjListType(info),
          GroupNames.select(info.getPropertyGroups.asScala.toSeq, groupsOption),
          None
        )
      case _ =>
        throw new IllegalArgumentException(
          s"Exactly one of the options '${O.Path}', '${O.VertexInfo}' or '${O.EdgeInfo}' " +
            "must be set."
        )
    }
  }

  private def directoryUri(location: String, conf: Configuration): URI =
    Files.directoryUri(location, conf)
}
