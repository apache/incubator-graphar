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

package org.apache.graphar.writer;

import java.io.IOException;
import java.net.URI;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import org.apache.graphar.core.ChunkMath;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.PhysicalWriter;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.storage.Storage;

/**
 * Entry point for writing GraphAr edges without JNI. Metadata comes from {@code graphar-info},
 * chunk arithmetic from {@code graphar-core}, GraphAr control files from a {@link Storage}, and
 * every data chunk from a format-specific {@link PhysicalWriter}.
 *
 * <p>This writer publishes the ordered adjacency layouts of one edge type: adjacency chunks, offset
 * chunks, edge property group chunks, the per-partition edge count files and the vertex count file.
 * {@link #writeMetadata} publishes the YAML files that describe the graph. Vertex chunks are not
 * written. Only Parquet layouts and property groups are accepted, and a layout must be written
 * whole in one call.
 */
public final class GraphWriter {
    private final GraphInfo graphInfo;
    private final URI datasetRoot;
    private final Storage storage;
    private final PhysicalWriter physicalWriter;
    private final WriteMode writeMode;

    /**
     * Creates a writer that fails when an output already exists.
     *
     * @param graphInfo the graph metadata
     * @param datasetRoot the directory that relative chunk paths resolve against
     * @param storage the storage that receives the GraphAr control files
     * @param physicalWriter the writer for adjacency, offset and edge property chunks
     */
    public GraphWriter(
            GraphInfo graphInfo, URI datasetRoot, Storage storage, PhysicalWriter physicalWriter) {
        this(graphInfo, datasetRoot, storage, physicalWriter, WriteMode.CREATE_NEW);
    }

    /**
     * Creates a writer with one target-existence policy for every output.
     *
     * <p>With {@link WriteMode#OVERWRITE} an existing layout is replaced file by file. Chunk files
     * of the old layout beyond the new edge counts are left in place and are ignored by readers,
     * which size every partition from its edge count file.
     *
     * @param graphInfo the graph metadata
     * @param datasetRoot the directory that relative chunk paths resolve against
     * @param storage the storage that receives the GraphAr control files
     * @param physicalWriter the writer for adjacency, offset and edge property chunks
     * @param writeMode {@link WriteMode#CREATE_NEW} or {@link WriteMode#OVERWRITE}
     * @throws IllegalArgumentException if {@code writeMode} is {@link WriteMode#APPEND}, which
     *     cannot extend a chunk file
     */
    public GraphWriter(
            GraphInfo graphInfo,
            URI datasetRoot,
            Storage storage,
            PhysicalWriter physicalWriter,
            WriteMode writeMode) {
        this.graphInfo = Objects.requireNonNull(graphInfo, "Graph info cannot be null.");
        this.datasetRoot = DatasetUris.directory(datasetRoot);
        this.storage = Objects.requireNonNull(storage, "Storage cannot be null.");
        this.physicalWriter =
                Objects.requireNonNull(physicalWriter, "Physical writer cannot be null.");
        this.writeMode = Objects.requireNonNull(writeMode, "Write mode cannot be null.");
        if (writeMode == WriteMode.APPEND) {
            throw new IllegalArgumentException(
                    "A GraphAr chunk cannot be appended to; use CREATE_NEW or OVERWRITE.");
        }
    }

    /**
     * Returns the metadata that defines this graph.
     *
     * @return the graph metadata
     */
    public GraphInfo graphInfo() {
        return graphInfo;
    }

    /**
     * Writes the YAML files that describe this graph: one per vertex type, one per edge type, and
     * the graph file that refers to them.
     *
     * <p>The files describe the dataset under this writer's dataset root. The graph {@code prefix}
     * is the relative path from the graph file to that root, and is left out when the graph file is
     * in the root.
     *
     * <p>A relative location that the graph metadata gives a vertex or edge file is resolved
     * against {@code graphYamlUri}. An absolute location, which a loaded graph has for every file,
     * names a file of the loaded dataset and is not used: the file is written next to the graph
     * file as {@code <type>.vertex.yml} or {@code <src>_<edge>_<dst>.edge.yml}. So metadata loaded
     * from one dataset can be written to another without touching the first. To choose another
     * place, give the graph info a relative location with {@code GraphInfo.setStoreUri}.
     *
     * <p>The graph file is written last. Call this method after the data is written: the graph file
     * then marks a dataset that is ready to read.
     *
     * <p>With {@link WriteMode#CREATE_NEW} nothing is written when one of the files exists.
     *
     * @param graphYamlUri the location of the graph file; a relative URI resolves against the
     *     dataset root
     * @throws IllegalArgumentException if {@code graphYamlUri} is a directory, or if two metadata
     *     files have the same location
     * @throws IllegalStateException if the graph metadata is not valid
     * @throws FileAlreadyExistsException if a file exists and the mode is {@link
     *     WriteMode#CREATE_NEW}
     * @throws IOException if a file cannot be written
     */
    public void writeMetadata(URI graphYamlUri) throws IOException {
        Objects.requireNonNull(graphYamlUri, "Graph YAML URI cannot be null.");
        ControlFiles files = new ControlFiles(storage, datasetRoot, writeMode);
        URI graphUri = files.resolve(graphYamlUri);
        if (graphUri.toString().endsWith("/")) {
            throw new IllegalArgumentException(
                    "Graph YAML URI must name a file, not the directory " + graphUri + ".");
        }
        new MetadataFiles(graphInfo, datasetRoot, graphUri).writeTo(files, writeMode);
    }

    /**
     * Writes one declared edge type in one ordered adjacency layout.
     *
     * @param srcType the source vertex type
     * @param edgeType the edge type
     * @param dstType the destination vertex type
     * @param layout {@link AdjListType#ordered_by_source} or {@link AdjListType#ordered_by_dest}
     * @param alignedVertexCount the number of source vertices for {@code ordered_by_source}, or of
     *     destination vertices for {@code ordered_by_dest}
     * @param edges the edges, in any order; consumed once
     * @param options the memory bound and spill location
     * @return the number of edges and the resources used
     * @throws IOException if a chunk, control file or spill file cannot be written
     * @throws IllegalArgumentException if the edge type or layout is not declared, is unordered or
     *     is not stored as Parquet, or if an edge has a negative ID, an aligned endpoint at or
     *     beyond {@code alignedVertexCount}, or property values that do not match the declared
     *     names, types, cardinality and nullability
     * @see #writeEdges(EdgeInfo, AdjListType, long, Iterator, EdgeWriteOptions)
     */
    public EdgeWriteStats writeEdges(
            String srcType,
            String edgeType,
            String dstType,
            AdjListType layout,
            long alignedVertexCount,
            Iterator<EdgeRecord> edges,
            EdgeWriteOptions options)
            throws IOException {
        return writeEdges(
                graphInfo.getEdgeInfo(srcType, edgeType, dstType),
                layout,
                alignedVertexCount,
                edges,
                options);
    }

    /**
     * Writes one edge type in one ordered adjacency layout.
     *
     * <p>Edges need not be sorted. They are spilled to a temporary directory, cut into sorted runs
     * of at most {@link EdgeWriteOptions#maxRecordsInMemory()} edges and merged, so heap use is
     * independent of the edge count. Rows are ordered by (source, destination) for {@code
     * ordered_by_source} and (destination, source) for {@code ordered_by_dest}; parallel edges keep
     * their input order. The temporary directory is deleted whether or not the write succeeds.
     *
     * <p>Every edge is checked before the first chunk is written. Per partition the adjacency,
     * property group and offset chunks come first and the edge count file last; the vertex count
     * file is written after every partition and marks the layout as complete. The adjacency chunk
     * and each property group chunk of an edge chunk hold the same rows in the same order.
     *
     * @param edgeInfo the edge metadata
     * @param layout {@link AdjListType#ordered_by_source} or {@link AdjListType#ordered_by_dest}
     * @param alignedVertexCount the number of source vertices for {@code ordered_by_source}, or of
     *     destination vertices for {@code ordered_by_dest}
     * @param edges the edges, in any order; consumed once
     * @param options the memory bound and spill location
     * @return the number of edges and the resources used
     * @throws IOException if a chunk, control file or spill file cannot be written, or the layout
     *     was already published and this writer does not overwrite
     * @throws IllegalArgumentException if the layout is not declared, is unordered or is not stored
     *     as Parquet, or if an edge has a negative ID, an aligned endpoint at or beyond {@code
     *     alignedVertexCount}, or property values that do not match the declared names, types,
     *     cardinality and nullability
     */
    public EdgeWriteStats writeEdges(
            EdgeInfo edgeInfo,
            AdjListType layout,
            long alignedVertexCount,
            Iterator<EdgeRecord> edges,
            EdgeWriteOptions options)
            throws IOException {
        Objects.requireNonNull(edgeInfo, "Edge info cannot be null.");
        Objects.requireNonNull(layout, "Adjacency layout cannot be null.");
        Objects.requireNonNull(edges, "Edges cannot be null.");
        Objects.requireNonNull(options, "Edge write options cannot be null.");
        if (!edgeInfo.isValidated()) {
            throw new IllegalArgumentException("Edge info must be valid before writing data.");
        }
        if (!layout.isOrdered()) {
            throw new IllegalArgumentException(
                    "Only ordered adjacency layouts can be written, not " + layout + ".");
        }
        if (!edgeInfo.hasAdjListType(layout)) {
            throw new IllegalArgumentException(
                    "Edge info does not declare adjacency layout: " + layout);
        }
        if (alignedVertexCount < 0) {
            throw new IllegalArgumentException("Aligned vertex count must be non-negative.");
        }
        requireParquet(edgeInfo.getAdjacentList(layout).getFileType(), "adjacency list");
        List<PropertyGroup> groups = new ArrayList<>();
        List<Property> properties = new ArrayList<>();
        for (int index = 0; index < edgeInfo.getPropertyGroupNum(); index++) {
            PropertyGroup group = edgeInfo.getPropertyGroupByIndex(index);
            requireParquet(group.getFileType(), "edge property group");
            EdgeSchemas.propertyGroup(group);
            groups.add(group);
            group.forEach(properties::add);
        }
        ControlFiles files = new ControlFiles(storage, datasetRoot, writeMode);
        requireDistinctPaths(edgeInfo, layout, groups, files);
        URI vertexCountUri = edgeInfo.getVerticesNumFileUri(layout);
        if (writeMode == WriteMode.CREATE_NEW && files.exists(vertexCountUri)) {
            throw new FileAlreadyExistsException(files.resolve(vertexCountUri).toString());
        }
        EdgeRecordCodec codec = new EdgeRecordCodec(properties);
        long vertexChunkSize =
                layout.getAlignedBy().equals("src")
                        ? edgeInfo.getSrcChunkSize()
                        : edgeInfo.getDstChunkSize();
        long partitionCount = ChunkMath.chunkCount(alignedVertexCount, vertexChunkSize);
        Path workDirectory = createWorkDirectory(options);
        Throwable failure = null;
        try {
            EdgeChunkWriter chunks =
                    new EdgeChunkWriter(
                            edgeInfo, layout, files, physicalWriter, writeMode, codec, groups);
            long edgeCount;
            long runCount;
            int peakRecords;
            try (EdgeRunSorter sorter =
                    new EdgeRunSorter(
                            codec,
                            layout,
                            vertexChunkSize,
                            options.maxRecordsInMemory(),
                            workDirectory)) {
                while (edges.hasNext()) {
                    EdgeRecord record = edges.next();
                    validate(record, layout, alignedVertexCount, codec);
                    sorter.add(record);
                }
                sorter.endInput();
                edgeCount = 0;
                for (long partition = 0; partition < partitionCount; partition++) {
                    try (EdgePartitionWriter writer =
                            new EdgePartitionWriter(
                                    edgeInfo,
                                    layout,
                                    partition,
                                    Math.multiplyExact(partition, vertexChunkSize),
                                    Math.min(
                                            alignedVertexCount,
                                            Math.multiplyExact(partition + 1, vertexChunkSize)),
                                    workDirectory,
                                    codec,
                                    chunks,
                                    files)) {
                        sorter.drain(partition, writer::accept);
                        edgeCount = Math.addExact(edgeCount, writer.finish());
                    }
                }
                runCount = sorter.runCount();
                peakRecords = sorter.peakRecords();
            }
            files.writeLong(vertexCountUri, alignedVertexCount);
            return new EdgeWriteStats(edgeCount, partitionCount, runCount, peakRecords);
        } catch (IOException | RuntimeException | Error exception) {
            failure = exception;
            throw exception;
        } finally {
            try {
                SpillFiles.deleteTree(workDirectory);
            } catch (IOException exception) {
                if (failure == null) {
                    throw exception;
                }
                failure.addSuppressed(exception);
            }
        }
    }

    /**
     * Fails if two adjacency lists, or an adjacency list and a property group, or two property
     * groups would write the same chunk files.
     */
    private static void requireDistinctPaths(
            EdgeInfo edgeInfo, AdjListType layout, List<PropertyGroup> groups, ControlFiles files) {
        Map<URI, String> owners = new HashMap<>();
        for (AdjListType declared : edgeInfo.getAdjacentLists().keySet()) {
            requireUnowned(
                    owners,
                    files.resolve(edgeInfo.getAdjacentListChunkUri(declared, 0, 0)),
                    "adjacency list " + declared);
        }
        for (PropertyGroup group : groups) {
            requireUnowned(
                    owners,
                    files.resolve(edgeInfo.getPropertyGroupChunkUri(group, layout, 0, 0)),
                    "property group " + group);
        }
    }

    private static void requireUnowned(Map<URI, String> owners, URI chunk, String owner) {
        String other = owners.putIfAbsent(chunk.normalize(), owner);
        if (other != null) {
            throw new IllegalArgumentException(
                    "The "
                            + other
                            + " and the "
                            + owner
                            + " write the same file: "
                            + chunk.normalize());
        }
    }

    private static Path createWorkDirectory(EdgeWriteOptions options) throws IOException {
        Path parent = options.workDirectory().orElse(null);
        return parent == null
                ? Files.createTempDirectory("graphar-edge-write-")
                : Files.createTempDirectory(parent, "graphar-edge-write-");
    }

    private static void validate(
            EdgeRecord record, AdjListType layout, long alignedVertexCount, EdgeRecordCodec codec) {
        if (record == null) {
            throw new IllegalArgumentException("Edge record cannot be null.");
        }
        if (record.source() < 0 || record.destination() < 0) {
            throw new IllegalArgumentException(
                    "Edge vertex IDs must be non-negative: "
                            + record.source()
                            + " -> "
                            + record.destination()
                            + ".");
        }
        long aligned = layout.getAlignedBy().equals("src") ? record.source() : record.destination();
        if (aligned >= alignedVertexCount) {
            throw new IllegalArgumentException(
                    "Edge "
                            + record.source()
                            + " -> "
                            + record.destination()
                            + " is aligned to vertex "
                            + aligned
                            + ", outside the declared vertex count "
                            + alignedVertexCount
                            + ".");
        }
        codec.validate(record);
    }

    private static void requireParquet(FileType fileType, String kind) {
        if (fileType != FileType.PARQUET) {
            throw new IllegalArgumentException(
                    "Graph writer supports Parquet " + kind + " only, not " + fileType + ".");
        }
    }
}
