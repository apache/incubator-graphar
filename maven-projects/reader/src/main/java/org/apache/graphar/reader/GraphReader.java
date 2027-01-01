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

package org.apache.graphar.reader;

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.Objects;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.loader.GraphInfoLoader;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.storage.Storage;

/**
 * Entry point for reading the topology, edge properties and vertex properties of a GraphAr dataset
 * without JNI. Metadata comes from {@code graphar-info}, chunk arithmetic from {@code
 * graphar-core}, GraphAr control files from a {@link Storage}, and every data chunk from a
 * format-specific {@link PhysicalReader}.
 */
public final class GraphReader {
    private final GraphInfo graphInfo;
    private final URI datasetRoot;
    private final Storage storage;
    private final ChunkReaders readers;

    /**
     * Opens a graph whose metadata is already loaded.
     *
     * @param graphInfo the graph metadata
     * @param datasetRoot the directory that relative chunk paths resolve against
     * @param storage the storage that holds the GraphAr control files
     * @param physicalReader the reader for every data chunk, whatever file type the metadata
     *     declares; it must read Parquet if labels are read, because label chunks are always
     *     Parquet files
     */
    public GraphReader(
            GraphInfo graphInfo, URI datasetRoot, Storage storage, PhysicalReader physicalReader) {
        this(graphInfo, datasetRoot, storage, ChunkReaders.of(physicalReader));
    }

    /**
     * Opens a graph whose metadata is already loaded and whose chunks may have several file types.
     *
     * <p>Each chunk is read by the reader given for the file type of its adjacency list or property
     * group. A reader that cannot project columns or seek to a row range, such as one for CSV,
     * reads the chunk from its start, and the rows and columns that were not asked for are dropped;
     * the {@code reports()} of a cursor list these capabilities as declined.
     *
     * <p>Label chunks have no file type in the metadata and are always Parquet files, so reading
     * labels needs a reader for {@link FileType#PARQUET}, also when the properties are stored in
     * another format.
     *
     * @param graphInfo the graph metadata
     * @param datasetRoot the directory that relative chunk paths resolve against
     * @param storage the storage that holds the GraphAr control files
     * @param physicalReaders the reader for each file type; opening a chunk of another type fails
     */
    public GraphReader(
            GraphInfo graphInfo,
            URI datasetRoot,
            Storage storage,
            Map<FileType, PhysicalReader> physicalReaders) {
        this(graphInfo, datasetRoot, storage, ChunkReaders.of(physicalReaders));
    }

    private GraphReader(
            GraphInfo graphInfo, URI datasetRoot, Storage storage, ChunkReaders readers) {
        this.graphInfo = Objects.requireNonNull(graphInfo, "Graph info cannot be null.");
        this.datasetRoot = DatasetUris.directory(datasetRoot);
        this.storage = Objects.requireNonNull(storage, "Storage cannot be null.");
        this.readers = readers;
    }

    /**
     * Loads graph metadata and opens the graph rooted at its declared base URI.
     *
     * @param graphYamlUri the graph YAML file
     * @param loader the metadata loader
     * @param storage the storage that holds the GraphAr control files
     * @param physicalReader the reader for every data chunk, whatever file type the metadata
     *     declares; it must read Parquet if labels are read, because label chunks are always
     *     Parquet files
     * @return the opened graph
     * @throws IOException if the metadata cannot be loaded
     */
    public static GraphReader open(
            URI graphYamlUri,
            GraphInfoLoader loader,
            Storage storage,
            PhysicalReader physicalReader)
            throws IOException {
        GraphInfo loaded = load(graphYamlUri, loader);
        return new GraphReader(loaded, loaded.getBaseUri(), storage, physicalReader);
    }

    /**
     * Loads graph metadata and opens the graph rooted at its declared base URI, with a reader for
     * each file type.
     *
     * @param graphYamlUri the graph YAML file
     * @param loader the metadata loader
     * @param storage the storage that holds the GraphAr control files
     * @param physicalReaders the reader for each file type; opening a chunk of another type fails
     * @return the opened graph
     * @throws IOException if the metadata cannot be loaded
     * @see #GraphReader(GraphInfo, URI, Storage, Map)
     */
    public static GraphReader open(
            URI graphYamlUri,
            GraphInfoLoader loader,
            Storage storage,
            Map<FileType, PhysicalReader> physicalReaders)
            throws IOException {
        GraphInfo loaded = load(graphYamlUri, loader);
        return new GraphReader(loaded, loaded.getBaseUri(), storage, physicalReaders);
    }

    private static GraphInfo load(URI graphYamlUri, GraphInfoLoader loader) throws IOException {
        Objects.requireNonNull(graphYamlUri, "Graph YAML URI cannot be null.");
        return Objects.requireNonNull(loader, "Graph info loader cannot be null.")
                .loadGraphInfo(graphYamlUri);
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
     * Opens the {@code ordered_by_source} adjacency of one declared edge type.
     *
     * @param srcType the source vertex type
     * @param edgeType the edge type
     * @param dstType the destination vertex type
     * @return the edge reader
     */
    public OrderedSourceEdgeReader edge(String srcType, String edgeType, String dstType) {
        return new OrderedSourceEdgeReader(
                graphInfo.getEdgeInfo(srcType, edgeType, dstType), datasetRoot, storage, readers);
    }

    /**
     * Opens the {@code ordered_by_dest} adjacency of one declared edge type.
     *
     * @param srcType the source vertex type
     * @param edgeType the edge type
     * @param dstType the destination vertex type
     * @return the edge reader for incoming edges
     * @throws IllegalArgumentException if the edge type does not declare {@code ordered_by_dest}
     */
    public OrderedDestinationEdgeReader incomingEdges(
            String srcType, String edgeType, String dstType) {
        return new OrderedDestinationEdgeReader(
                graphInfo.getEdgeInfo(srcType, edgeType, dstType), datasetRoot, storage, readers);
    }

    /**
     * Opens one unordered adjacency list of one declared edge type for scans.
     *
     * @param srcType the source vertex type
     * @param edgeType the edge type
     * @param dstType the destination vertex type
     * @param layout {@code unordered_by_source} or {@code unordered_by_dest}
     * @return the edge reader
     * @throws IllegalArgumentException if {@code layout} is ordered or the edge type does not
     *     declare it
     */
    public UnorderedEdgeReader unorderedEdges(
            String srcType, String edgeType, String dstType, AdjListType layout) {
        return new UnorderedEdgeReader(
                layout,
                graphInfo.getEdgeInfo(srcType, edgeType, dstType),
                datasetRoot,
                storage,
                readers);
    }

    /**
     * Opens one declared vertex type.
     *
     * @param vertexType the vertex type
     * @return the vertex reader
     */
    public VertexReader vertex(String vertexType) {
        return new VertexReader(graphInfo.getVertexInfo(vertexType), datasetRoot, storage, readers);
    }
}
