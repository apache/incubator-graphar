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
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.storage.Storage;

/**
 * Reads one GraphAr edge type through one of its unordered adjacency lists, {@code
 * unordered_by_source} or {@code unordered_by_dest}.
 *
 * <p>An unordered list has no offsets, so the edges of one vertex cannot be located without reading
 * its whole partition. This reader therefore only streams: the whole list, or one partition. A
 * partition holds the edges whose aligned vertex (the source for {@code unordered_by_source}, the
 * destination for {@code unordered_by_dest}) is in the vertex chunk with the same index. Use {@link
 * OrderedSourceEdgeReader} or {@link OrderedDestinationEdgeReader} to look up single vertices.
 */
public final class UnorderedEdgeReader {
    private final AdjListType layout;
    private final EdgeInfo edgeInfo;
    private final EdgePartitions partitions;

    UnorderedEdgeReader(
            AdjListType layout,
            EdgeInfo edgeInfo,
            URI datasetRoot,
            Storage storage,
            ChunkReaders readers) {
        this.layout = Objects.requireNonNull(layout, "Adjacency list type cannot be null.");
        if (layout.isOrdered()) {
            throw new IllegalArgumentException(
                    "An unordered edge reader requires an unordered layout: " + layout);
        }
        this.edgeInfo = edgeInfo;
        this.partitions = new EdgePartitions(layout, edgeInfo, datasetRoot, storage, readers);
    }

    /**
     * Returns the metadata that defines this edge type.
     *
     * @return the edge metadata
     */
    public EdgeInfo edgeInfo() {
        return edgeInfo;
    }

    /**
     * Returns the adjacency list that this reader scans.
     *
     * @return {@code unordered_by_source} or {@code unordered_by_dest}
     */
    public AdjListType layout() {
        return layout;
    }

    /**
     * Returns the number of vertices recorded on the side this adjacency list is aligned by.
     *
     * @return the aligned vertex count
     * @throws IOException if the count file cannot be read
     */
    public long vertexCount() throws IOException {
        return partitions.vertexCount();
    }

    /**
     * Returns the number of partitions, one per chunk of the aligned vertices.
     *
     * @return the partition count
     * @throws IOException if the vertex count file cannot be read
     */
    public long partitionCount() throws IOException {
        return partitions.count();
    }

    /**
     * Returns the number of edges, summed over the edge count file of every partition.
     *
     * @return the edge count
     * @throws IOException if a count file cannot be read
     */
    public long edgeCount() throws IOException {
        return partitions.edgeCount();
    }

    /**
     * Opens a cursor over every edge in stored order, without edge properties.
     *
     * @return the edge cursor
     * @throws IOException if a count file cannot be read
     */
    public EdgeCursor scanEdges() throws IOException {
        return scanEdges(List.of());
    }

    /**
     * Opens a cursor over every edge in stored order with the requested properties. Partitions come
     * in index order and the edges inside each one in no particular order. Chunks are opened one at
     * a time as the cursor advances.
     *
     * @param properties the edge property names to read; may be empty
     * @return the edge cursor
     * @throws IOException if a count file cannot be read
     * @throws IllegalArgumentException if a property is blank, duplicated or undeclared
     */
    public EdgeCursor scanEdges(Collection<String> properties) throws IOException {
        return partitions.scan(0, partitions.count(), properties);
    }

    /**
     * Opens a cursor over the edges of one partition in stored order with the requested properties.
     * Separate partitions can be scanned by separate workers.
     *
     * @param partition the partition index
     * @param properties the edge property names to read; may be empty
     * @return the edge cursor
     * @throws IOException if a count file cannot be read
     * @throws IllegalArgumentException if the partition does not exist, or if a property is blank,
     *     duplicated or undeclared
     */
    public EdgeCursor scanPartition(long partition, Collection<String> properties)
            throws IOException {
        long count = partitions.count();
        if (partition < 0 || partition >= count) {
            throw new IllegalArgumentException(
                    "Partition "
                            + partition
                            + " is outside the "
                            + count
                            + " partitions of "
                            + layout
                            + ".");
        }
        return partitions.scan(partition, partition + 1, properties);
    }
}
