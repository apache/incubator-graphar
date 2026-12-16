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
import java.util.Map;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.storage.Storage;

/**
 * Reads one GraphAr edge type through its {@code ordered_by_dest} adjacency list.
 *
 * <p>The incoming edges of a vertex are found through its offset chunk: the two offsets that bound
 * the vertex give a half-open row range of its partition, which is then requested from only the
 * adjacency and property chunks that range touches. Edge cursors report the destination as the
 * requested vertex and read the source from the adjacency chunk.
 */
public final class OrderedDestinationEdgeReader {
    private final OrderedEdgeLayoutReader layout;

    OrderedDestinationEdgeReader(
            EdgeInfo edgeInfo, URI datasetRoot, Storage storage, PhysicalReader physicalReader) {
        this.layout =
                new OrderedEdgeLayoutReader(
                        AdjListType.ordered_by_dest,
                        edgeInfo,
                        datasetRoot,
                        storage,
                        physicalReader);
    }

    /**
     * Returns the metadata that defines this edge type.
     *
     * @return the edge metadata
     */
    public EdgeInfo edgeInfo() {
        return layout.edgeInfo();
    }

    /**
     * Returns the number of destination vertices recorded for this adjacency list.
     *
     * @return the destination vertex count
     * @throws IOException if the count file cannot be read
     */
    public long vertexCount() throws IOException {
        return layout.vertexCount();
    }

    /**
     * Returns the number of edges, summed over the edge count file of every partition.
     *
     * @return the edge count
     * @throws IOException if a count file cannot be read
     */
    public long edgeCount() throws IOException {
        return layout.edgeCount();
    }

    /**
     * Opens a cursor over the sources of one destination vertex, in adjacency order.
     *
     * @param destinationId the destination vertex ID
     * @return an edge cursor without edge properties
     * @throws IOException if the offset chunk cannot be read
     */
    public EdgeCursor sources(long destinationId) throws IOException {
        return edges(destinationId, List.of());
    }

    /**
     * Opens a cursor over the incoming edges of one destination vertex with the requested
     * properties.
     *
     * @param destinationId the destination vertex ID
     * @param properties the edge property names to read; may be empty
     * @return the edge cursor
     * @throws IOException if the offset chunk cannot be read
     */
    public EdgeCursor edges(long destinationId, Collection<String> properties) throws IOException {
        return layout.edges(destinationId, properties);
    }

    /**
     * Reads the sources of many destination vertices at once, sharing physical requests between
     * vertices of the same chunk.
     *
     * <p>Request policy: the vertices are grouped by vertex chunk. Each touched chunk costs one
     * offset request, which covers the rows from the first to the last requested vertex of that
     * chunk, so offsets of unrequested vertices in between are read as well. The adjacency range of
     * each vertex comes from those offsets; ranges that touch (the end of one is the start of the
     * next) are merged, and a merged range is requested once per edge chunk it spans, with only the
     * source column. Ranges separated by the edges of an unrequested vertex are never merged, so no
     * adjacency row of an unrequested vertex is read and none has to be dropped.
     *
     * <p>The result iterates in the order of first occurrence in {@code destinationIds}. A
     * destination that appears several times is read once and appears once. A destination without
     * incoming edges is present with an empty list. Each list holds the sources in adjacency order,
     * exactly as {@link #sources(long)} returns them. The map and its lists are mutable copies
     * owned by the caller.
     *
     * @param destinationIds the destination vertex IDs; may be empty
     * @return the sources of each distinct destination
     * @throws IllegalArgumentException if an ID is {@code null}, negative or not below the
     *     destination vertex count; this is checked before any offset or adjacency chunk is read
     * @throws IOException if the vertex count file, an offset chunk or an adjacency chunk cannot be
     *     read
     */
    public Map<Long, List<Long>> sources(Collection<Long> destinationIds) throws IOException {
        return layout.neighbors(destinationIds);
    }

    /**
     * Returns the in-degree of one destination vertex, read from the two offsets that bound it.
     *
     * @param destinationId the destination vertex ID
     * @return the number of incoming edges
     * @throws IOException if the vertex count file or the offset chunk cannot be read
     */
    public long degree(long destinationId) throws IOException {
        return degrees(destinationId, Math.addExact(destinationId, 1))[0];
    }

    /**
     * Returns the in-degrees of the destination vertices {@code [begin, endExclusive)}. Only the
     * offset chunks the range touches are read, each with the row range that bounds the range in
     * it; no adjacency chunk is read.
     *
     * @param begin the first destination vertex ID
     * @param endExclusive the destination vertex ID after the last one
     * @return the out-degree of each vertex, indexed from {@code begin}
     * @throws IOException if the vertex count file or an offset chunk cannot be read
     */
    public long[] degrees(long begin, long endExclusive) throws IOException {
        return layout.degrees(begin, endExclusive);
    }

    /**
     * Opens a cursor over every edge in adjacency order, without edge properties.
     *
     * @return the edge cursor
     * @throws IOException if a count file cannot be read
     */
    public EdgeCursor scanEdges() throws IOException {
        return scanEdges(List.of());
    }

    /**
     * Opens a cursor over every edge in adjacency order with the requested properties. Chunks are
     * opened one at a time as the cursor advances.
     *
     * @param properties the edge property names to read; may be empty
     * @return the edge cursor
     * @throws IOException if a count file cannot be read
     */
    public EdgeCursor scanEdges(Collection<String> properties) throws IOException {
        return layout.scanEdges(properties);
    }
}
