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
 * Reads one GraphAr edge type through its {@code ordered_by_source} adjacency list.
 *
 * <p>The outgoing edges of a vertex are found through its offset chunk: the two offsets that bound
 * the vertex give a half-open row range of its partition, which is then requested from only the
 * adjacency and property chunks that range touches. Offsets are INT64; INT32 offsets, as written by
 * the Spark library, are accepted too.
 */
public final class OrderedSourceEdgeReader {
    private final OrderedEdgeLayoutReader layout;

    OrderedSourceEdgeReader(
            EdgeInfo edgeInfo, URI datasetRoot, Storage storage, PhysicalReader physicalReader) {
        this.layout =
                new OrderedEdgeLayoutReader(
                        AdjListType.ordered_by_source,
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
     * Returns the number of source vertices recorded for this adjacency list.
     *
     * @return the source vertex count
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
     * Opens a cursor over the destinations of one source vertex, in adjacency order.
     *
     * @param sourceId the source vertex ID
     * @return an edge cursor without edge properties
     * @throws IOException if the offset chunk cannot be read
     */
    public EdgeCursor neighbors(long sourceId) throws IOException {
        return edges(sourceId, List.of());
    }

    /**
     * Opens a cursor over the outgoing edges of one source vertex with the requested properties.
     *
     * @param sourceId the source vertex ID
     * @param properties the edge property names to read; may be empty
     * @return the edge cursor
     * @throws IOException if the offset chunk cannot be read
     */
    public EdgeCursor edges(long sourceId, Collection<String> properties) throws IOException {
        return layout.edges(sourceId, properties);
    }

    /**
     * Reads the destinations of many source vertices at once, sharing physical requests between
     * vertices of the same chunk.
     *
     * <p>Request policy: the vertices are grouped by vertex chunk. Each touched chunk costs one
     * offset request, which covers the rows from the first to the last requested vertex of that
     * chunk, so offsets of unrequested vertices in between are read as well. The adjacency range of
     * each vertex comes from those offsets; ranges that touch (the end of one is the start of the
     * next) are merged, and a merged range is requested once per edge chunk it spans, with only the
     * destination column. Ranges separated by the edges of an unrequested vertex are never merged,
     * so no adjacency row of an unrequested vertex is read and none has to be dropped.
     *
     * <p>The result iterates in the order of first occurrence in {@code sourceIds}. A source that
     * appears several times is read once and appears once. A source without outgoing edges is
     * present with an empty list. Each list holds the destinations in adjacency order, exactly as
     * {@link #neighbors(long)} returns them. The map and its lists are mutable copies owned by the
     * caller.
     *
     * @param sourceIds the source vertex IDs; may be empty
     * @return the destinations of each distinct source
     * @throws IllegalArgumentException if an ID is {@code null}, negative or not below the source
     *     vertex count; this is checked before any offset or adjacency chunk is read
     * @throws IOException if the vertex count file, an offset chunk or an adjacency chunk cannot be
     *     read
     */
    public Map<Long, List<Long>> neighbors(Collection<Long> sourceIds) throws IOException {
        return layout.neighbors(sourceIds);
    }

    /**
     * Returns the out-degree of one source vertex, read from the two offsets that bound it.
     *
     * @param sourceId the source vertex ID
     * @return the number of outgoing edges
     * @throws IOException if the vertex count file or the offset chunk cannot be read
     */
    public long degree(long sourceId) throws IOException {
        return degrees(sourceId, Math.addExact(sourceId, 1))[0];
    }

    /**
     * Returns the out-degrees of the source vertices {@code [begin, endExclusive)}. Only the offset
     * chunks the range touches are read, each with the row range that bounds the range in it; no
     * adjacency chunk is read.
     *
     * @param begin the first source vertex ID
     * @param endExclusive the source vertex ID after the last one
     * @return the out-degree of each vertex, indexed from {@code begin}
     * @throws IOException if the vertex count file or an offset chunk cannot be read
     */
    public long[] degrees(long begin, long endExclusive) throws IOException {
        return layout.degrees(begin, endExclusive);
    }

    /**
     * Returns the out-degree statistics of all source vertices. Only offset chunks are read.
     *
     * @return the statistics
     * @throws IOException if the vertex count file or an offset chunk cannot be read
     */
    public DegreeStats degreeStats() throws IOException {
        return degreeStats(0, vertexCount());
    }

    /**
     * Returns the out-degree statistics of the source vertices {@code [begin, endExclusive)}, for
     * example of one vertex chunk. Reads the same offset chunks as {@link #degrees(long, long)},
     * but holds the degrees of only a part of a large range in memory at a time.
     *
     * @param begin the first source vertex ID
     * @param endExclusive the source vertex ID after the last one
     * @return the statistics of the range
     * @throws IOException if the vertex count file or an offset chunk cannot be read
     */
    public DegreeStats degreeStats(long begin, long endExclusive) throws IOException {
        return degreeStats(begin, endExclusive, 1 << 20);
    }

    /** Reads parts of whole vertex chunks, with at most {@code maxVertices} if a chunk allows. */
    DegreeStats degreeStats(long begin, long endExclusive, long maxVertices) throws IOException {
        // Reads no offsets, but rejects a bad end before the first part is read.
        degrees(endExclusive, endExclusive);
        long chunkSize = edgeInfo().getSrcChunkSize();
        long partSize = Math.max(1, maxVertices / chunkSize) * chunkSize;
        long edgeCount = 0;
        long verticesWithEdges = 0;
        long max = 0;
        long vertex = begin;
        do {
            long partEnd = vertex + Math.min(endExclusive - vertex, partSize - vertex % partSize);
            for (long degree : degrees(vertex, partEnd)) {
                edgeCount = Math.addExact(edgeCount, degree);
                verticesWithEdges += degree > 0 ? 1 : 0;
                max = Math.max(max, degree);
            }
            vertex = partEnd;
        } while (vertex < endExclusive);
        return new DegreeStats(endExclusive - begin, edgeCount, verticesWithEdges, max);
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
