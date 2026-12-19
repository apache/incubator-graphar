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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.TreeSet;
import org.apache.graphar.core.ChunkMath;
import org.apache.graphar.core.ChunkRange;
import org.apache.graphar.core.EdgeRange;
import org.apache.graphar.core.OffsetLocation;
import org.apache.graphar.core.OrderedAdjacencyResolver;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnRef;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.Projection;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.RowRange;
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
    private static final AdjListType LAYOUT = AdjListType.ordered_by_source;
    private static final String OFFSET_COLUMN = "_graphArOffset";

    private final EdgeInfo edgeInfo;
    private final URI datasetRoot;
    private final Storage storage;
    private final PhysicalReader physicalReader;
    private final OrderedAdjacencyResolver resolver;

    OrderedSourceEdgeReader(
            EdgeInfo edgeInfo, URI datasetRoot, Storage storage, PhysicalReader physicalReader) {
        this.edgeInfo = Objects.requireNonNull(edgeInfo, "Edge info cannot be null.");
        this.datasetRoot = DatasetUris.directory(datasetRoot);
        this.storage = Objects.requireNonNull(storage, "Storage cannot be null.");
        this.physicalReader =
                Objects.requireNonNull(physicalReader, "Physical reader cannot be null.");
        this.resolver = new OrderedAdjacencyResolver(edgeInfo, LAYOUT);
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
     * Returns the number of source vertices recorded for this adjacency list.
     *
     * @return the source vertex count
     * @throws IOException if the count file cannot be read
     */
    public long vertexCount() throws IOException {
        return ControlFileReader.readNonNegativeLong(
                storage, DatasetUris.resolve(datasetRoot, edgeInfo.getVerticesNumFileUri(LAYOUT)));
    }

    /**
     * Returns the number of edges, summed over the edge count file of every partition.
     *
     * @return the edge count
     * @throws IOException if a count file cannot be read
     */
    public long edgeCount() throws IOException {
        long total = 0;
        for (long count : partitionEdgeCounts()) {
            total = Math.addExact(total, count);
        }
        return total;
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
        List<PropertySelection> selections =
                PropertySelection.select(edgeInfo.getPropertyGroups(), properties);
        OffsetLocation location = resolver.locate(sourceId);
        EdgeRange range = readOffsetPair(location);
        List<EdgeCursor.Segment> segments = new ArrayList<>();
        addSegments(segments, location.vertexChunkIndex(), range);
        return new EdgeCursor(
                edgeInfo, datasetRoot, physicalReader, segments, sourceId, selections);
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
        Objects.requireNonNull(sourceIds, "Source IDs cannot be null.");
        Map<Long, List<Long>> result = new LinkedHashMap<>();
        for (Long sourceId : sourceIds) {
            if (sourceId == null || sourceId < 0) {
                throw new IllegalArgumentException("Invalid source vertex ID: " + sourceId);
            }
            result.put(sourceId, new ArrayList<>());
        }
        if (result.isEmpty()) {
            return result;
        }
        long vertexCount = vertexCount();
        long chunkSize = edgeInfo.getSrcChunkSize();
        Map<Long, TreeSet<Long>> byChunk = new TreeMap<>();
        for (Long sourceId : result.keySet()) {
            if (sourceId >= vertexCount) {
                throw new IllegalArgumentException(
                        "Source vertex "
                                + sourceId
                                + " is not below the vertex count "
                                + vertexCount
                                + ".");
            }
            byChunk.computeIfAbsent(
                            ChunkMath.chunkIndex(sourceId, chunkSize), chunk -> new TreeSet<>())
                    .add(sourceId);
        }
        for (Map.Entry<Long, TreeSet<Long>> chunk : byChunk.entrySet()) {
            readChunkNeighbors(chunk.getKey(), new ArrayList<>(chunk.getValue()), result);
        }
        return result;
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
        if (begin < 0 || endExclusive < begin) {
            throw new IllegalArgumentException(
                    "Invalid source vertex range [" + begin + ", " + endExclusive + ").");
        }
        long vertexCount = vertexCount();
        if (endExclusive > vertexCount) {
            throw new IllegalArgumentException(
                    "Source vertex range ["
                            + begin
                            + ", "
                            + endExclusive
                            + ") exceeds the vertex count "
                            + vertexCount
                            + ".");
        }
        long[] degrees = new long[Math.toIntExact(endExclusive - begin)];
        long chunkSize = edgeInfo.getSrcChunkSize();
        long vertex = begin;
        while (vertex < endExclusive) {
            OffsetLocation location = resolver.locate(vertex);
            long chunkEnd =
                    Math.min(
                            endExclusive,
                            Math.multiplyExact(location.vertexChunkIndex() + 1, chunkSize));
            int vertices = Math.toIntExact(chunkEnd - vertex);
            long[] offsets =
                    readOffsets(location, Math.addExact(location.offsetIndex(), vertices + 1));
            if (offsets.length != vertices + 1) {
                throw new IllegalArgumentException(
                        "GraphAr offset chunk "
                                + location.offsetChunkUri()
                                + " does not cover source vertices ["
                                + vertex
                                + ", "
                                + chunkEnd
                                + ").");
            }
            for (int index = 0; index < vertices; index++) {
                long degree = offsets[index + 1] - offsets[index];
                if (degree < 0) {
                    throw new IllegalArgumentException(
                            "GraphAr offsets decrease at source vertex " + (vertex + index) + ".");
                }
                degrees[Math.toIntExact(vertex - begin) + index] = degree;
            }
            vertex = chunkEnd;
        }
        return degrees;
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
        List<PropertySelection> selections =
                PropertySelection.select(edgeInfo.getPropertyGroups(), properties);
        long[] counts = partitionEdgeCounts();
        List<EdgeCursor.Segment> segments = new ArrayList<>();
        for (int partition = 0; partition < counts.length; partition++) {
            addSegments(segments, partition, EdgeRange.fromOffsets(0, counts[partition]));
        }
        return new EdgeCursor(edgeInfo, datasetRoot, physicalReader, segments, null, selections);
    }

    private void readChunkNeighbors(long partition, List<Long> sorted, Map<Long, List<Long>> result)
            throws IOException {
        long first = sorted.get(0);
        OffsetLocation location = resolver.locate(first);
        int span = Math.toIntExact(sorted.get(sorted.size() - 1) - first);
        long[] offsets = readOffsets(location, Math.addExact(location.offsetIndex(), span + 2L));
        if (offsets.length != span + 2) {
            throw new IllegalArgumentException(
                    "GraphAr offset chunk "
                            + location.offsetChunkUri()
                            + " does not cover source vertices ["
                            + first
                            + ", "
                            + (first + span + 1)
                            + ").");
        }
        List<Long> run = new ArrayList<>();
        long runEnd = -1;
        for (long vertex : sorted) {
            int index = Math.toIntExact(vertex - first);
            EdgeRange range = EdgeRange.fromOffsets(offsets[index], offsets[index + 1]);
            if (range.isEmpty()) {
                continue;
            }
            if (!run.isEmpty() && range.begin() != runEnd) {
                readRun(partition, run, offsets, first, result);
                run.clear();
            }
            run.add(vertex);
            runEnd = range.end();
        }
        if (!run.isEmpty()) {
            readRun(partition, run, offsets, first, result);
        }
    }

    private void readRun(
            long partition,
            List<Long> run,
            long[] offsets,
            long firstVertex,
            Map<Long, List<Long>> result)
            throws IOException {
        int firstIndex = Math.toIntExact(run.get(0) - firstVertex);
        int lastIndex = Math.toIntExact(run.get(run.size() - 1) - firstVertex);
        List<EdgeCursor.Segment> segments = new ArrayList<>();
        addSegments(
                segments,
                partition,
                EdgeRange.fromOffsets(offsets[firstIndex], offsets[lastIndex + 1]));
        int member = 0;
        long remaining = degreeOf(run.get(0), firstVertex, offsets);
        try (EdgeCursor cursor =
                new EdgeCursor(
                        edgeInfo, datasetRoot, physicalReader, segments, run.get(0), List.of())) {
            while (cursor.next()) {
                while (remaining == 0 && member + 1 < run.size()) {
                    remaining = degreeOf(run.get(++member), firstVertex, offsets);
                }
                if (remaining == 0) {
                    throw new IllegalArgumentException(
                            "GraphAr adjacency chunks returned more rows than the offsets of "
                                    + "source vertices "
                                    + run
                                    + " allow.");
                }
                result.get(run.get(member)).add(cursor.edge().destination());
                remaining--;
            }
        }
        if (remaining != 0 || member + 1 != run.size()) {
            throw new IllegalArgumentException(
                    "GraphAr adjacency chunks returned fewer rows than the offsets of source "
                            + "vertices "
                            + run
                            + " require.");
        }
    }

    private static long degreeOf(long vertex, long firstVertex, long[] offsets) {
        int index = Math.toIntExact(vertex - firstVertex);
        return offsets[index + 1] - offsets[index];
    }

    private void addSegments(List<EdgeCursor.Segment> segments, long partition, EdgeRange range) {
        long chunkSize = edgeInfo.getChunkSize();
        ChunkRange chunks = range.edgeChunks(chunkSize);
        for (long chunk = chunks.begin(); chunk < chunks.end(); chunk++) {
            long chunkStart = Math.multiplyExact(chunk, chunkSize);
            long start = Math.max(range.begin(), chunkStart) - chunkStart;
            long end = Math.min(range.end() - chunkStart, chunkSize);
            segments.add(new EdgeCursor.Segment(partition, chunk, new RowRange(start, end)));
        }
    }

    private EdgeRange readOffsetPair(OffsetLocation location) throws IOException {
        long[] pair = readOffsets(location, Math.addExact(location.offsetIndex(), 2));
        if (pair.length != 2) {
            throw new IllegalArgumentException(
                    "Source vertex "
                            + location.vertexId()
                            + " has no offset pair in "
                            + location.offsetChunkUri());
        }
        return EdgeRange.fromOffsets(pair[0], pair[1]);
    }

    private long[] readOffsets(OffsetLocation location, long endExclusive) throws IOException {
        URI uri = DatasetUris.resolve(datasetRoot, location.offsetChunkUri());
        int expected = Math.toIntExact(endExclusive - location.offsetIndex());
        ReadRequest request =
                ReadRequest.builder(uri)
                        .projection(Projection.of(ColumnRef.of(OFFSET_COLUMN)))
                        .rowRange(new RowRange(location.offsetIndex(), endExclusive))
                        .build();
        long[] offsets = new long[expected];
        int count = 0;
        try (BatchCursor cursor = physicalReader.read(request).cursor()) {
            while (cursor.next()) {
                RecordBatch batch = cursor.batch();
                for (int row = 0; row < batch.rowCount(); row++) {
                    Object value = batch.column(0).getObject(row);
                    if (!(value instanceof Long) && !(value instanceof Integer)) {
                        throw new IllegalArgumentException(
                                "GraphAr offset chunk "
                                        + uri
                                        + " must hold INT64 or INT32 offsets.");
                    }
                    if (count == expected) {
                        throw new IllegalArgumentException(
                                "GraphAr offset chunk "
                                        + uri
                                        + " returned rows outside its range.");
                    }
                    offsets[count++] = ((Number) value).longValue();
                }
            }
        }
        return count == expected ? offsets : Arrays.copyOf(offsets, count);
    }

    private long[] partitionEdgeCounts() throws IOException {
        long partitions = ChunkMath.chunkCount(vertexCount(), edgeInfo.getSrcChunkSize());
        long[] counts = new long[Math.toIntExact(partitions)];
        for (int partition = 0; partition < counts.length; partition++) {
            counts[partition] =
                    ControlFileReader.readNonNegativeLong(
                            storage,
                            DatasetUris.resolve(
                                    datasetRoot, edgeInfo.getEdgesNumFileUri(LAYOUT, partition)));
        }
        return counts;
    }
}
