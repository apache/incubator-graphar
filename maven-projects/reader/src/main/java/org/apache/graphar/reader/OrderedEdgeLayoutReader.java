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
 * Reads one GraphAr edge type through one of its ordered adjacency lists.
 *
 * <p>The edges of a vertex are found through its offset chunk: the two offsets that bound the
 * vertex give a half-open row range of its partition, which is then requested from only the
 * adjacency and property chunks that range touches. The layout decides which endpoint the vertex
 * is: the source for {@code ordered_by_source}, the destination for {@code ordered_by_dest}.
 */
final class OrderedEdgeLayoutReader {
    private static final String OFFSET_COLUMN = "_graphArOffset";

    private final AdjListType layout;
    private final String endpoint;
    private final long vertexChunkSize;
    private final EdgeInfo edgeInfo;
    private final URI datasetRoot;
    private final Storage storage;
    private final PhysicalReader physicalReader;
    private final OrderedAdjacencyResolver resolver;

    OrderedEdgeLayoutReader(
            AdjListType layout,
            EdgeInfo edgeInfo,
            URI datasetRoot,
            Storage storage,
            PhysicalReader physicalReader) {
        this.layout = Objects.requireNonNull(layout, "Adjacency list type cannot be null.");
        this.edgeInfo = Objects.requireNonNull(edgeInfo, "Edge info cannot be null.");
        this.datasetRoot = DatasetUris.directory(datasetRoot);
        this.storage = Objects.requireNonNull(storage, "Storage cannot be null.");
        this.physicalReader =
                Objects.requireNonNull(physicalReader, "Physical reader cannot be null.");
        this.resolver = new OrderedAdjacencyResolver(edgeInfo, layout);
        this.endpoint = layout == AdjListType.ordered_by_source ? "source" : "destination";
        this.vertexChunkSize = chunkSizeOf(edgeInfo, layout);
    }

    static long chunkSizeOf(EdgeInfo edgeInfo, AdjListType layout) {
        return layout == AdjListType.ordered_by_source
                ? edgeInfo.getSrcChunkSize()
                : edgeInfo.getDstChunkSize();
    }

    EdgeInfo edgeInfo() {
        return edgeInfo;
    }

    long vertexCount() throws IOException {
        return ControlFileReader.readNonNegativeLong(
                storage, DatasetUris.resolve(datasetRoot, edgeInfo.getVerticesNumFileUri(layout)));
    }

    long edgeCount() throws IOException {
        long total = 0;
        for (long count : partitionEdgeCounts()) {
            total = Math.addExact(total, count);
        }
        return total;
    }

    EdgeCursor edges(long vertexId, Collection<String> properties) throws IOException {
        List<PropertySelection> selections =
                PropertySelection.select(edgeInfo.getPropertyGroups(), properties);
        OffsetLocation location = resolver.locate(vertexId);
        EdgeRange range = readOffsetPair(location);
        List<EdgeCursor.Segment> segments = new ArrayList<>();
        addSegments(segments, location.vertexChunkIndex(), range);
        return new EdgeCursor(
                edgeInfo, datasetRoot, physicalReader, layout, segments, vertexId, selections);
    }

    Map<Long, List<Long>> neighbors(Collection<Long> vertexIds) throws IOException {
        Objects.requireNonNull(vertexIds, "Vertex IDs cannot be null.");
        Map<Long, List<Long>> result = new LinkedHashMap<>();
        for (Long vertexId : vertexIds) {
            if (vertexId == null || vertexId < 0) {
                throw new IllegalArgumentException(
                        "Invalid " + endpoint + " vertex ID: " + vertexId);
            }
            result.put(vertexId, new ArrayList<>());
        }
        if (result.isEmpty()) {
            return result;
        }
        long vertexCount = vertexCount();
        Map<Long, TreeSet<Long>> byChunk = new TreeMap<>();
        for (Long vertexId : result.keySet()) {
            if (vertexId >= vertexCount) {
                throw new IllegalArgumentException(
                        "The "
                                + endpoint
                                + " vertex "
                                + vertexId
                                + " is not below the vertex count "
                                + vertexCount
                                + ".");
            }
            byChunk.computeIfAbsent(
                            ChunkMath.chunkIndex(vertexId, vertexChunkSize),
                            chunk -> new TreeSet<>())
                    .add(vertexId);
        }
        for (Map.Entry<Long, TreeSet<Long>> chunk : byChunk.entrySet()) {
            readChunkNeighbors(chunk.getKey(), new ArrayList<>(chunk.getValue()), result);
        }
        return result;
    }

    long[] degrees(long begin, long endExclusive) throws IOException {
        if (begin < 0 || endExclusive < begin) {
            throw new IllegalArgumentException(
                    "Invalid " + endpoint + " vertex range [" + begin + ", " + endExclusive + ").");
        }
        long vertexCount = vertexCount();
        if (endExclusive > vertexCount) {
            throw new IllegalArgumentException(
                    "The "
                            + endpoint
                            + " vertex range ["
                            + begin
                            + ", "
                            + endExclusive
                            + ") exceeds the vertex count "
                            + vertexCount
                            + ".");
        }
        long[] degrees = new long[Math.toIntExact(endExclusive - begin)];
        long chunkSize = vertexChunkSize;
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
                                + " does not cover "
                                + endpoint
                                + " vertices ["
                                + vertex
                                + ", "
                                + chunkEnd
                                + ").");
            }
            for (int index = 0; index < vertices; index++) {
                long degree = offsets[index + 1] - offsets[index];
                if (degree < 0) {
                    throw new IllegalArgumentException(
                            "GraphAr offsets decrease at "
                                    + endpoint
                                    + " vertex "
                                    + (vertex + index)
                                    + ".");
                }
                degrees[Math.toIntExact(vertex - begin) + index] = degree;
            }
            vertex = chunkEnd;
        }
        return degrees;
    }

    EdgeCursor scanEdges(Collection<String> properties) throws IOException {
        List<PropertySelection> selections =
                PropertySelection.select(edgeInfo.getPropertyGroups(), properties);
        long[] counts = partitionEdgeCounts();
        List<EdgeCursor.Segment> segments = new ArrayList<>();
        for (int partition = 0; partition < counts.length; partition++) {
            addSegments(segments, partition, EdgeRange.fromOffsets(0, counts[partition]));
        }
        return new EdgeCursor(
                edgeInfo, datasetRoot, physicalReader, layout, segments, null, selections);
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
                            + " does not cover "
                            + endpoint
                            + " vertices ["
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
        boolean bySource = layout == AdjListType.ordered_by_source;
        int member = 0;
        long remaining = degreeOf(run.get(0), firstVertex, offsets);
        try (EdgeCursor cursor =
                new EdgeCursor(
                        edgeInfo,
                        datasetRoot,
                        physicalReader,
                        layout,
                        segments,
                        run.get(0),
                        List.of())) {
            while (cursor.next()) {
                while (remaining == 0 && member + 1 < run.size()) {
                    remaining = degreeOf(run.get(++member), firstVertex, offsets);
                }
                if (remaining == 0) {
                    throw new IllegalArgumentException(
                            "GraphAr adjacency chunks returned more rows than the offsets of "
                                    + endpoint
                                    + " vertices "
                                    + run
                                    + " allow.");
                }
                GraphEdge edge = cursor.edge();
                result.get(run.get(member)).add(bySource ? edge.destination() : edge.source());
                remaining--;
            }
        }
        if (remaining != 0 || member + 1 != run.size()) {
            throw new IllegalArgumentException(
                    "GraphAr adjacency chunks returned fewer rows than the offsets of "
                            + endpoint
                            + " vertices "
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
                    "The "
                            + endpoint
                            + " vertex "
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
        long partitions = ChunkMath.chunkCount(vertexCount(), vertexChunkSize);
        long[] counts = new long[Math.toIntExact(partitions)];
        for (int partition = 0; partition < counts.length; partition++) {
            counts[partition] =
                    ControlFileReader.readNonNegativeLong(
                            storage,
                            DatasetUris.resolve(
                                    datasetRoot, edgeInfo.getEdgesNumFileUri(layout, partition)));
        }
        return counts;
    }
}
