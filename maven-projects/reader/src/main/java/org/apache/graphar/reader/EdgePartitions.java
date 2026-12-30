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
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import org.apache.graphar.core.ChunkMath;
import org.apache.graphar.core.ChunkRange;
import org.apache.graphar.core.EdgeRange;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.storage.Storage;

/**
 * The partitions of one adjacency list: one per chunk of the vertices it is aligned by, each with
 * its own edge count and edge chunks. Ordered and unordered layouts share this structure.
 */
final class EdgePartitions {
    private final AdjListType layout;
    private final EdgeInfo edgeInfo;
    private final URI datasetRoot;
    private final Storage storage;
    private final ChunkReaders readers;

    EdgePartitions(
            AdjListType layout,
            EdgeInfo edgeInfo,
            URI datasetRoot,
            Storage storage,
            ChunkReaders readers) {
        this.layout = Objects.requireNonNull(layout, "Adjacency list type cannot be null.");
        this.edgeInfo = Objects.requireNonNull(edgeInfo, "Edge info cannot be null.");
        this.datasetRoot = DatasetUris.directory(datasetRoot);
        this.storage = Objects.requireNonNull(storage, "Storage cannot be null.");
        this.readers = Objects.requireNonNull(readers, "Physical readers cannot be null.");
        if (!edgeInfo.hasAdjListType(layout)) {
            throw new IllegalArgumentException(
                    "Edge info does not declare adjacency layout: " + layout);
        }
    }

    static boolean bySource(AdjListType layout) {
        return layout == AdjListType.ordered_by_source || layout == AdjListType.unordered_by_source;
    }

    static long vertexChunkSize(EdgeInfo edgeInfo, AdjListType layout) {
        return bySource(layout) ? edgeInfo.getSrcChunkSize() : edgeInfo.getDstChunkSize();
    }

    long vertexCount() throws IOException {
        return ControlFileReader.readNonNegativeLong(
                storage, DatasetUris.resolve(datasetRoot, edgeInfo.getVerticesNumFileUri(layout)));
    }

    long count() throws IOException {
        return ChunkMath.chunkCount(vertexCount(), vertexChunkSize(edgeInfo, layout));
    }

    long edgeCount() throws IOException {
        long total = 0;
        long partitions = count();
        for (long partition = 0; partition < partitions; partition++) {
            total = Math.addExact(total, edgeCount(partition));
        }
        return total;
    }

    /** Opens a cursor over every partition; chunks are opened as it advances. */
    EdgeCursor scan(Collection<String> properties) throws IOException {
        List<PropertySelection> selections = select(properties);
        return open(0, count(), selections);
    }

    /** Opens a cursor over one partition; chunks are opened as it advances. */
    EdgeCursor scan(long partition, Collection<String> properties) throws IOException {
        List<PropertySelection> selections = select(properties);
        long count = count();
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
        return open(partition, partition + 1, selections);
    }

    private List<PropertySelection> select(Collection<String> properties) {
        return PropertySelection.select(edgeInfo.getPropertyGroups(), properties);
    }

    private EdgeCursor open(long begin, long endExclusive, List<PropertySelection> selections)
            throws IOException {
        List<EdgeCursor.Segment> segments = new ArrayList<>();
        for (long partition = begin; partition < endExclusive; partition++) {
            addSegments(segments, partition, EdgeRange.fromOffsets(0, edgeCount(partition)));
        }
        return new EdgeCursor(edgeInfo, datasetRoot, readers, layout, segments, null, selections);
    }

    /** Splits a row range of one partition into the ranges of the edge chunks it touches. */
    void addSegments(List<EdgeCursor.Segment> segments, long partition, EdgeRange range) {
        long chunkSize = edgeInfo.getChunkSize();
        ChunkRange chunks = range.edgeChunks(chunkSize);
        for (long chunk = chunks.begin(); chunk < chunks.end(); chunk++) {
            long chunkStart = Math.multiplyExact(chunk, chunkSize);
            long start = Math.max(range.begin(), chunkStart) - chunkStart;
            long end = Math.min(range.end() - chunkStart, chunkSize);
            segments.add(new EdgeCursor.Segment(partition, chunk, new RowRange(start, end)));
        }
    }

    private long edgeCount(long partition) throws IOException {
        return ControlFileReader.readNonNegativeLong(
                storage,
                DatasetUris.resolve(datasetRoot, edgeInfo.getEdgesNumFileUri(layout, partition)));
    }
}
