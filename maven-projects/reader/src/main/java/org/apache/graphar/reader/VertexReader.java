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
import java.util.Map;
import java.util.Objects;
import org.apache.graphar.core.ChunkMath;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.storage.Storage;

/**
 * Reads one GraphAr vertex type. The property groups of a vertex chunk are aligned by row position,
 * so a range of vertex indices is translated into the row range of each touched chunk and requested
 * from only the property group chunks that hold a selected property.
 */
public final class VertexReader {
    private final VertexInfo vertexInfo;
    private final URI datasetRoot;
    private final Storage storage;
    private final PhysicalReader physicalReader;

    VertexReader(
            VertexInfo vertexInfo,
            URI datasetRoot,
            Storage storage,
            PhysicalReader physicalReader) {
        this.vertexInfo = Objects.requireNonNull(vertexInfo, "Vertex info cannot be null.");
        this.datasetRoot = DatasetUris.directory(datasetRoot);
        this.storage = Objects.requireNonNull(storage, "Storage cannot be null.");
        this.physicalReader =
                Objects.requireNonNull(physicalReader, "Physical reader cannot be null.");
    }

    /**
     * Returns the metadata that defines this vertex type.
     *
     * @return the vertex metadata
     */
    public VertexInfo vertexInfo() {
        return vertexInfo;
    }

    /**
     * Returns the number of vertices recorded for this vertex type.
     *
     * @return the vertex count
     * @throws IOException if the count file cannot be read
     */
    public long vertexCount() throws IOException {
        return ControlFileReader.readNonNegativeLong(
                storage, DatasetUris.resolve(datasetRoot, vertexInfo.getVerticesNumFileUri()));
    }

    /**
     * Opens a cursor over every vertex in index order with the requested properties. Chunks are
     * opened one at a time as the cursor advances.
     *
     * @param properties the vertex property names to read; may be empty
     * @return the vertex cursor
     * @throws IOException if the count file cannot be read
     * @throws IllegalArgumentException if a property is blank, duplicated or undeclared
     */
    public VertexCursor scan(Collection<String> properties) throws IOException {
        return scan(0, vertexCount(), properties);
    }

    /**
     * Opens a cursor over the vertices of a half-open index range with the requested properties.
     * Only the chunks the range touches are requested, and only the needed rows of each.
     *
     * @param begin the first vertex ID, inclusive
     * @param endExclusive the vertex ID after the last one
     * @param properties the vertex property names to read; may be empty
     * @return the vertex cursor
     * @throws IOException if the count file cannot be read
     * @throws IllegalArgumentException if the range is negative, reversed or beyond the vertex
     *     count, or if a property is blank, duplicated or undeclared
     */
    public VertexCursor scan(long begin, long endExclusive, Collection<String> properties)
            throws IOException {
        List<PropertySelection> selections =
                PropertySelection.select(vertexInfo.getPropertyGroups(), properties);
        long count = vertexCount();
        if (begin < 0 || endExclusive < begin || endExclusive > count) {
            throw new IllegalArgumentException(
                    "Vertex range ["
                            + begin
                            + ", "
                            + endExclusive
                            + ") is outside the "
                            + count
                            + " vertices of "
                            + vertexInfo.getType()
                            + ".");
        }
        List<VertexCursor.Segment> segments = new ArrayList<>();
        if (!selections.isEmpty() && begin < endExclusive) {
            long chunkSize = vertexInfo.getChunkSize();
            long lastChunk = ChunkMath.chunkIndex(endExclusive - 1, chunkSize);
            for (long chunk = ChunkMath.chunkIndex(begin, chunkSize); chunk <= lastChunk; chunk++) {
                long chunkStart = Math.multiplyExact(chunk, chunkSize);
                long start = Math.max(begin, chunkStart) - chunkStart;
                long end = Math.min(endExclusive - chunkStart, chunkSize);
                segments.add(new VertexCursor.Segment(chunk, new RowRange(start, end)));
            }
        }
        return new VertexCursor(
                vertexInfo, datasetRoot, physicalReader, segments, selections, begin, endExclusive);
    }

    /**
     * Reads the requested properties of one vertex through a one-row range.
     *
     * @param vertexId the vertex ID
     * @param properties the vertex property names to read; may be empty
     * @return the property values by name, including null values
     * @throws IOException if a chunk cannot be read
     * @throws IllegalArgumentException if the ID is negative or not below the vertex count, or if a
     *     property is blank, duplicated or undeclared
     */
    public Map<String, Object> properties(long vertexId, Collection<String> properties)
            throws IOException {
        if (vertexId < 0) {
            throw new IllegalArgumentException("Vertex ID cannot be negative: " + vertexId);
        }
        try (VertexCursor cursor = scan(vertexId, Math.addExact(vertexId, 1), properties)) {
            if (!cursor.next()) {
                throw new IllegalArgumentException("Vertex ID is not below the vertex count.");
            }
            return cursor.vertex().properties();
        }
    }
}
