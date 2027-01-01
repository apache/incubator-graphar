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
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import org.apache.graphar.core.ChunkMath;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.storage.Storage;

/**
 * Reads one GraphAr vertex type. The property groups of a vertex chunk are aligned by row position,
 * so a range of vertex indices is translated into the row range of each touched chunk and requested
 * from only the property group chunks that hold a selected property, and from the label chunks when
 * labels are selected.
 */
public final class VertexReader {
    private final VertexInfo vertexInfo;
    private final URI datasetRoot;
    private final Storage storage;
    private final ChunkReaders readers;

    VertexReader(VertexInfo vertexInfo, URI datasetRoot, Storage storage, ChunkReaders readers) {
        this.vertexInfo = Objects.requireNonNull(vertexInfo, "Vertex info cannot be null.");
        this.datasetRoot = DatasetUris.directory(datasetRoot);
        this.storage = Objects.requireNonNull(storage, "Storage cannot be null.");
        this.readers = Objects.requireNonNull(readers, "Physical readers cannot be null.");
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
        return scan(begin, endExclusive, properties, List.of());
    }

    /**
     * Opens a cursor over the vertices of a half-open index range with the requested properties and
     * labels. {@link GraphVertex#labels()} then returns the requested labels that a vertex carries.
     *
     * @param begin the first vertex ID, inclusive
     * @param endExclusive the vertex ID after the last one
     * @param properties the vertex property names to read; may be empty
     * @param labels the labels to read, for example {@code vertexInfo().getLabels()}; may be empty
     * @return the vertex cursor
     * @throws IOException if the count file cannot be read
     * @throws IllegalArgumentException if the range is negative, reversed or beyond the vertex
     *     count, or if a property or label is blank, duplicated or undeclared
     */
    public VertexCursor scan(
            long begin, long endExclusive, Collection<String> properties, Collection<String> labels)
            throws IOException {
        List<PropertySelection> selections =
                PropertySelection.select(vertexInfo.getPropertyGroups(), properties);
        List<String> selectedLabels = selectLabels(labels);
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
        return open(begin, endExclusive, selections, selectedLabels);
    }

    private List<String> selectLabels(Collection<String> labels) {
        Objects.requireNonNull(labels, "Selected labels cannot be null.");
        Set<String> requested = new LinkedHashSet<>();
        for (String label : labels) {
            if (label == null || label.isBlank()) {
                throw new IllegalArgumentException("Selected labels cannot be blank.");
            }
            if (!requested.add(label)) {
                throw new IllegalArgumentException("Selected label is duplicated: " + label);
            }
        }
        List<String> declared = new ArrayList<>();
        for (String label : vertexInfo.getLabels()) {
            if (requested.remove(label)) {
                declared.add(label);
            }
        }
        if (!requested.isEmpty()) {
            throw new IllegalArgumentException("Undeclared labels: " + requested);
        }
        return declared;
    }

    private VertexCursor open(
            long begin,
            long endExclusive,
            List<PropertySelection> selections,
            List<String> labels) {
        List<VertexCursor.Segment> segments = new ArrayList<>();
        if (!(selections.isEmpty() && labels.isEmpty()) && begin < endExclusive) {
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
                vertexInfo,
                datasetRoot,
                readers,
                segments,
                selections,
                labels,
                begin,
                endExclusive);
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

    /**
     * Reads every label that one vertex carries through a one-row range.
     *
     * @param vertexId the vertex ID
     * @return the label names in declaration order; empty if the vertex type declares none
     * @throws IOException if a chunk cannot be read
     * @throws IllegalArgumentException if the ID is negative or not below the vertex count
     */
    public Set<String> labels(long vertexId) throws IOException {
        if (vertexId < 0) {
            throw new IllegalArgumentException("Vertex ID cannot be negative: " + vertexId);
        }
        try (VertexCursor cursor =
                scan(vertexId, Math.addExact(vertexId, 1), List.of(), vertexInfo.getLabels())) {
            if (!cursor.next()) {
                throw new IllegalArgumentException("Vertex ID is not below the vertex count.");
            }
            return cursor.vertex().labels();
        }
    }

    /**
     * Reads the requested properties of several vertices. Vertices with consecutive IDs share one
     * row range per chunk and property group; the vertex count is read once for the whole batch.
     *
     * @param vertexIds the vertex IDs, in any order; duplicates are read once
     * @param properties the vertex property names to read; may be empty
     * @return the property values of each vertex, in ascending ID order
     * @throws IOException if a chunk cannot be read
     * @throws IllegalArgumentException if an ID is negative or not below the vertex count, or if a
     *     property is blank, duplicated or undeclared
     */
    public Map<Long, Map<String, Object>> properties(
            Collection<Long> vertexIds, Collection<String> properties) throws IOException {
        Objects.requireNonNull(vertexIds, "Vertex IDs cannot be null.");
        List<PropertySelection> selections =
                PropertySelection.select(vertexInfo.getPropertyGroups(), properties);
        long count = vertexCount();
        TreeSet<Long> selected = new TreeSet<>();
        for (Long vertexId : vertexIds) {
            Objects.requireNonNull(vertexId, "Vertex IDs cannot contain null.");
            if (vertexId < 0 || vertexId >= count) {
                throw new IllegalArgumentException(
                        "Vertex ID "
                                + vertexId
                                + " is outside the "
                                + count
                                + " vertices of "
                                + vertexInfo.getType()
                                + ".");
            }
            selected.add(vertexId);
        }
        Map<Long, Map<String, Object>> result = new LinkedHashMap<>();
        while (!selected.isEmpty()) {
            long begin = selected.pollFirst();
            long end = begin + 1;
            while (!selected.isEmpty() && selected.first() == end) {
                selected.pollFirst();
                end++;
            }
            try (VertexCursor cursor = open(begin, end, selections, List.of())) {
                while (cursor.next()) {
                    result.put(cursor.vertex().id(), cursor.vertex().properties());
                }
            }
        }
        return result;
    }
}
