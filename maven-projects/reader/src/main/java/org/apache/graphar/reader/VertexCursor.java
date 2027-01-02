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
import java.util.List;
import java.util.Map;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.ReadReport;
import org.apache.graphar.io.RowRange;

/**
 * A closeable cursor over a half-open range of vertices in index order. Each vertex is joined with
 * the same row of the selected property group chunks and of the label chunk, which GraphAr aligns
 * by row position. When neither a property nor a label is selected the IDs are produced from the
 * range alone and no chunk is read.
 */
public final class VertexCursor implements AutoCloseable {
    static final String INDEX_COLUMN = "_graphArVertexIndex";

    private final VertexInfo vertexInfo;
    private final URI datasetRoot;
    private final ChunkReaders readers;
    private final List<Segment> segments;
    private final List<PropertySelection> selections;
    private final PropertyRow.Columns columns;
    private final List<String> labels;
    private final long endExclusive;
    private final List<ReadReport> reports = new ArrayList<>();
    private long nextId;
    private int segmentIndex;
    private AlignedRows rows;
    private GraphVertex current;
    private boolean closed;

    VertexCursor(
            VertexInfo vertexInfo,
            URI datasetRoot,
            ChunkReaders readers,
            List<Segment> segments,
            List<PropertySelection> selections,
            List<String> labels,
            long begin,
            long endExclusive) {
        this.vertexInfo = vertexInfo;
        this.datasetRoot = datasetRoot;
        this.readers = readers;
        this.segments = List.copyOf(segments);
        this.selections = selections;
        this.columns = new PropertyRow.Columns(selections);
        this.labels = labels;
        this.nextId = begin;
        this.endExclusive = endExclusive;
    }

    /**
     * Advances to the next vertex.
     *
     * @return whether a vertex is available
     * @throws IOException if a chunk cannot be read
     */
    public boolean next() throws IOException {
        current = null;
        while (!closed) {
            if (selections.isEmpty() && labels.isEmpty()) {
                if (nextId == endExclusive) {
                    close();
                    return false;
                }
                current = new GraphVertex(nextId++, Map.of());
                return true;
            }
            if (rows == null) {
                if (segmentIndex == segments.size()) {
                    close();
                    return false;
                }
                rows = open(segments.get(segmentIndex++));
                continue;
            }
            if (!rows.next()) {
                AlignedRows finished = rows;
                rows = null;
                finished.close();
                continue;
            }
            if (!selections.isEmpty()) {
                Object index = rows.value(0, 0);
                if (!(index instanceof Long) || (Long) index != nextId) {
                    throw new IllegalArgumentException(
                            "GraphAr vertex index "
                                    + index
                                    + " does not match row position "
                                    + nextId);
                }
            }
            current = new GraphVertex(nextId, properties(), currentLabels());
            nextId++;
            return true;
        }
        return false;
    }

    /**
     * Returns the current vertex after {@link #next()} returns {@code true}.
     *
     * @return the current vertex
     */
    public GraphVertex vertex() {
        if (current == null) {
            throw new IllegalStateException("No current vertex. Call next() first.");
        }
        return current;
    }

    /**
     * Returns the physical read reports of the chunks opened so far, in request order.
     *
     * @return the read reports
     */
    public List<ReadReport> reports() {
        return List.copyOf(reports);
    }

    @Override
    public void close() throws IOException {
        closed = true;
        current = null;
        if (rows != null) {
            AlignedRows open = rows;
            rows = null;
            open.close();
        }
    }

    private Map<String, Object> properties() {
        if (selections.isEmpty()) {
            return Map.of();
        }
        Object[] values = new Object[columns.size()];
        int position = 0;
        for (int chunk = 0; chunk < selections.size(); chunk++) {
            int size = selections.get(chunk).names.size();
            int offset = chunk == 0 ? 1 : 0;
            for (int column = 0; column < size; column++) {
                values[position++] = rows.value(chunk, column + offset);
            }
        }
        return new PropertyRow(columns, values);
    }

    private List<String> currentLabels() {
        if (labels.isEmpty()) {
            return List.of();
        }
        List<String> carried = new ArrayList<>();
        for (int column = 0; column < labels.size(); column++) {
            Object value = rows.value(selections.size(), column);
            if (!(value instanceof Boolean)) {
                throw new IllegalArgumentException(
                        "GraphAr label "
                                + labels.get(column)
                                + " of vertex "
                                + nextId
                                + " must be a boolean, not "
                                + value
                                + ".");
            }
            if ((Boolean) value) {
                carried.add(labels.get(column));
            }
        }
        return carried;
    }

    private AlignedRows open(Segment segment) throws IOException {
        List<ChunkReaders.Chunk> chunks = new ArrayList<>();
        for (int index = 0; index < selections.size(); index++) {
            PropertySelection selection = selections.get(index);
            List<String> columns = new ArrayList<>();
            if (index == 0) {
                columns.add(INDEX_COLUMN);
            }
            columns.addAll(selection.names);
            chunks.add(
                    new ChunkReaders.Chunk(
                            DatasetUris.resolve(
                                    datasetRoot,
                                    vertexInfo.getPropertyGroupChunkUri(
                                            selection.group, segment.chunk)),
                            selection.group.getFileType(),
                            ChunkSchemas.vertexProperties(selection.group),
                            columns));
        }
        if (!labels.isEmpty()) {
            chunks.add(
                    new ChunkReaders.Chunk(
                            DatasetUris.resolve(
                                    datasetRoot, vertexInfo.getLabelChunkUri(segment.chunk)),
                            FileType.PARQUET,
                            ChunkSchemas.labels(vertexInfo.getLabels()),
                            labels));
        }
        return AlignedRows.open(readers, chunks, segment.range, reports);
    }

    static final class Segment {
        private final long chunk;
        private final RowRange range;

        Segment(long chunk, RowRange range) {
            this.chunk = chunk;
            this.range = range;
        }
    }
}
