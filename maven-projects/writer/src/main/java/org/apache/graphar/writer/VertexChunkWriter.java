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

package org.apache.graphar.writer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.PhysicalWriter;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.RecordBatches;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.WriteRequest;

/**
 * Writes the property group chunks of one vertex type from whole vertices, so that every group of a
 * vertex chunk holds the same rows. At most one vertex chunk is held in memory.
 */
final class VertexChunkWriter {
    private static final Field VERTEX_INDEX =
            new Field("_graphArVertexIndex", ColumnType.of(ColumnType.Kind.INT64), false);

    private final VertexInfo vertexInfo;
    private final ControlFiles files;
    private final PhysicalWriter physicalWriter;
    private final WriteMode mode;
    private final List<PropertyGroup> groups;
    private final List<Schema> groupSchemas = new ArrayList<>();
    private final List<Property> properties = new ArrayList<>();
    private final EdgeRecordCodec codec;

    VertexChunkWriter(
            VertexInfo vertexInfo,
            ControlFiles files,
            PhysicalWriter physicalWriter,
            WriteMode mode,
            List<PropertyGroup> groups) {
        this.vertexInfo = vertexInfo;
        this.files = files;
        this.physicalWriter = physicalWriter;
        this.mode = mode;
        this.groups = groups;
        for (PropertyGroup group : groups) {
            List<Field> fields = new ArrayList<>();
            fields.add(VERTEX_INDEX);
            fields.addAll(EdgeSchemas.propertyGroup(group).fields());
            groupSchemas.add(new Schema(fields));
            group.forEach(properties::add);
        }
        this.codec = new EdgeRecordCodec(properties);
    }

    long write(Iterator<Map<String, Object>> vertices) throws IOException {
        long chunkSize = vertexInfo.getChunkSize();
        List<Object[]> chunk = new ArrayList<>();
        long count = 0;
        long chunkIndex = 0;
        while (vertices.hasNext()) {
            chunk.add(values(vertices.next()));
            count = Math.addExact(count, 1);
            if (chunk.size() == chunkSize) {
                writeChunk(chunkIndex++, chunk, count - chunk.size());
                chunk.clear();
            }
        }
        if (!chunk.isEmpty()) {
            writeChunk(chunkIndex, chunk, count - chunk.size());
        }
        return count;
    }

    /** Snapshots one vertex, lists included, so the input may reuse its objects. */
    private Object[] values(Map<String, Object> vertex) {
        if (vertex == null) {
            throw new IllegalArgumentException("Vertex cannot be null.");
        }
        codec.validate(vertex);
        Object[] values = new Object[properties.size()];
        for (int index = 0; index < values.length; index++) {
            Object value = vertex.get(properties.get(index).getName());
            values[index] = value instanceof List<?> ? List.copyOf((List<?>) value) : value;
        }
        return values;
    }

    private void writeChunk(long chunkIndex, List<Object[]> vertices, long firstVertex)
            throws IOException {
        int offset = 0;
        for (int index = 0; index < groups.size(); index++) {
            PropertyGroup group = groups.get(index);
            Schema schema = groupSchemas.get(index);
            List<Object[]> rows = new ArrayList<>(vertices.size());
            for (int row = 0; row < vertices.size(); row++) {
                Object[] values = new Object[group.size() + 1];
                values[0] = firstVertex + row;
                System.arraycopy(vertices.get(row), offset, values, 1, group.size());
                rows.add(values);
            }
            offset += group.size();
            RecordBatch batch = RecordBatches.ofArrays(schema, rows);
            try (BatchCursor cursor = new SingleBatchCursor(batch)) {
                physicalWriter.write(
                        new WriteRequest(
                                files.resolve(
                                        vertexInfo.getPropertyGroupChunkUri(group, chunkIndex)),
                                schema,
                                mode),
                        cursor);
            }
        }
    }

    private static final class SingleBatchCursor implements BatchCursor {
        private final RecordBatch batch;
        private boolean consumed;

        private SingleBatchCursor(RecordBatch batch) {
            this.batch = batch;
        }

        @Override
        public boolean next() {
            if (consumed) {
                return false;
            }
            consumed = true;
            return true;
        }

        @Override
        public RecordBatch batch() {
            if (!consumed) {
                throw new IllegalStateException("Call next() before batch().");
            }
            return batch;
        }

        @Override
        public void close() {}
    }
}
