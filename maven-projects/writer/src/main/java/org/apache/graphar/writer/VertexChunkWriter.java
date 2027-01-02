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
import java.net.URI;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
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
 * Writes the property group chunks and the label chunks of one vertex type from whole vertices, so
 * that every file of a vertex chunk holds the same rows. At most one vertex chunk is held in
 * memory.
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
    private final List<String> labels;
    private final Set<String> declaredLabels;
    private final Schema labelSchema;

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
        this.labels = vertexInfo.getLabels();
        this.declaredLabels = new HashSet<>(labels);
        if (declaredLabels.size() != labels.size()) {
            throw new IllegalArgumentException(
                    "Vertex type '"
                            + vertexInfo.getType()
                            + "' declares a label more than once: "
                            + labels
                            + ".");
        }
        this.labelSchema = labels.isEmpty() ? null : labelSchema(labels);
    }

    /** Returns one boolean column per label. Label chunks have no vertex index column. */
    private static Schema labelSchema(List<String> labels) {
        List<Field> fields = new ArrayList<>();
        for (String label : labels) {
            fields.add(new Field(label, ColumnType.of(ColumnType.Kind.BOOLEAN), false));
        }
        return new Schema(fields);
    }

    <V> long write(
            Iterator<V> vertices,
            Function<V, Map<String, Object>> propertiesOf,
            Function<V, Set<String>> labelsOf)
            throws IOException {
        long chunkSize = vertexInfo.getChunkSize();
        List<Object[]> chunk = new ArrayList<>();
        long count = 0;
        long chunkIndex = 0;
        while (vertices.hasNext()) {
            V vertex = vertices.next();
            if (vertex == null) {
                throw new IllegalArgumentException("Vertex cannot be null.");
            }
            chunk.add(values(propertiesOf.apply(vertex), labelsOf.apply(vertex)));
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

    /**
     * Snapshots one vertex, lists included, so the input may reuse its objects. The property values
     * come first, followed by one boolean per declared label.
     */
    private Object[] values(Map<String, Object> vertex, Set<String> carried) {
        codec.validate(vertex);
        for (String label : carried) {
            if (!declaredLabels.contains(label)) {
                throw new IllegalArgumentException(
                        "Vertex type '"
                                + vertexInfo.getType()
                                + "' does not declare the label '"
                                + label
                                + "'.");
            }
        }
        Object[] values = new Object[properties.size() + labels.size()];
        for (int index = 0; index < properties.size(); index++) {
            Object value = vertex.get(properties.get(index).getName());
            values[index] = value instanceof List<?> ? List.copyOf((List<?>) value) : value;
        }
        for (int index = 0; index < labels.size(); index++) {
            values[properties.size() + index] = carried.contains(labels.get(index));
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
            write(vertexInfo.getPropertyGroupChunkUri(group, chunkIndex), schema, rows);
        }
        if (labelSchema != null) {
            List<Object[]> rows = new ArrayList<>(vertices.size());
            for (Object[] vertex : vertices) {
                rows.add(Arrays.copyOfRange(vertex, offset, vertex.length));
            }
            write(vertexInfo.getLabelChunkUri(chunkIndex), labelSchema, rows);
        }
    }

    private void write(URI chunk, Schema schema, List<Object[]> rows) throws IOException {
        RecordBatch batch = RecordBatches.ofArrays(schema, rows);
        try (BatchCursor cursor = new SingleBatchCursor(batch)) {
            physicalWriter.write(new WriteRequest(files.resolve(chunk), schema, mode), cursor);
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
