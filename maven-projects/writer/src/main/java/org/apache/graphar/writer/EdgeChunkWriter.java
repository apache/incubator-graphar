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

import java.io.BufferedInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.PhysicalWriter;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.RecordBatches;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.WriteRequest;

/**
 * Writes the physical chunks of one adjacency layout: the adjacency chunk and every edge property
 * group chunk of an edge chunk from the same spilled rows, so that they stay row-aligned, and the
 * offset chunk of a partition.
 */
final class EdgeChunkWriter {
    private static final int BATCH_ROWS = 1024;

    private final EdgeInfo edgeInfo;
    private final AdjListType layout;
    private final ControlFiles files;
    private final PhysicalWriter physicalWriter;
    private final WriteMode mode;
    private final EdgeRecordCodec codec;
    private final List<PropertyGroup> groups;
    private final List<Schema> groupSchemas = new ArrayList<>();

    EdgeChunkWriter(
            EdgeInfo edgeInfo,
            AdjListType layout,
            ControlFiles files,
            PhysicalWriter physicalWriter,
            WriteMode mode,
            EdgeRecordCodec codec,
            List<PropertyGroup> groups) {
        this.edgeInfo = edgeInfo;
        this.layout = layout;
        this.files = files;
        this.physicalWriter = physicalWriter;
        this.mode = mode;
        this.codec = codec;
        this.groups = groups;
        for (PropertyGroup group : groups) {
            groupSchemas.add(EdgeSchemas.propertyGroup(group));
        }
    }

    void writeChunk(long partition, long chunk, Path spill, long rows) throws IOException {
        write(
                edgeInfo.getAdjacentListChunkUri(layout, partition, chunk),
                EdgeSchemas.TOPOLOGY,
                new SpillCursor(
                        spill,
                        rows,
                        codec,
                        EdgeSchemas.TOPOLOGY,
                        record -> new Object[] {record.source(), record.destination()}));
        for (int index = 0; index < groups.size(); index++) {
            PropertyGroup group = groups.get(index);
            write(
                    edgeInfo.getPropertyGroupChunkUri(group, layout, partition, chunk),
                    groupSchemas.get(index),
                    new SpillCursor(
                            spill,
                            rows,
                            codec,
                            groupSchemas.get(index),
                            record -> propertyRow(group, record)));
        }
    }

    void writeOffsets(long partition, Path offsets, long count) throws IOException {
        write(
                edgeInfo.getOffsetChunkUri(layout, partition),
                EdgeSchemas.OFFSETS,
                new OffsetCursor(offsets, count));
    }

    private void write(URI uri, Schema schema, BatchCursor cursor) throws IOException {
        physicalWriter.write(new WriteRequest(files.resolve(uri), schema, mode), cursor);
    }

    private static Object[] propertyRow(PropertyGroup group, EdgeRecord record) {
        Object[] values = new Object[group.size()];
        int index = 0;
        for (Property property : group) {
            values[index++] = record.properties().get(property.getName());
        }
        return values;
    }

    private interface RowMapper {
        Object[] map(EdgeRecord record);
    }

    private abstract static class FileCursor implements BatchCursor {
        private final Schema schema;
        private final long count;
        private long read;
        private RecordBatch batch;

        private FileCursor(Schema schema, long count) {
            this.schema = schema;
            this.count = count;
        }

        abstract Object[] readRow() throws IOException;

        @Override
        public boolean next() throws IOException {
            if (read == count) {
                return false;
            }
            int size = Math.toIntExact(Math.min(BATCH_ROWS, count - read));
            List<Object[]> rows = new ArrayList<>(size);
            for (int index = 0; index < size; index++) {
                rows.add(readRow());
            }
            read += size;
            batch = RecordBatches.ofArrays(schema, rows);
            return true;
        }

        @Override
        public RecordBatch batch() {
            if (batch == null) {
                throw new IllegalStateException("Call next() before batch().");
            }
            return batch;
        }
    }

    private static final class SpillCursor extends FileCursor {
        private final EdgeRecordInput input;
        private final RowMapper mapper;

        private SpillCursor(
                Path path, long count, EdgeRecordCodec codec, Schema schema, RowMapper mapper)
                throws IOException {
            super(schema, count);
            this.input = new EdgeRecordInput(path, codec);
            this.mapper = mapper;
        }

        @Override
        Object[] readRow() throws IOException {
            EdgeRecord record = input.next();
            if (record == null) {
                throw new IOException("Unexpected end of an edge chunk spill file.");
            }
            return mapper.map(record);
        }

        @Override
        public void close() throws IOException {
            input.close();
        }
    }

    private static final class OffsetCursor extends FileCursor {
        private final DataInputStream input;

        private OffsetCursor(Path path, long count) throws IOException {
            super(EdgeSchemas.OFFSETS, count);
            this.input = new DataInputStream(new BufferedInputStream(Files.newInputStream(path)));
        }

        @Override
        Object[] readRow() throws IOException {
            return new Object[] {input.readLong()};
        }

        @Override
        public void close() throws IOException {
            input.close();
        }
    }
}
