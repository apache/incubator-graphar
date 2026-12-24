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

package org.apache.graphar.io.json;

import com.fasterxml.jackson.core.JsonEncoding;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonFactoryBuilder;
import com.fasterxml.jackson.core.JsonGenerator;
import java.io.IOException;
import java.io.OutputStream;
import java.util.List;
import java.util.Objects;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.PhysicalWriter;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.WriteRequest;
import org.apache.graphar.storage.OutputFile;
import org.apache.graphar.storage.PositionOutput;
import org.apache.graphar.storage.Storage;

/**
 * Writes GraphAr chunks as UTF-8 JSON lines: one object per row with the keys in schema order and
 * every key present, {@code null} for a null value, each line ended by LF. Values follow {@link
 * JsonValues}, which matches what Spark writes and reads.
 *
 * <p>A finished JSON chunk is not appended to: {@link org.apache.graphar.io.WriteMode#APPEND} is
 * rejected.
 */
public final class JsonPhysicalWriter implements PhysicalWriter {
    private static final JsonFactory FACTORY =
            new JsonFactoryBuilder().rootValueSeparator("\n").build();

    private final Storage storage;

    /**
     * Creates a writer that resolves every output URI through {@code storage}.
     *
     * @param storage resolves each output URI to a writable file
     */
    public JsonPhysicalWriter(Storage storage) {
        this.storage = Objects.requireNonNull(storage, "storage");
    }

    @Override
    public void write(WriteRequest request, BatchCursor batches) throws IOException {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(batches, "batches");
        try {
            Schema schema = request.schema();
            List<Field> fields = schema.fields();
            for (Field field : fields) {
                if (!JsonValues.supports(field.type())) {
                    throw new IllegalArgumentException(
                            "JSON cannot hold column '"
                                    + field.name()
                                    + "' of type "
                                    + field.type().kind()
                                    + ".");
                }
            }
            OutputFile file = storage.outputFile(request.uri());
            PositionOutput output;
            switch (request.mode()) {
                case CREATE_NEW:
                    output = file.create();
                    break;
                case OVERWRITE:
                    output = file.createOrOverwrite();
                    break;
                default:
                    throw new UnsupportedOperationException(
                            "JSON chunks are written whole; write mode " + request.mode());
            }
            try (JsonGenerator generator =
                    FACTORY.createGenerator(new PositionOutputStream(output), JsonEncoding.UTF8)) {
                boolean any = false;
                while (batches.next()) {
                    RecordBatch batch =
                            Objects.requireNonNull(batches.batch(), "batch cursor returned null");
                    if (!schema.equals(batch.schema())) {
                        throw new IllegalArgumentException(
                                "A batch schema differs from the write schema.");
                    }
                    for (int row = 0; row < batch.rowCount(); row++) {
                        generator.writeStartObject();
                        for (int column = 0; column < fields.size(); column++) {
                            Field field = fields.get(column);
                            Object value = batch.column(column).getObject(row);
                            if (value == null && !field.nullable()) {
                                throw new IllegalArgumentException(
                                        "Column '"
                                                + field.name()
                                                + "': null in a non-nullable field");
                            }
                            generator.writeFieldName(field.name());
                            try {
                                JsonValues.write(generator, value, field.type());
                            } catch (ClassCastException | IllegalArgumentException exception) {
                                throw new IllegalArgumentException(
                                        "Column '" + field.name() + "': " + exception.getMessage(),
                                        exception);
                            }
                        }
                        generator.writeEndObject();
                        any = true;
                    }
                }
                if (any) {
                    generator.writeRaw('\n');
                }
            }
        } finally {
            batches.close();
        }
    }

    /** Adapts a {@link PositionOutput} to the stream that the JSON generator writes. */
    private static final class PositionOutputStream extends OutputStream {
        private final PositionOutput output;

        PositionOutputStream(PositionOutput output) {
            this.output = output;
        }

        @Override
        public void write(int value) throws IOException {
            output.write(new byte[] {(byte) value});
        }

        @Override
        public void write(byte[] buffer, int offset, int length) throws IOException {
            output.write(buffer, offset, length);
        }

        @Override
        public void flush() throws IOException {
            output.flush();
        }

        @Override
        public void close() throws IOException {
            output.close();
        }
    }
}
