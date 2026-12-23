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

package org.apache.graphar.io.csv;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.PhysicalWriter;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.WriteRequest;
import org.apache.graphar.storage.OutputFile;
import org.apache.graphar.storage.PositionOutput;
import org.apache.graphar.storage.Storage;

/**
 * Writes GraphAr chunks as UTF-8 CSV: a header row with the column names, then one row per record
 * ended by LF, with the field rules of {@link CsvValues}. This matches what Arrow's CSV writer
 * produces for the same columns, so C++ and Spark read the files back.
 *
 * <p>CSV has no list type, so a schema with a list column is rejected, as the GraphAr spec says. A
 * finished CSV file is not appended to: {@link WriteMode#APPEND} is rejected.
 */
public final class CsvPhysicalWriter implements PhysicalWriter {
    private static final ColumnType HEADER_TYPE = ColumnType.of(ColumnType.Kind.STRING);

    private final Storage storage;

    /** Creates a writer that resolves every output URI through {@code storage}. */
    public CsvPhysicalWriter(Storage storage) {
        this.storage = Objects.requireNonNull(storage, "storage");
    }

    @Override
    public void write(WriteRequest request, BatchCursor batches) throws IOException {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(batches, "batches");
        try {
            Schema schema = request.schema();
            for (Field field : schema.fields()) {
                if (!CsvValues.supports(field.type())) {
                    throw new IllegalArgumentException(
                            "CSV cannot hold column '"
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
                            "CSV chunks are written whole; write mode " + request.mode());
            }
            try (Writer text =
                    new BufferedWriter(
                            new OutputStreamWriter(
                                    new PositionOutputStream(output), StandardCharsets.UTF_8))) {
                List<Field> fields = schema.fields();
                for (int column = 0; column < fields.size(); column++) {
                    if (column > 0) {
                        text.write(',');
                    }
                    text.write(CsvValues.encode(fields.get(column).name(), HEADER_TYPE));
                }
                text.write('\n');
                while (batches.next()) {
                    RecordBatch batch =
                            Objects.requireNonNull(batches.batch(), "batch cursor returned null");
                    if (!schema.equals(batch.schema())) {
                        throw new IllegalArgumentException(
                                "A batch schema differs from the write schema.");
                    }
                    for (int row = 0; row < batch.rowCount(); row++) {
                        if (fields.size() == 1) {
                            text.write(
                                    CsvValues.encodeOnly(
                                            batch.column(0).getObject(row), fields.get(0)));
                            text.write('\n');
                            continue;
                        }
                        for (int column = 0; column < fields.size(); column++) {
                            if (column > 0) {
                                text.write(',');
                            }
                            text.write(
                                    CsvValues.encode(
                                            batch.column(column).getObject(row),
                                            fields.get(column).type()));
                        }
                        text.write('\n');
                    }
                }
            }
        } finally {
            batches.close();
        }
    }

    /** Adapts a {@link PositionOutput} to the {@link OutputStream} that a text writer needs. */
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
