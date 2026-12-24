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

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.ReadCapability;
import org.apache.graphar.io.ReadReport;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.ReadResult;
import org.apache.graphar.io.Schema;
import org.apache.graphar.storage.SeekableInput;
import org.apache.graphar.storage.Storage;

/**
 * Reads GraphAr chunks stored as CSV: a header row with the column names, then one row per record,
 * as described in {@link CsvRecordParser} and {@link CsvValues}.
 *
 * <p>CSV stores no types, so every request must carry an {@link ReadRequest#expectedSchema()
 * expected schema}. The batch schema follows the header of the file: a column that the expected
 * schema declares gets its declared type, and a column it does not declare is returned as a
 * nullable string, so a caller that compares schemas sees the difference.
 *
 * <p>CSV has no index and no column layout, so this reader cannot skip rows, columns or values
 * while reading. It applies none of the read capabilities and rejects a request that asks for any
 * of them, rather than filtering in memory and reporting that as pushdown.
 */
public final class CsvPhysicalReader implements PhysicalReader {
    static final int BATCH_ROWS = 4096;

    private final Storage storage;

    /** Creates a reader that resolves every input URI through {@code storage}. */
    public CsvPhysicalReader(Storage storage) {
        this.storage = Objects.requireNonNull(storage, "storage");
    }

    @Override
    public Set<ReadCapability> capabilities() {
        return EnumSet.noneOf(ReadCapability.class);
    }

    @Override
    public ReadResult read(ReadRequest request) throws IOException {
        Objects.requireNonNull(request, "request");
        if (!request.requestedCapabilities().isEmpty()) {
            throw new UnsupportedOperationException(
                    "CSV cannot apply "
                            + request.requestedCapabilities()
                            + " while reading; read the whole file instead.");
        }
        Schema expected =
                request.expectedSchema()
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                "CSV stores no types; the request for "
                                                        + request.uri()
                                                        + " needs an expected schema."));
        for (Field field : expected.fields()) {
            if (!CsvValues.supports(field.type())) {
                throw new IllegalArgumentException(
                        "CSV cannot hold column '"
                                + field.name()
                                + "' of type "
                                + field.type().kind()
                                + ".");
            }
        }
        SeekableInput input =
                Objects.requireNonNull(storage.inputFile(request.uri()), "storage inputFile")
                        .open();
        try {
            Reader text =
                    new BufferedReader(
                            new InputStreamReader(
                                    new SeekableInputStream(input), StandardCharsets.UTF_8));
            CsvRecordParser parser = new CsvRecordParser(text);
            List<CsvRecordParser.CsvField> header = parser.next();
            if (header == null) {
                throw new IOException("CSV chunk " + request.uri() + " has no header row.");
            }
            Schema schema = new Schema(fields(header, expected));
            CsvBatchCursor cursor = new CsvBatchCursor(request.uri(), parser, schema, text);
            input = null;
            return new ReadResult(
                    request,
                    cursor,
                    new ReadReport(
                            EnumSet.noneOf(ReadCapability.class),
                            EnumSet.noneOf(ReadCapability.class)));
        } finally {
            if (input != null) {
                input.close();
            }
        }
    }

    private static List<Field> fields(List<CsvRecordParser.CsvField> header, Schema expected) {
        List<Field> fields = new ArrayList<>(header.size());
        for (CsvRecordParser.CsvField name : header) {
            Field declared = null;
            for (Field field : expected.fields()) {
                if (field.name().equals(name.text)) {
                    declared = field;
                    break;
                }
            }
            fields.add(
                    declared != null
                            ? declared
                            : new Field(name.text, ColumnType.of(ColumnType.Kind.STRING), true));
        }
        return fields;
    }

    /** Adapts a {@link SeekableInput} to the {@link InputStream} that a text reader needs. */
    private static final class SeekableInputStream extends InputStream {
        private final SeekableInput input;
        private final ByteBuffer single = ByteBuffer.allocate(1);

        SeekableInputStream(SeekableInput input) {
            this.input = input;
        }

        @Override
        public int read() throws IOException {
            single.clear();
            int count = checked(input.read(single));
            return count < 0 ? -1 : single.get(0) & 0xff;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            if (length == 0) {
                return 0;
            }
            return checked(input.read(ByteBuffer.wrap(buffer, offset, length)));
        }

        private static int checked(int count) throws IOException {
            if (count == 0) {
                throw new IOException("Seekable input made no progress while reading.");
            }
            return count < 0 ? -1 : count;
        }

        @Override
        public void close() throws IOException {
            input.close();
        }
    }
}
