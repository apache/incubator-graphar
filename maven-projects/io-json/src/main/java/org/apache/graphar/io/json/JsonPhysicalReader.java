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

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.json.JsonReadFeature;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.EnumSet;
import java.util.Objects;
import java.util.Set;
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
 * Reads GraphAr JSON chunks: one JSON object per row, as Spark writes them, with values as {@link
 * JsonValues} describes.
 *
 * <p>JSON stores no types and no column order, so a request must carry an expected schema, and the
 * batches follow it. A key missing from an object is a null; it is an error in a non-nullable
 * column. A key the schema does not declare and a key repeated in one object are errors, so no data
 * is dropped silently.
 *
 * <p>JSON has no index, so no read capability is applied, and a request that asks for one is
 * rejected instead of being filtered in memory.
 */
public final class JsonPhysicalReader implements PhysicalReader {
    static final int BATCH_ROWS = 4096;

    static final JsonFactory FACTORY =
            JsonFactory.builder().enable(JsonReadFeature.ALLOW_NON_NUMERIC_NUMBERS).build();

    private final Storage storage;

    /**
     * Creates a reader that resolves every input URI through {@code storage}.
     *
     * @param storage resolves each request URI to a readable file
     */
    public JsonPhysicalReader(Storage storage) {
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
                    "JSON cannot apply "
                            + request.requestedCapabilities()
                            + " while reading; read the whole file instead.");
        }
        Schema schema =
                request.expectedSchema()
                        .orElseThrow(
                                () ->
                                        new IllegalArgumentException(
                                                "JSON stores no types; the request for "
                                                        + request.uri()
                                                        + " needs an expected schema."));
        for (Field field : schema.fields()) {
            if (!JsonValues.supports(field.type())) {
                throw new IllegalArgumentException(
                        "JSON cannot hold column '"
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
            JsonParser parser = FACTORY.createParser(new SeekableInputStream(input));
            JsonBatchCursor cursor = new JsonBatchCursor(request.uri(), parser, schema);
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

    /** Adapts a {@link SeekableInput} to the {@link InputStream} that the JSON parser reads. */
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
