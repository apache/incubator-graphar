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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnRef;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.Projection;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.RecordBatches;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.WriteRequest;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Writes CSV chunks and reads them back, including the edge cases of CSV text. */
public class CsvPhysicalIoTest {
    private static final Schema ALL_TYPES =
            new Schema(
                    List.of(
                            field("b", ColumnType.Kind.BOOLEAN),
                            field("i8", ColumnType.Kind.INT8),
                            field("i16", ColumnType.Kind.INT16),
                            field("i32", ColumnType.Kind.INT32),
                            field("i64", ColumnType.Kind.INT64),
                            field("f32", ColumnType.Kind.FLOAT32),
                            field("f64", ColumnType.Kind.FLOAT64),
                            field("s", ColumnType.Kind.STRING),
                            field("d", ColumnType.Kind.DATE),
                            field("ts", ColumnType.Kind.TIMESTAMP_MILLIS)));

    private final LocalStorage storage = new LocalStorage();
    private Path directory;

    @Before
    public void createDirectory() throws IOException {
        directory = Files.createTempDirectory("graphar-io-csv");
    }

    @After
    public void deleteDirectory() throws IOException {
        try (var files = Files.walk(directory)) {
            for (Path path : files.sorted((a, b) -> b.compareTo(a)).toArray(Path[]::new)) {
                Files.delete(path);
            }
        }
    }

    @Test
    public void roundTripsEveryTypeNullsAndTextThatNeedsQuotes() throws IOException {
        List<List<?>> rows =
                List.of(
                        Arrays.asList(
                                true,
                                (byte) -8,
                                (short) 1600,
                                -32,
                                6_597_069_767_117L,
                                1.5f,
                                -2.25e-10,
                                "plain",
                                LocalDate.of(2010, 3, 12),
                                Instant.parse("2010-03-12T08:30:15.123Z")),
                        Arrays.asList(false, null, null, null, null, null, null, null, null, null),
                        Arrays.asList(
                                null,
                                (byte) 0,
                                (short) 0,
                                0,
                                0L,
                                0.0f,
                                0.0,
                                "",
                                LocalDate.of(1970, 1, 1),
                                Instant.EPOCH),
                        Arrays.asList(
                                true,
                                (byte) 1,
                                (short) 1,
                                1,
                                1L,
                                Float.NaN,
                                Double.POSITIVE_INFINITY,
                                "comma, \"quote\"\nand a second line",
                                LocalDate.of(2024, 2, 29),
                                Instant.parse("2024-02-29T23:59:59Z")));
        URI uri = directory.resolve("chunk0").toUri();

        write(uri, ALL_TYPES, rows, WriteMode.CREATE_NEW);

        assertEquals(rows, read(uri, ALL_TYPES));
    }

    @Test
    public void writesTheHeaderAndArrowStyleTimestamps() throws IOException {
        Schema schema =
                new Schema(
                        List.of(
                                field("_graphArVertexIndex", ColumnType.Kind.INT64),
                                field("ts", ColumnType.Kind.TIMESTAMP_MILLIS)));
        URI uri = directory.resolve("chunk0").toUri();

        write(
                uri,
                schema,
                List.of(List.of(0L, Instant.parse("2010-03-12T08:30:15.120Z"))),
                WriteMode.CREATE_NEW);

        assertEquals(
                "_graphArVertexIndex,ts\n0,2010-03-12 08:30:15.120\n",
                Files.readString(Path.of(uri), StandardCharsets.UTF_8));
    }

    @Test
    public void nullInTheOnlyColumnIsNotABlankLine() throws IOException {
        for (ColumnType.Kind kind :
                List.of(
                        ColumnType.Kind.BOOLEAN,
                        ColumnType.Kind.INT64,
                        ColumnType.Kind.FLOAT64,
                        ColumnType.Kind.DATE,
                        ColumnType.Kind.TIMESTAMP_MILLIS)) {
            Schema schema = new Schema(List.of(field("only", kind)));
            URI uri = directory.resolve(kind + ".csv").toUri();
            List<List<Object>> rows =
                    List.of(Collections.singletonList(null), Collections.singletonList(null));

            write(uri, schema, rows, WriteMode.CREATE_NEW);

            assertEquals("only\n\"\"\n\"\"\n", Files.readString(Path.of(uri)));
            assertEquals(rows, read(uri, schema));
        }
    }

    @Test
    public void nullStringInTheOnlyColumnIsRejected() throws IOException {
        Schema schema = new Schema(List.of(field("only", ColumnType.Kind.STRING)));
        URI uri = directory.resolve("only.csv").toUri();

        IllegalArgumentException error =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                write(
                                        uri,
                                        schema,
                                        List.of(Collections.singletonList(null)),
                                        WriteMode.CREATE_NEW));
        assertTrue(error.getMessage(), error.getMessage().contains("'only'"));

        write(uri, schema, List.of(List.of("a"), List.of("")), WriteMode.OVERWRITE);
        assertEquals(List.of(List.of("a"), List.of("")), read(uri, schema));
    }

    @Test
    public void blankLineOfAOneColumnFileIsANullRow() throws IOException {
        Schema schema = new Schema(List.of(field("only", ColumnType.Kind.INT64)));
        Path path = directory.resolve("arrow.csv");
        Files.writeString(path, "\"only\"\n1\n\n3\n");

        assertEquals(
                List.of(List.of(1L), Collections.singletonList(null), List.of(3L)),
                read(path.toUri(), schema));
    }

    @Test
    public void readsCrlfRecordsAndIsoTimestamps() throws IOException {
        Path file = directory.resolve("chunk0");
        Files.writeString(
                file, "id,ts\r\n1,2010-03-12T08:30:15Z\r\n2,\r\n", StandardCharsets.UTF_8);
        Schema schema =
                new Schema(
                        List.of(
                                field("id", ColumnType.Kind.INT64),
                                field("ts", ColumnType.Kind.TIMESTAMP_MILLIS)));

        assertEquals(
                List.of(
                        Arrays.asList(1L, Instant.parse("2010-03-12T08:30:15Z")),
                        Arrays.asList(2L, null)),
                read(file.toUri(), schema));
    }

    @Test
    public void typesAnUndeclaredColumnAsString() throws IOException {
        Path file = directory.resolve("chunk0");
        Files.writeString(file, "id,extra\n1,x\n", StandardCharsets.UTF_8);
        Schema expected = new Schema(List.of(field("id", ColumnType.Kind.INT64)));

        try (BatchCursor cursor =
                new CsvPhysicalReader(storage)
                        .read(ReadRequest.builder(file.toUri()).expectedSchema(expected).build())
                        .cursor()) {
            assertTrue(cursor.next());
            assertEquals(
                    new Schema(
                            List.of(
                                    field("id", ColumnType.Kind.INT64),
                                    field("extra", ColumnType.Kind.STRING))),
                    cursor.batch().schema());
        }
    }

    @Test
    public void rejectsWhatCsvCannotDo() throws IOException {
        Path file = directory.resolve("chunk0");
        Files.writeString(file, "id\n1\n", StandardCharsets.UTF_8);
        Schema schema = new Schema(List.of(field("id", ColumnType.Kind.INT64)));
        CsvPhysicalReader reader = new CsvPhysicalReader(storage);

        assertThrows(
                IllegalArgumentException.class,
                () -> reader.read(ReadRequest.builder(file.toUri()).build()));
        assertThrows(
                UnsupportedOperationException.class,
                () ->
                        reader.read(
                                ReadRequest.builder(file.toUri())
                                        .expectedSchema(schema)
                                        .projection(Projection.of(ColumnRef.of("id")))
                                        .build()));
        Schema list =
                new Schema(
                        List.of(
                                new Field(
                                        "l",
                                        ColumnType.listOf(ColumnType.of(ColumnType.Kind.INT64)),
                                        true)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        write(
                                directory.resolve("list").toUri(),
                                list,
                                List.of(),
                                WriteMode.CREATE_NEW));
        assertThrows(
                UnsupportedOperationException.class,
                () ->
                        write(
                                directory.resolve("append").toUri(),
                                schema,
                                List.of(),
                                WriteMode.APPEND));
    }

    @Test
    public void reportsMalformedText() throws IOException {
        Schema schema =
                new Schema(
                        List.of(
                                field("id", ColumnType.Kind.INT64),
                                field("s", ColumnType.Kind.STRING)));
        Path unclosed = directory.resolve("unclosed");
        Files.writeString(unclosed, "id,s\n1,\"open\n", StandardCharsets.UTF_8);
        Path ragged = directory.resolve("ragged");
        Files.writeString(ragged, "id,s\n1\n", StandardCharsets.UTF_8);
        Path notANumber = directory.resolve("nan");
        Files.writeString(notANumber, "id,s\nx,a\n", StandardCharsets.UTF_8);

        for (Path file : List.of(unclosed, ragged, notANumber)) {
            assertThrows(file.toString(), IOException.class, () -> read(file.toUri(), schema));
        }
    }

    private void write(URI uri, Schema schema, List<? extends List<?>> rows, WriteMode mode)
            throws IOException {
        RecordBatch batch = RecordBatches.ofRows(schema, rows);
        new CsvPhysicalWriter(storage).write(new WriteRequest(uri, schema, mode), single(batch));
    }

    private List<List<Object>> read(URI uri, Schema schema) throws IOException {
        List<List<Object>> rows = new ArrayList<>();
        try (BatchCursor cursor =
                new CsvPhysicalReader(storage)
                        .read(ReadRequest.builder(uri).expectedSchema(schema).build())
                        .cursor()) {
            while (cursor.next()) {
                RecordBatch batch = cursor.batch();
                for (int row = 0; row < batch.rowCount(); row++) {
                    List<Object> values = new ArrayList<>();
                    for (int column = 0; column < batch.columnCount(); column++) {
                        values.add(batch.column(column).getObject(row));
                    }
                    rows.add(values);
                }
            }
        }
        return rows;
    }

    private static BatchCursor single(RecordBatch batch) {
        return new BatchCursor() {
            private boolean consumed;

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
                return batch;
            }

            @Override
            public void close() {}
        };
    }

    private static Field field(String name, ColumnType.Kind kind) {
        return new Field(name, ColumnType.of(kind), true);
    }
}
