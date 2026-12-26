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
import java.util.Iterator;
import java.util.List;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnRef;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.ObjectValueVector;
import org.apache.graphar.io.Projection;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.ValueVector;
import org.apache.graphar.io.VectorRecordBatch;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.WriteRequest;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class JsonPhysicalIoTest {
    private static final ColumnType INT64 = ColumnType.of(ColumnType.Kind.INT64);
    private static final ColumnType STRING = ColumnType.of(ColumnType.Kind.STRING);

    @Rule public TemporaryFolder folder = new TemporaryFolder();

    private final LocalStorage storage = new LocalStorage();
    private final JsonPhysicalReader reader = new JsonPhysicalReader(storage);
    private final JsonPhysicalWriter writer = new JsonPhysicalWriter(storage);

    private static final Schema ALL =
            new Schema(
                    List.of(
                            field("bool", ColumnType.Kind.BOOLEAN),
                            field("i8", ColumnType.Kind.INT8),
                            field("i16", ColumnType.Kind.INT16),
                            field("i32", ColumnType.Kind.INT32),
                            field("i64", ColumnType.Kind.INT64),
                            field("f32", ColumnType.Kind.FLOAT32),
                            field("f64", ColumnType.Kind.FLOAT64),
                            field("text", ColumnType.Kind.STRING),
                            field("day", ColumnType.Kind.DATE),
                            field("ts", ColumnType.Kind.TIMESTAMP_MILLIS),
                            new Field("ids", ColumnType.listOf(INT64), true),
                            new Field("tags", ColumnType.listOf(STRING), true)));

    @Test
    public void everySupportedTypeRoundTripsWithNulls() throws IOException {
        List<List<Object>> rows =
                List.of(
                        Arrays.asList(
                                true,
                                Byte.MIN_VALUE,
                                Short.MAX_VALUE,
                                Integer.MIN_VALUE,
                                Long.MAX_VALUE,
                                Float.NaN,
                                Double.NEGATIVE_INFINITY,
                                "Привет, \"мир\"\n\t\\ 🌍",
                                LocalDate.of(1, 1, 1),
                                Instant.parse("1969-12-31T23:59:59.999Z"),
                                Arrays.asList(1L, null, Long.MIN_VALUE),
                                List.of("a", "")),
                        Arrays.asList(
                                false,
                                (byte) 7,
                                (short) -3,
                                42,
                                -1L,
                                0.1f,
                                Double.MIN_VALUE,
                                "",
                                LocalDate.of(2024, 2, 29),
                                Instant.parse("2024-02-29T12:34:56.789Z"),
                                Collections.emptyList(),
                                Arrays.asList(null, "b")),
                        Arrays.asList(
                                null,
                                null,
                                null,
                                null,
                                null,
                                Float.POSITIVE_INFINITY,
                                -0.0,
                                null,
                                null,
                                null,
                                null,
                                null));
        URI uri = file("all.json");

        writer.write(new WriteRequest(uri, ALL, WriteMode.CREATE_NEW), cursor(ALL, rows));

        assertEquals(rows, read(uri, ALL));
    }

    @Test
    public void writesOneObjectPerLineWithEveryKeyInSchemaOrder() throws IOException {
        Schema schema =
                new Schema(
                        List.of(
                                new Field("_graphArVertexIndex", INT64, false),
                                field("ts", ColumnType.Kind.TIMESTAMP_MILLIS),
                                field("f64", ColumnType.Kind.FLOAT64),
                                field("text", ColumnType.Kind.STRING)));
        URI uri = file("text.json");

        writer.write(
                new WriteRequest(uri, schema, WriteMode.CREATE_NEW),
                cursor(
                        schema,
                        List.of(
                                Arrays.asList(
                                        0L, Instant.parse("2010-03-12T08:30:15.120Z"), 1.5, "é"),
                                Arrays.asList(1L, null, Double.NaN, null))));

        assertEquals(
                "{\"_graphArVertexIndex\":0,\"ts\":\"2010-03-12T08:30:15.120Z\",\"f64\":1.5,"
                        + "\"text\":\"é\"}\n"
                        + "{\"_graphArVertexIndex\":1,\"ts\":null,\"f64\":\"NaN\",\"text\":null}\n",
                Files.readString(Path.of(uri), StandardCharsets.UTF_8));
    }

    @Test
    public void readsWhatSparkWrites() throws IOException {
        Schema schema =
                new Schema(
                        List.of(
                                new Field("id", INT64, false),
                                field("f32", ColumnType.Kind.FLOAT32),
                                field("f64", ColumnType.Kind.FLOAT64),
                                field("ts", ColumnType.Kind.TIMESTAMP_MILLIS),
                                field("day", ColumnType.Kind.DATE)));
        URI uri =
                text(
                        "spark.json",
                        "{\"ts\":\"2010-07-30T15:19:53.298+0000\",\"id\":1,\"f64\":\"Infinity\"}\n"
                                + "{\"id\":2,\"f32\":\"NaN\",\"f64\":NaN,\"ts\":\"2010-07-30T17:19:53.298+02:00\"}\r\n"
                                + "\n"
                                + "{\"id\":3,\"f32\":1,\"f64\":-1e-3,\"ts\":\"2010-07-30 15:19:53.298123\",\"day\":\"2010-07-30\"}");

        assertEquals(
                List.of(
                        Arrays.asList(
                                1L,
                                null,
                                Double.POSITIVE_INFINITY,
                                Instant.parse("2010-07-30T15:19:53.298Z"),
                                null),
                        Arrays.asList(
                                2L,
                                Float.NaN,
                                Double.NaN,
                                Instant.parse("2010-07-30T15:19:53.298Z"),
                                null),
                        Arrays.asList(
                                3L,
                                1.0f,
                                -0.001,
                                Instant.parse("2010-07-30T15:19:53.298Z"),
                                LocalDate.of(2010, 7, 30))),
                read(uri, schema));
    }

    @Test
    public void emptyChunkRoundTrips() throws IOException {
        URI uri = file("empty.json");

        writer.write(new WriteRequest(uri, ALL, WriteMode.CREATE_NEW), cursor(ALL, List.of()));

        assertEquals("", Files.readString(Path.of(uri)));
        assertEquals(Collections.emptyList(), read(uri, ALL));
    }

    @Test
    public void malformedRowsFailWithFileAndLine() throws IOException {
        Schema schema =
                new Schema(
                        List.of(new Field("id", INT64, false), field("i8", ColumnType.Kind.INT8)));
        String[][] cases = {
            {"{\"id\":1}\n{\"id\":2,\"other\":3}\n", "line 2", "'other' is not in the schema"},
            {"{\"id\":1,\"id\":2}\n", "line 1", "appears twice"},
            {"{\"i8\":1}\n", "line 1", "'id' is missing or null"},
            {"{\"id\":null}\n", "line 1", "'id' is missing or null"},
            {"{\"id\":\"1\"}\n", "line 1", "string is not an integer"},
            {"{\"id\":1.5}\n", "line 1", "number is not an integer"},
            {"{\"id\":1,\"i8\":128}\n", "line 1", "128 does not fit"},
            {"{\"id\":99999999999999999999}\n", "line 1", "does not fit"},
            {"[{\"id\":1}]\n", "line 1", "expected a JSON object"},
            {"{\"id\":1\n", "", "malformed JSON"},
        };
        for (String[] item : cases) {
            URI uri = text("bad.json", item[0]);
            IOException error = assertThrows(item[0], IOException.class, () -> read(uri, schema));
            assertTrue(error.getMessage(), error.getMessage().contains(uri.toString()));
            assertTrue(error.getMessage(), error.getMessage().contains(item[1]));
            assertTrue(error.getMessage(), error.getMessage().contains(item[2]));
        }
    }

    @Test
    public void requestsJsonCannotServeAreRejected() throws IOException {
        URI uri = text("ok.json", "{\"id\":1}\n");
        Schema schema = new Schema(List.of(new Field("id", INT64, false)));

        assertThrows(
                IllegalArgumentException.class,
                () -> reader.read(ReadRequest.builder(uri).build()));
        assertThrows(
                UnsupportedOperationException.class,
                () ->
                        reader.read(
                                ReadRequest.builder(uri)
                                        .expectedSchema(schema)
                                        .projection(Projection.of(ColumnRef.of("id")))
                                        .build()));
        assertThrows(
                UnsupportedOperationException.class,
                () ->
                        reader.read(
                                ReadRequest.builder(uri).expectedSchema(schema).limit(1).build()));
        Schema binary = new Schema(List.of(field("b", ColumnType.Kind.BINARY)));
        assertThrows(
                IllegalArgumentException.class,
                () -> reader.read(ReadRequest.builder(uri).expectedSchema(binary).build()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        writer.write(
                                new WriteRequest(file("binary.json"), binary, WriteMode.CREATE_NEW),
                                cursor(binary, List.of())));
        assertThrows(
                UnsupportedOperationException.class,
                () ->
                        writer.write(
                                new WriteRequest(uri, schema, WriteMode.APPEND),
                                cursor(schema, List.of(List.of(2L)))));
    }

    @Test
    public void writeModesAndBadValues() throws IOException {
        Schema schema = new Schema(List.of(new Field("id", INT64, false)));
        Schema loose = new Schema(List.of(new Field("id", INT64, true)));
        URI uri = file("modes.json");
        writer.write(
                new WriteRequest(uri, schema, WriteMode.CREATE_NEW),
                cursor(schema, List.of(List.of(1L))));

        assertThrows(
                IOException.class,
                () ->
                        writer.write(
                                new WriteRequest(uri, schema, WriteMode.CREATE_NEW),
                                cursor(schema, List.of(List.of(2L)))));
        writer.write(
                new WriteRequest(uri, schema, WriteMode.OVERWRITE),
                cursor(schema, List.of(List.of(3L))));
        assertEquals(List.of(List.of(3L)), read(uri, schema));

        IllegalArgumentException mismatch =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                writer.write(
                                        new WriteRequest(
                                                file("mismatch.json"),
                                                schema,
                                                WriteMode.CREATE_NEW),
                                        cursor(loose, List.of(List.of(1L)))));
        assertTrue(mismatch.getMessage(), mismatch.getMessage().contains("schema"));
        IllegalArgumentException nulls =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                writer.write(
                                        new WriteRequest(
                                                file("nulls.json"), schema, WriteMode.CREATE_NEW),
                                        cursorOf(
                                                schema,
                                                new FixedVector(schema.fields().get(0), null))));
        assertTrue(nulls.getMessage(), nulls.getMessage().contains("'id'"));
        IllegalArgumentException wrong =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                writer.write(
                                        new WriteRequest(
                                                file("wrong.json"), loose, WriteMode.CREATE_NEW),
                                        cursorOf(
                                                loose,
                                                new FixedVector(loose.fields().get(0), "x"))));
        assertTrue(wrong.getMessage(), wrong.getMessage().contains("'id'"));
    }

    private static final class FixedVector implements ValueVector {
        private final Field field;
        private final Object value;

        FixedVector(Field field, Object value) {
            this.field = field;
            this.value = value;
        }

        @Override
        public Field field() {
            return field;
        }

        @Override
        public int valueCount() {
            return 1;
        }

        @Override
        public boolean isNull(int index) {
            return value == null;
        }

        @Override
        public Object getObject(int index) {
            return value;
        }
    }

    private List<List<Object>> read(URI uri, Schema schema) throws IOException {
        List<List<Object>> rows = new ArrayList<>();
        try (BatchCursor cursor =
                reader.read(ReadRequest.builder(uri).expectedSchema(schema).build()).cursor()) {
            while (cursor.next()) {
                RecordBatch batch = cursor.batch();
                assertEquals(schema, batch.schema());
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

    private URI file(String name) {
        return folder.getRoot().toPath().resolve(name).toUri();
    }

    private URI text(String name, String content) throws IOException {
        Path path = folder.getRoot().toPath().resolve(name);
        Files.writeString(path, content, StandardCharsets.UTF_8);
        return path.toUri();
    }

    private static Field field(String name, ColumnType.Kind kind) {
        return new Field(name, ColumnType.of(kind), true);
    }

    private static BatchCursor cursorOf(Schema schema, ValueVector vector) {
        return batches(List.of(new VectorRecordBatch(schema, List.of(vector), 1)));
    }

    private static BatchCursor cursor(Schema schema, List<List<Object>> rows) {
        List<ValueVector> vectors = new ArrayList<>();
        for (int column = 0; column < schema.fields().size(); column++) {
            List<Object> values = new ArrayList<>();
            for (List<Object> row : rows) {
                values.add(row.get(column));
            }
            vectors.add(new ObjectValueVector(schema.fields().get(column), values));
        }
        return batches(List.of(new VectorRecordBatch(schema, vectors, rows.size())));
    }

    private static BatchCursor batches(List<RecordBatch> batches) {
        Iterator<RecordBatch> iterator = batches.iterator();
        return new BatchCursor() {
            private RecordBatch current;

            @Override
            public boolean next() {
                current = iterator.hasNext() ? iterator.next() : null;
                return current != null;
            }

            @Override
            public RecordBatch batch() {
                return current;
            }

            @Override
            public void close() {}
        };
    }
}
