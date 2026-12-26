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

package org.apache.graphar.io.orc;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Iterator;
import java.util.List;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnRef;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.Filter;
import org.apache.graphar.io.Literal;
import org.apache.graphar.io.ObjectValueVector;
import org.apache.graphar.io.Projection;
import org.apache.graphar.io.ReadCapability;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.ReadResult;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.ValueVector;
import org.apache.graphar.io.VectorRecordBatch;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.WriteRequest;
import org.apache.graphar.storage.local.LocalStorage;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class OrcPhysicalIoTest {
    private static final ColumnType INT64 = ColumnType.of(ColumnType.Kind.INT64);
    private static final ColumnType STRING = ColumnType.of(ColumnType.Kind.STRING);

    @Rule public TemporaryFolder folder = new TemporaryFolder();

    private final LocalStorage storage = new LocalStorage();
    private final OrcPhysicalReader reader = new OrcPhysicalReader(storage);
    private final OrcPhysicalWriter writer = new OrcPhysicalWriter(storage);

    @Test
    public void everySupportedTypeRoundTripsWithNulls() throws IOException {
        Schema schema =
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
                                field("bytes", ColumnType.Kind.BINARY),
                                field("day", ColumnType.Kind.DATE),
                                field("ts", ColumnType.Kind.TIMESTAMP_MILLIS),
                                new Field("ids", ColumnType.listOf(INT64), true),
                                new Field("tags", ColumnType.listOf(STRING), true)));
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
                                "Привет, \"мир\"\n🌍",
                                ByteBuffer.wrap(new byte[] {0, 1, (byte) 0xff}),
                                LocalDate.of(1900, 1, 1),
                                Instant.parse("1969-12-31T23:59:59.999Z"),
                                Arrays.asList(1L, null, Long.MIN_VALUE),
                                List.of("a", "")),
                        Arrays.asList(
                                false,
                                (byte) 7,
                                (short) -3,
                                42,
                                -1L,
                                1.5f,
                                -0.25,
                                "",
                                ByteBuffer.wrap(new byte[0]),
                                LocalDate.of(2024, 2, 29),
                                Instant.parse("2024-02-29T12:34:56.789Z"),
                                Collections.emptyList(),
                                Arrays.asList(null, "b")),
                        Arrays.asList(
                                null, null, null, null, null, null, null, null, null, null, null,
                                null, null));
        URI uri = file("all.orc");

        writer.write(new WriteRequest(uri, schema, WriteMode.CREATE_NEW), cursor(schema, rows));

        ReadResult result = reader.read(ReadRequest.builder(uri).build());
        assertEquals(EnumSet.noneOf(ReadCapability.class), result.report().applied());
        List<List<Object>> read = rows(result);
        assertEquals(rows.size(), read.size());
        for (int row = 0; row < rows.size(); row++) {
            for (int column = 0; column < schema.fields().size(); column++) {
                Object expected = rows.get(row).get(column);
                Object actual = read.get(row).get(column);
                String where = schema.fields().get(column).name() + " row " + row;
                if (expected instanceof ByteBuffer) {
                    assertArrayEquals(
                            where, bytes((ByteBuffer) expected), bytes((ByteBuffer) actual));
                } else {
                    assertEquals(where, expected, actual);
                }
            }
        }
    }

    @Test
    public void timestampsAroundTheEpochRoundTrip() throws IOException {
        Field ts = field("ts", ColumnType.Kind.TIMESTAMP_MILLIS);
        Schema schema = new Schema(List.of(ts));
        List<List<Object>> rows = new ArrayList<>();
        for (long millis : new long[] {-2001, -1001, -1000, -999, -1, 0, 1, 999, 1000, 1001}) {
            rows.add(List.of(Instant.ofEpochMilli(millis)));
        }
        URI uri = file("epoch.orc");

        writer.write(new WriteRequest(uri, schema, WriteMode.CREATE_NEW), cursor(schema, rows));

        assertEquals(rows, rows(reader.read(ReadRequest.builder(uri).build())));
    }

    @Test
    public void timestampFractionIsNegativeOnlyInTheSecondBeforeTheEpoch() {
        Field ts = field("ts", ColumnType.Kind.TIMESTAMP_MILLIS);
        long[][] cases = {
            {-2001, 999_000_000}, {-1001, 999_000_000}, {-1000, 0}, {-999, -999_000_000},
            {-1, -1_000_000}, {0, 0}, {1, 1_000_000}, {1001, 1_000_000}
        };
        TimestampColumnVector vector = new TimestampColumnVector(cases.length);
        for (int row = 0; row < cases.length; row++) {
            OrcTypes.write(vector, ts, row, Instant.ofEpochMilli(cases[row][0]));
            assertEquals("millis " + cases[row][0], cases[row][0], vector.time[row]);
            assertEquals("millis " + cases[row][0], cases[row][1], vector.nanos[row]);
        }
    }

    @Test
    public void readSchemaKeepsWriteTypesAndMarksEveryFieldNullable() throws IOException {
        Schema schema =
                new Schema(
                        List.of(
                                new Field("id", INT64, false),
                                new Field("tags", ColumnType.listOf(STRING), false)));
        URI uri = file("schema.orc");
        writer.write(
                new WriteRequest(uri, schema, WriteMode.CREATE_NEW),
                cursor(schema, List.of(Arrays.asList(1L, List.of("x")))));

        try (BatchCursor cursor = reader.read(ReadRequest.builder(uri).build()).cursor()) {
            assertTrue(cursor.next());
            assertEquals(
                    List.of(
                            new Field("id", INT64, true),
                            new Field("tags", ColumnType.listOf(STRING), true)),
                    cursor.batch().schema().fields());
        }
    }

    @Test
    public void rowRangeSeeksAcrossRowGroupsAndKeepsRowsExact() throws IOException {
        URI uri = writeNumbered("many.orc", 25_000);

        ReadResult result =
                reader.read(
                        ReadRequest.builder(uri).rowRange(new RowRange(12_345, 20_001)).build());

        assertEquals(EnumSet.of(ReadCapability.ROW_RANGE), result.report().applied());
        assertEquals(numbered(12_345, 20_001), rows(result));
    }

    @Test
    public void projectionLimitAndRangeCombine() throws IOException {
        URI uri = writeNumbered("combined.orc", 25_000);

        ReadResult result =
                reader.read(
                        ReadRequest.builder(uri)
                                .projection(Projection.of(ColumnRef.of("name"), ColumnRef.of("id")))
                                .rowRange(new RowRange(9_998, 24_000))
                                .limit(5)
                                .build());

        assertEquals(
                EnumSet.of(
                        ReadCapability.PROJECTION, ReadCapability.ROW_RANGE, ReadCapability.LIMIT),
                result.report().applied());
        List<List<Object>> expected = new ArrayList<>();
        for (long id = 9_998; id < 10_003; id++) {
            expected.add(Arrays.asList("n" + id, id));
        }
        assertEquals(expected, rows(result));
    }

    @Test
    public void rangePastTheEndIsClampedAndZeroLimitReadsNothing() throws IOException {
        URI uri = writeNumbered("small.orc", 10);

        assertEquals(
                numbered(8, 10),
                rows(reader.read(ReadRequest.builder(uri).rowRange(new RowRange(8, 50)).build())));
        assertEquals(
                Collections.emptyList(),
                rows(reader.read(ReadRequest.builder(uri).rowRange(new RowRange(30, 50)).build())));
        assertEquals(
                Collections.emptyList(),
                rows(reader.read(ReadRequest.builder(uri).limit(0).build())));
    }

    @Test
    public void emptyChunkRoundTrips() throws IOException {
        Schema schema = numberedSchema();
        URI uri = file("empty.orc");

        writer.write(
                new WriteRequest(uri, schema, WriteMode.CREATE_NEW),
                cursor(schema, Collections.emptyList()));

        assertEquals(Collections.emptyList(), rows(reader.read(ReadRequest.builder(uri).build())));
    }

    @Test
    public void writeModesCreateOverwriteAndRejectAppend() throws IOException {
        Schema schema = numberedSchema();
        URI uri = writeNumbered("modes.orc", 3);

        assertThrows(
                IOException.class,
                () ->
                        writer.write(
                                new WriteRequest(uri, schema, WriteMode.CREATE_NEW),
                                cursor(schema, numbered(0, 1))));
        assertEquals(numbered(0, 3), rows(reader.read(ReadRequest.builder(uri).build())));

        writer.write(
                new WriteRequest(uri, schema, WriteMode.OVERWRITE), cursor(schema, numbered(5, 7)));
        assertEquals(numbered(5, 7), rows(reader.read(ReadRequest.builder(uri).build())));

        assertThrows(
                UnsupportedOperationException.class,
                () ->
                        writer.write(
                                new WriteRequest(uri, schema, WriteMode.APPEND),
                                cursor(schema, numbered(0, 1))));
    }

    @Test
    public void filtersAndUnknownColumnsAreRejected() throws IOException {
        URI uri = writeNumbered("reject.orc", 3);
        Filter filter = Filter.equal(ColumnRef.of("id"), Literal.of(1L));

        assertThrows(
                UnsupportedOperationException.class,
                () -> reader.read(ReadRequest.builder(uri).filters(List.of(filter)).build()));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        reader.read(
                                ReadRequest.builder(uri)
                                        .projection(Projection.of(ColumnRef.of("missing")))
                                        .build()));
    }

    @Test
    public void typesOrcCannotHoldAreRejectedBeforeAnyFileIsCreated() {
        URI uri = file("unsigned.orc");
        Schema schema = new Schema(List.of(field("u", ColumnType.Kind.UINT32)));

        IllegalArgumentException error =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                writer.write(
                                        new WriteRequest(uri, schema, WriteMode.CREATE_NEW),
                                        cursor(schema, Collections.emptyList())));
        assertTrue(error.getMessage(), error.getMessage().contains("'u'"));
        assertFalse(Files.exists(Path.of(uri)));
    }

    @Test
    public void badValuesFailTheWriteAndLeaveNoReadableChunk() throws IOException {
        Schema schema = new Schema(List.of(new Field("id", INT64, false)));
        Schema loose = new Schema(List.of(new Field("id", INT64, true)));
        URI uri = file("bad.orc");

        IllegalArgumentException error =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                writer.write(
                                        new WriteRequest(uri, schema, WriteMode.CREATE_NEW),
                                        cursor(loose, List.of(Arrays.asList((Object) null)))));
        assertTrue(error.getMessage(), error.getMessage().contains("schema"));

        URI wrongType = file("wrong-type.orc");
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        writer.write(
                                new WriteRequest(wrongType, loose, WriteMode.CREATE_NEW),
                                new BatchCursor() {
                                    private boolean done;

                                    @Override
                                    public boolean next() {
                                        boolean has = !done;
                                        done = true;
                                        return has;
                                    }

                                    @Override
                                    public RecordBatch batch() {
                                        return new VectorRecordBatch(
                                                loose, List.of(new WrongType()), 1);
                                    }

                                    @Override
                                    public void close() {}
                                }));
        assertThrows(
                Exception.class, () -> rows(reader.read(ReadRequest.builder(wrongType).build())));
    }

    private static final class WrongType implements ValueVector {
        @Override
        public Field field() {
            return new Field("id", INT64, true);
        }

        @Override
        public int valueCount() {
            return 1;
        }

        @Override
        public boolean isNull(int index) {
            return false;
        }

        @Override
        public Object getObject(int index) {
            return "not a number";
        }
    }

    private URI writeNumbered(String name, int rows) throws IOException {
        URI uri = file(name);
        writer.write(
                new WriteRequest(uri, numberedSchema(), WriteMode.CREATE_NEW),
                cursor(numberedSchema(), numbered(0, rows)));
        return uri;
    }

    private static Schema numberedSchema() {
        return new Schema(List.of(new Field("id", INT64, false), new Field("name", STRING, true)));
    }

    private static List<List<Object>> numbered(long from, long to) {
        List<List<Object>> rows = new ArrayList<>();
        for (long id = from; id < to; id++) {
            rows.add(Arrays.asList(id, "n" + id));
        }
        return rows;
    }

    private URI file(String name) {
        return folder.getRoot().toPath().resolve(name).toUri();
    }

    private static Field field(String name, ColumnType.Kind kind) {
        return new Field(name, ColumnType.of(kind), true);
    }

    private static byte[] bytes(ByteBuffer buffer) {
        ByteBuffer copy = buffer.duplicate();
        byte[] bytes = new byte[copy.remaining()];
        copy.get(bytes);
        return bytes;
    }

    private static List<List<Object>> rows(ReadResult result) throws IOException {
        List<List<Object>> rows = new ArrayList<>();
        try (BatchCursor cursor = result.cursor()) {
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

    private static BatchCursor cursor(Schema schema, List<List<Object>> rows) {
        List<RecordBatch> batches = new ArrayList<>();
        for (int from = 0; from < rows.size(); from += 1000) {
            List<List<Object>> slice = rows.subList(from, Math.min(rows.size(), from + 1000));
            List<ValueVector> vectors = new ArrayList<>();
            for (int column = 0; column < schema.fields().size(); column++) {
                List<Object> values = new ArrayList<>();
                for (List<Object> row : slice) {
                    values.add(row.get(column));
                }
                vectors.add(new ObjectValueVector(schema.fields().get(column), values));
            }
            batches.add(new VectorRecordBatch(schema, vectors, slice.size()));
        }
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
