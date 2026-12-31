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

package org.apache.graphar.io.parquet;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.function.IntFunction;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.BooleanVector;
import org.apache.graphar.io.ColumnRef;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.DoubleVector;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.FloatVector;
import org.apache.graphar.io.IntVector;
import org.apache.graphar.io.LongVector;
import org.apache.graphar.io.Projection;
import org.apache.graphar.io.ReadCapability;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.ReadResult;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.RecordBatches;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.ValueVector;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.WriteRequest;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Verifies that a column decoded on its own holds the written values and nulls. A projection with
 * the LIST column takes the same columns through Parquet records, so both ways are compared.
 */
public class ParquetFlatColumnTest {
    private static final int ROW_COUNT = 45_000;
    private static final Schema SCHEMA =
            new Schema(
                    List.of(
                            field("required", ColumnType.Kind.INT64, false),
                            field("boolean", ColumnType.Kind.BOOLEAN, true),
                            field("int8", ColumnType.Kind.INT8, true),
                            field("int16", ColumnType.Kind.INT16, true),
                            field("int32", ColumnType.Kind.INT32, true),
                            field("int64", ColumnType.Kind.INT64, true),
                            field("float", ColumnType.Kind.FLOAT32, true),
                            field("double", ColumnType.Kind.FLOAT64, true),
                            field("string", ColumnType.Kind.STRING, true),
                            field("binary", ColumnType.Kind.BINARY, true),
                            field("date", ColumnType.Kind.DATE, true),
                            field("timestamp", ColumnType.Kind.TIMESTAMP_MILLIS, true),
                            new Field(
                                    "list",
                                    ColumnType.listOf(ColumnType.of(ColumnType.Kind.INT64)),
                                    true)));
    private static final int FLAT_COLUMNS = SCHEMA.fields().size() - 1;
    private static final LocalStorage STORAGE = new LocalStorage();

    private static Path directory;
    private static URI indexed;
    private static URI plain;
    private static List<List<Object>> written;

    @BeforeClass
    public static void writeFiles() throws Exception {
        directory = Files.createTempDirectory("graphar-flat-columns-");
        Path file = directory.resolve("indexed.parquet");
        indexed = file.toUri();
        written = new ArrayList<>();
        for (int row = 0; row < ROW_COUNT; row++) {
            written.add(row(row));
        }
        new ParquetPhysicalWriter(STORAGE)
                .write(
                        new WriteRequest(indexed, SCHEMA, WriteMode.CREATE_NEW),
                        new OneBatch(RecordBatches.ofRows(SCHEMA, written)));
        Path withoutIndex = directory.resolve("plain.parquet");
        Files.write(
                withoutIndex,
                ParquetPhysicalReaderWithoutOffsetIndexTest.withoutPageIndexes(
                        Files.readAllBytes(file)));
        plain = withoutIndex.toUri();
    }

    @AfterClass
    public static void deleteFiles() throws Exception {
        Files.deleteIfExists(directory.resolve("indexed.parquet"));
        Files.deleteIfExists(directory.resolve("plain.parquet"));
        Files.deleteIfExists(directory);
    }

    @Test
    public void readsEveryTypeWithNulls() throws Exception {
        assertRows(0, ROW_COUNT, read(indexed, null, FLAT_COLUMNS));
        assertRows(0, ROW_COUNT, read(indexed, null, FLAT_COLUMNS + 1));
    }

    @Test
    public void readsRangesThroughTheOffsetIndex() throws Exception {
        for (RowRange range : ranges()) {
            ReadResult result = read(indexed, range, FLAT_COLUMNS);
            assertTrue(result.report().applied().contains(ReadCapability.ROW_RANGE));
            assertRows(range.startInclusive(), range.endExclusive(), result);
            assertRows(
                    range.startInclusive(),
                    range.endExclusive(),
                    read(indexed, range, FLAT_COLUMNS + 1));
        }
    }

    @Test
    public void slicesRangesWithoutAnOffsetIndex() throws Exception {
        for (RowRange range : ranges()) {
            ReadResult result = read(plain, range, FLAT_COLUMNS);
            assertTrue(result.report().declined().contains(ReadCapability.ROW_RANGE));
            assertRows(range.startInclusive(), range.endExclusive(), result);
        }
    }

    @Test
    public void returnsColumnsInProjectionOrder() throws Exception {
        ReadRequest request =
                ReadRequest.builder(indexed)
                        .projection(Projection.of(ColumnRef.of("string"), ColumnRef.of("int64")))
                        .limit(1_500)
                        .build();
        int row = 0;
        try (BatchCursor cursor = new ParquetPhysicalReader(STORAGE).read(request).cursor()) {
            while (cursor.next()) {
                RecordBatch batch = cursor.batch();
                for (int index = 0; index < batch.rowCount(); index++, row++) {
                    assertEquals(written.get(row).get(8), batch.column(0).getObject(index));
                    assertEquals(written.get(row).get(5), batch.column(1).getObject(index));
                }
            }
        }
        assertEquals(1_500, row);
    }

    @Test
    public void returnsTypedVectors() throws Exception {
        try (BatchCursor cursor = read(indexed, null, FLAT_COLUMNS).cursor()) {
            assertTrue(cursor.next());
            RecordBatch batch = cursor.batch();
            LongVector required = (LongVector) batch.column(0);
            BooleanVector booleans = (BooleanVector) batch.column(1);
            IntVector ints = (IntVector) batch.column(4);
            LongVector longs = (LongVector) batch.column(5);
            FloatVector floats = (FloatVector) batch.column(6);
            DoubleVector doubles = (DoubleVector) batch.column(7);
            for (int index : new int[] {-1, batch.rowCount()}) {
                assertThrows(IndexOutOfBoundsException.class, () -> required.isNull(index));
                assertThrows(IndexOutOfBoundsException.class, () -> longs.isNull(index));
            }
            for (int row = 0; row < batch.rowCount(); row++) {
                assertEquals(written.get(row).get(0), required.get(row));
                assertValue(row, 1, booleans, booleans::get);
                assertValue(row, 4, ints, ints::get);
                assertValue(row, 5, longs, longs::get);
                assertValue(row, 6, floats, floats::get);
                assertValue(row, 7, doubles, doubles::get);
            }
        }
    }

    private static void assertValue(
            int row, int column, ValueVector vector, IntFunction<Object> value) {
        Object expected = written.get(row).get(column);
        assertEquals(expected == null, vector.isNull(row));
        if (expected == null) {
            assertThrows(IllegalStateException.class, () -> value.apply(row));
        } else {
            assertEquals(expected, value.apply(row));
        }
    }

    private static List<RowRange> ranges() {
        return List.of(
                new RowRange(0, 1),
                new RowRange(5, 6),
                new RowRange(1_023, 1_025),
                new RowRange(19_990, 20_010),
                new RowRange(20_001, 41_234),
                new RowRange(ROW_COUNT - 1, ROW_COUNT));
    }

    private static List<Object> row(int row) {
        List<Object> values = new ArrayList<>();
        values.add((long) row * row);
        values.add(row % 2 == 0);
        values.add((byte) row);
        values.add((short) row);
        values.add(row * 7);
        values.add(row * -5_000_000_000L);
        values.add(row / 3f);
        values.add(row / 7d);
        values.add("value " + row % 100);
        values.add(ByteBuffer.wrap(new byte[] {(byte) row, 1}).asReadOnlyBuffer());
        values.add(LocalDate.ofEpochDay(row - 20_000));
        values.add(Instant.ofEpochMilli(row * 1_001L - 9_000_000));
        values.add(List.of((long) row));
        if (row >= 30_000 && row < 32_000) {
            for (int column = 1; column < values.size(); column++) {
                values.set(column, null);
            }
        } else if (row % 13 != 0) {
            values.set(row % 13, null);
        }
        return values;
    }

    private static ReadResult read(URI uri, RowRange range, int columns) throws Exception {
        List<ColumnRef> projection = new ArrayList<>();
        for (Field field : SCHEMA.fields().subList(0, columns)) {
            projection.add(ColumnRef.of(field.name()));
        }
        ReadRequest.Builder request =
                ReadRequest.builder(uri).projection(Projection.of(projection));
        if (range != null) {
            request.rowRange(range);
        }
        return new ParquetPhysicalReader(STORAGE).read(request.build());
    }

    private static void assertRows(long begin, long end, ReadResult result) throws Exception {
        long row = begin;
        try (BatchCursor cursor = result.cursor()) {
            while (cursor.next()) {
                RecordBatch batch = cursor.batch();
                for (int index = 0; index < batch.rowCount(); index++, row++) {
                    List<Object> expected = written.get((int) row);
                    for (int column = 0; column < batch.columnCount(); column++) {
                        ValueVector vector = batch.column(column);
                        assertEquals(expected.get(column), vector.getObject(index));
                        assertEquals(expected.get(column) == null, vector.isNull(index));
                    }
                }
            }
        }
        assertEquals(end, row);
    }

    private static Field field(String name, ColumnType.Kind kind, boolean nullable) {
        return new Field(name, ColumnType.of(kind), nullable);
    }

    private static final class OneBatch implements BatchCursor {
        private final RecordBatch batch;
        private boolean advanced;

        private OneBatch(RecordBatch batch) {
            this.batch = batch;
        }

        @Override
        public boolean next() {
            boolean first = !advanced;
            advanced = true;
            return first;
        }

        @Override
        public RecordBatch batch() {
            return batch;
        }

        @Override
        public void close() {}
    }
}
