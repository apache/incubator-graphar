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

package org.apache.graphar.reader;

import static org.apache.graphar.reader.GraphReaderFixtureTest.FIXTURE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.Cardinality;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.ReadCapability;
import org.apache.graphar.io.ReadReport;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.ReadResult;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.RecordBatches;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class VertexKeyIndexTest {
    private static final int CHUNK_SIZE = 100;

    @Rule public final TemporaryFolder temp = new TemporaryFolder();

    @Test
    public void findsEveryPersonOfTheFixtureByPrimaryKey() throws Exception {
        CapturingPhysicalReader reader =
                new CapturingPhysicalReader(new ParquetPhysicalReader(new LocalStorage()));
        VertexReader persons =
                GraphReader.open(
                                FIXTURE.resolve("ldbc_sample.graph.yml").toUri(),
                                new LocalFileSystemStringGraphInfoLoader(),
                                new LocalStorage(),
                                reader)
                        .vertex("person");

        VertexKeyIndex index = VertexKeyIndex.build(persons);

        assertEquals("id", index.property());
        assertEquals(903, index.size());
        assertEquals(10, reader.requests.size());
        assertEquals(297, index.find(13194139533574L));
        assertEquals(VertexKeyIndex.NOT_FOUND, index.find(1));
        int found = 0;
        try (VertexCursor cursor = persons.scan(List.of("id"))) {
            while (cursor.next()) {
                long key = (Long) cursor.vertex().property("id");
                assertEquals(cursor.vertex().id(), index.find(key));
                found++;
            }
        }
        assertEquals(903, found);
    }

    @Test
    public void findsRandomAndCollidingLongKeys() throws Exception {
        Set<Object> keys = new HashSet<>(List.of(Long.MIN_VALUE, Long.MAX_VALUE, -1L, 0L));
        for (long high = 1; high < 500; high++) {
            keys.add(high << 32 | high);
        }
        Random random = new Random(7);
        while (keys.size() < 3_000) {
            keys.add(random.nextLong());
        }
        List<Object> column = new ArrayList<>(keys);

        VertexKeyIndex index = VertexKeyIndex.build(vertices(DataType.INT64, column));

        for (int vertex = 0; vertex < column.size(); vertex++) {
            assertEquals(vertex, index.find((Long) column.get(vertex)));
        }
        assertEquals(VertexKeyIndex.NOT_FOUND, index.find(500L << 32 | 500));
        assertThrows(IllegalStateException.class, () -> index.find("1"));
    }

    @Test(timeout = 20_000)
    public void keysWithEqualLongHashCodesStayFast() throws Exception {
        List<Object> column = new ArrayList<>();
        for (long key = 0; key < 200_000; key++) {
            column.add(key << 32 | key);
        }

        VertexKeyIndex index = VertexKeyIndex.build(vertices(DataType.INT64, column));

        for (int vertex = 0; vertex < column.size(); vertex++) {
            assertEquals(vertex, index.find((Long) column.get(vertex)));
        }
    }

    @Test
    public void findsInt32Keys() throws Exception {
        VertexKeyIndex index =
                VertexKeyIndex.build(
                        vertices(DataType.INT32, List.of(5, -7, Integer.MAX_VALUE)), "key");

        assertEquals(0, index.find(5));
        assertEquals(1, index.find(-7));
        assertEquals(2, index.find(Integer.MAX_VALUE));
        assertEquals(VertexKeyIndex.NOT_FOUND, index.find(5L + (1L << 32)));
    }

    @Test
    public void findsStringKeys() throws Exception {
        VertexKeyIndex index =
                VertexKeyIndex.build(vertices(DataType.STRING, List.of("", "Aa", "BB", "7")));

        assertEquals(0, index.find(""));
        assertEquals(1, index.find("Aa"));
        assertEquals(2, index.find("BB"));
        assertEquals(VertexKeyIndex.NOT_FOUND, index.find("aa"));
        assertThrows(IllegalStateException.class, () -> index.find(7));
    }

    @Test
    public void anEmptyVertexTypeHasNoKeys() throws Exception {
        VertexKeyIndex index = VertexKeyIndex.build(vertices(DataType.INT64, List.of()));

        assertEquals(0, index.size());
        assertEquals(VertexKeyIndex.NOT_FOUND, index.find(0));
    }

    @Test
    public void rejectsKeysThatDoNotNameOneVertex() throws Exception {
        List<Object> repeated = new ArrayList<>();
        for (long key = 0; key < 150; key++) {
            repeated.add(key);
        }
        repeated.add(3L);

        assertRejected("Vertices 3 and 150", vertices(DataType.INT64, repeated), "key");
        assertRejected(
                "Vertex 1 has no value",
                vertices(DataType.STRING, Arrays.asList("a", null)),
                "key");
    }

    @Test
    public void rejectsValuesOfAnotherTypeThanDeclared() throws Exception {
        assertRejected(
                "Vertex 0 has a Double for int64 key",
                open(
                        List.of(new Property("key", DataType.INT64, true, false)),
                        new ColumnReader(ColumnType.Kind.FLOAT64, List.of(1.2))),
                "key");
        assertRejected(
                "Vertex 0 has a Long for string key",
                open(
                        List.of(new Property("key", DataType.STRING, true, false)),
                        new ColumnReader(ColumnType.Kind.INT64, List.of(1L))),
                "key");
    }

    @Test
    public void rejectsPropertiesThatCannotBeKeys() throws Exception {
        assertRejected("of type double", vertices(DataType.DOUBLE, List.of(1.0)), "key");
        assertRejected(
                "cardinality list",
                open(
                        List.of(
                                new Property(
                                        "key", DataType.STRING, Cardinality.LIST, false, true)),
                        new ColumnReader(ColumnType.Kind.STRING, List.of())),
                "key");
        assertRejected("no property missing", vertices(DataType.INT64, List.of(1L)), "missing");
        for (int primaryKeys : new int[] {0, 2}) {
            List<Property> properties =
                    List.of(
                            new Property("a", DataType.INT64, primaryKeys == 2, false),
                            new Property("b", DataType.INT64, primaryKeys == 2, false));
            VertexReader vertices =
                    open(properties, new ColumnReader(ColumnType.Kind.INT64, List.of()));
            assertThrows(IllegalArgumentException.class, () -> VertexKeyIndex.build(vertices));
        }
    }

    private static void assertRejected(String message, VertexReader vertices, String property) {
        IllegalArgumentException error =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> VertexKeyIndex.build(vertices, property));
        assertTrue(error.getMessage(), error.getMessage().contains(message));
    }

    private VertexReader vertices(DataType type, List<?> column) throws IOException {
        return open(
                List.of(new Property("key", type, true, false)),
                new ColumnReader(kind(type), column));
    }

    private static ColumnType.Kind kind(DataType type) {
        if (type == DataType.STRING) {
            return ColumnType.Kind.STRING;
        }
        return type == DataType.INT32 ? ColumnType.Kind.INT32 : ColumnType.Kind.INT64;
    }

    private VertexReader open(List<Property> properties, ColumnReader reader) throws IOException {
        VertexInfo info =
                new VertexInfo(
                        "node",
                        CHUNK_SIZE,
                        List.of(new PropertyGroup(properties, FileType.PARQUET, "key/")),
                        URI.create("vertex/node/"),
                        "gar/v1");
        Path root = temp.newFolder().toPath();
        Path count = root.resolve("vertex/node/vertex_count");
        Files.createDirectories(count.getParent());
        Files.write(
                count,
                ByteBuffer.allocate(Long.BYTES)
                        .order(ByteOrder.LITTLE_ENDIAN)
                        .putLong(reader.column.size())
                        .array());
        GraphInfo graph =
                new GraphInfo(
                        "tiny",
                        Map.of(URI.create("node.vertex.yml"), info),
                        Map.of(),
                        root.toUri(),
                        "gar/v1");
        return new GraphReader(graph, root.toUri(), new LocalStorage(), reader).vertex("node");
    }

    /** Gives the values of one property as chunks of {@link #CHUNK_SIZE} vertices. */
    private static final class ColumnReader implements PhysicalReader {
        private final ColumnType.Kind kind;
        private final List<?> column;

        private ColumnReader(ColumnType.Kind kind, List<?> column) {
            this.kind = kind;
            this.column = column;
        }

        @Override
        public Set<ReadCapability> capabilities() {
            return Set.of();
        }

        @Override
        public ReadResult read(ReadRequest request) {
            String path = request.uri().getPath();
            int chunk = Integer.parseInt(path.substring(path.lastIndexOf("chunk") + 5));
            List<List<Object>> rows = new ArrayList<>();
            int end = Math.min(column.size(), (chunk + 1) * CHUNK_SIZE);
            for (int vertex = chunk * CHUNK_SIZE; vertex < end; vertex++) {
                rows.add(Arrays.asList((long) vertex, column.get(vertex)));
            }
            Schema schema =
                    new Schema(
                            List.of(
                                    new Field(
                                            VertexCursor.INDEX_COLUMN,
                                            ColumnType.of(ColumnType.Kind.INT64),
                                            false),
                                    new Field("key", ColumnType.of(kind), true)));
            return new ReadResult(
                    request,
                    new OneBatch(RecordBatches.ofRows(schema, rows)),
                    new ReadReport(Set.of(), Set.of()));
        }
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
