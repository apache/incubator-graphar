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
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnRef;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Test;

/**
 * Reads the JSON copy of {@code testing/ldbc_sample}, written by Spark, and compares it with the
 * Parquet copy. The JSON copy keeps all vertex properties in one group and orders edges of one
 * source differently, so vertices are joined by index and the edges of a partition are compared as
 * sorted rows.
 */
public class JsonPhysicalReaderFixtureTest {
    private static final Path LDBC = Path.of("..", "..", "testing", "ldbc_sample");
    private static final ColumnType INT64 = ColumnType.of(ColumnType.Kind.INT64);
    private static final ColumnType STRING = ColumnType.of(ColumnType.Kind.STRING);

    private final LocalStorage storage = new LocalStorage();
    private final PhysicalReader json = new JsonPhysicalReader(storage);
    private final PhysicalReader parquet = new ParquetPhysicalReader(storage);

    @Test
    public void vertexChunksMatchParquet() throws IOException {
        Schema jsonSchema =
                new Schema(
                        List.of(
                                new Field("_graphArVertexIndex", INT64, false),
                                new Field("id", INT64, false),
                                new Field("firstName", STRING, true),
                                new Field("lastName", STRING, true),
                                new Field("gender", STRING, true)));
        Schema ids =
                new Schema(
                        List.of(
                                new Field("_graphArVertexIndex", INT64, false),
                                new Field("id", INT64, false)));
        Schema names =
                new Schema(
                        List.of(
                                new Field("_graphArVertexIndex", INT64, false),
                                new Field("firstName", STRING, true),
                                new Field("lastName", STRING, true),
                                new Field("gender", STRING, true)));
        int total = 0;
        for (int chunk = 0; chunk < 10; chunk++) {
            List<List<Object>> actual =
                    rows(
                            json,
                            json("vertex/Person/id_firstName_lastName_gender/chunk" + chunk),
                            jsonSchema);
            List<List<Object>> idRows =
                    rows(parquet, parquet("vertex/person/id/chunk" + chunk), ids);
            List<List<Object>> nameRows =
                    rows(
                            parquet,
                            parquet("vertex/person/firstName_lastName_gender/chunk" + chunk),
                            names);
            List<List<Object>> expected = new ArrayList<>();
            for (int row = 0; row < idRows.size(); row++) {
                assertEquals(idRows.get(row).get(0), nameRows.get(row).get(0));
                List<Object> joined = new ArrayList<>(idRows.get(row));
                joined.addAll(nameRows.get(row).subList(1, 4));
                expected.add(joined);
            }
            assertEquals("chunk " + chunk, expected, actual);
            total += actual.size();
        }
        assertEquals(903, total);
    }

    @Test
    public void edgePartitionsMatchParquet() throws IOException {
        Schema adjacency =
                new Schema(
                        List.of(
                                new Field("_graphArSrcIndex", INT64, false),
                                new Field("_graphArDstIndex", INT64, false)));
        Schema property = new Schema(List.of(new Field("creationDate", STRING, true)));
        Schema offsets = new Schema(List.of(new Field("_graphArOffset", INT64, false)));
        int total = 0;
        for (String order : List.of("ordered_by_source", "ordered_by_dest")) {
            for (int part = 0; part < 10; part++) {
                List<List<Object>> actual =
                        edges(
                                json,
                                LDBC.resolve("json/edge/Person_Knows_Person/" + order),
                                part,
                                adjacency,
                                property);
                List<List<Object>> expected =
                        edges(
                                parquet,
                                LDBC.resolve("parquet/edge/person_knows_person/" + order),
                                part,
                                adjacency,
                                property);
                assertTrue(order + " part " + part, actual.size() > 0);
                assertEquals(order + " part " + part, expected, actual);
                assertOffsets(
                        order + " offsets " + part,
                        rows(
                                parquet,
                                parquet(
                                        "edge/person_knows_person/"
                                                + order
                                                + "/offset/chunk"
                                                + part),
                                offsets),
                        rows(
                                json,
                                json("edge/Person_Knows_Person/" + order + "/offset/chunk" + part),
                                offsets));
                total += actual.size();
            }
        }
        assertEquals(2 * 6626, total);
    }

    /**
     * The JSON copy was written by an older Spark that padded the last offset chunk to the chunk
     * size plus one by repeating the final offset (#1040); the rows before the padding must match.
     */
    private static void assertOffsets(
            String what, List<List<Object>> expected, List<List<Object>> actual) {
        assertTrue(what, actual.size() >= expected.size());
        assertEquals(what, expected, actual.subList(0, expected.size()));
        for (List<Object> padding : actual.subList(expected.size(), actual.size())) {
            assertEquals(what, expected.get(expected.size() - 1), padding);
        }
    }

    private List<List<Object>> edges(
            PhysicalReader reader, Path layout, int part, Schema adjacency, Schema property)
            throws IOException {
        List<List<Object>> rows = new ArrayList<>();
        for (int chunk = 0; ; chunk++) {
            Path adj = layout.resolve("adj_list/part" + part + "/chunk" + chunk);
            if (!Files.exists(adj)) {
                break;
            }
            List<List<Object>> ends = rows(reader, adj, adjacency);
            List<List<Object>> dates =
                    rows(
                            reader,
                            layout.resolve("creationDate/part" + part + "/chunk" + chunk),
                            property);
            assertEquals(adj.toString(), ends.size(), dates.size());
            for (int row = 0; row < ends.size(); row++) {
                List<Object> edge = new ArrayList<>(ends.get(row));
                edge.addAll(dates.get(row));
                rows.add(edge);
            }
        }
        rows.sort(Comparator.comparing(Object::toString));
        return rows;
    }

    private static Path json(String path) {
        return LDBC.resolve("json").resolve(path);
    }

    private static Path parquet(String path) {
        return LDBC.resolve("parquet").resolve(path);
    }

    private static List<List<Object>> rows(PhysicalReader reader, Path file, Schema schema)
            throws IOException {
        List<List<Object>> rows = new ArrayList<>();
        try (BatchCursor cursor =
                reader.read(ReadRequest.builder(file.toUri()).expectedSchema(schema).build())
                        .cursor()) {
            while (cursor.next()) {
                RecordBatch batch = cursor.batch();
                for (int row = 0; row < batch.rowCount(); row++) {
                    List<Object> values = new ArrayList<>();
                    for (Field field : schema.fields()) {
                        values.add(
                                batch.column(batch.schema().resolve(ColumnRef.of(field.name())))
                                        .getObject(row));
                    }
                    rows.add(values);
                }
            }
        }
        return rows;
    }
}
