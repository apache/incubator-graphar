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
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.ReadResult;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Test;

/**
 * Reads chunks of the CSV copy of {@code testing/ldbc_sample} and compares them row by row with the
 * same chunks of the Parquet copy.
 */
public class CsvPhysicalReaderFixtureTest {
    private static final Path LDBC = Path.of("..", "..", "testing", "ldbc_sample");
    private static final ColumnType INT64 = ColumnType.of(ColumnType.Kind.INT64);
    private static final ColumnType STRING = ColumnType.of(ColumnType.Kind.STRING);

    private final LocalStorage storage = new LocalStorage();

    @Test
    public void vertexPropertyChunkMatchesParquet() throws IOException {
        Schema schema =
                new Schema(
                        List.of(
                                new Field("_graphArVertexIndex", INT64, false),
                                new Field("firstName", STRING, true),
                                new Field("lastName", STRING, true),
                                new Field("gender", STRING, true)));

        for (int chunk = 0; chunk < 10; chunk++) {
            String path = "vertex/person/firstName_lastName_gender/chunk" + chunk;
            assertSameRows(path, schema, 0);
        }
    }

    @Test
    public void adjacencyAndOffsetChunksMatchParquet() throws IOException {
        Schema adjacency =
                new Schema(
                        List.of(
                                new Field("_graphArSrcIndex", INT64, false),
                                new Field("_graphArDstIndex", INT64, false)));
        Schema offsets = new Schema(List.of(new Field("_graphArOffset", INT64, false)));

        for (int part = 0; part < 10; part++) {
            String layout = "edge/person_knows_person/ordered_by_source/";
            assertSameRows(layout + "adj_list/part" + part + "/chunk0", adjacency, 1);
            assertSameRows(layout + "offset/chunk" + part, offsets, 1);
        }
    }

    private void assertSameRows(String path, Schema schema, int minimumRows) throws IOException {
        List<List<Object>> csv =
                rows(new CsvPhysicalReader(storage), LDBC.resolve("csv").resolve(path), schema);
        List<List<Object>> parquet =
                rows(
                        new ParquetPhysicalReader(storage),
                        LDBC.resolve("parquet").resolve(path),
                        schema);
        assertTrue(path + " has no rows", csv.size() >= minimumRows);
        assertEquals(path, parquet, csv);
    }

    private static List<List<Object>> rows(PhysicalReader reader, Path file, Schema schema)
            throws IOException {
        ReadResult result =
                reader.read(ReadRequest.builder(file.toUri()).expectedSchema(schema).build());
        List<List<Object>> rows = new ArrayList<>();
        try (BatchCursor cursor = result.cursor()) {
            while (cursor.next()) {
                RecordBatch batch = cursor.batch();
                for (int row = 0; row < batch.rowCount(); row++) {
                    List<Object> values = new ArrayList<>();
                    for (Field field : schema.fields()) {
                        values.add(batch.column(batch.schema().resolve(ref(field))).getObject(row));
                    }
                    rows.add(values);
                }
            }
        }
        return rows;
    }

    private static org.apache.graphar.io.ColumnRef ref(Field field) {
        return org.apache.graphar.io.ColumnRef.of(field.name());
    }
}
