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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Test;

/**
 * Reads chunks of the ORC copy of {@code testing/ldbc_sample}, written by Spark, and compares them
 * column by column with the same chunks of the Parquet copy.
 */
public class OrcPhysicalReaderFixtureTest {
    private static final Path LDBC = Path.of("..", "..", "testing", "ldbc_sample");

    private final LocalStorage storage = new LocalStorage();

    @Test
    public void vertexChunksMatchParquet() throws IOException {
        for (int chunk = 0; chunk < 10; chunk++) {
            assertSameColumns("vertex/person/firstName_lastName_gender/chunk" + chunk, 4);
            assertSameColumns("vertex/person/id/chunk" + chunk, 2);
        }
    }

    @Test
    public void edgeChunksMatchParquet() throws IOException {
        for (String order : List.of("ordered_by_source", "ordered_by_dest")) {
            String layout = "edge/person_knows_person/" + order + "/";
            for (int part = 0; part < 10; part++) {
                assertSameColumns(layout + "adj_list/part" + part + "/chunk0", 2);
                assertSameColumns(layout + "creationDate/part" + part + "/chunk0", 1);
                assertSameColumns(layout + "offset/chunk" + part, 1);
            }
        }
    }

    private void assertSameColumns(String path, int columns) throws IOException {
        Map<String, List<Object>> orc =
                columns(new OrcPhysicalReader(storage), LDBC.resolve("orc").resolve(path));
        Map<String, List<Object>> parquet =
                columns(new ParquetPhysicalReader(storage), LDBC.resolve("parquet").resolve(path));
        assertEquals(path, parquet.keySet(), orc.keySet());
        assertEquals(path, columns, orc.size());
        assertTrue(path + " has no rows", orc.values().iterator().next().size() > 0);
        assertEquals(path, parquet, orc);
    }

    private static Map<String, List<Object>> columns(PhysicalReader reader, Path file)
            throws IOException {
        Map<String, List<Object>> columns = new LinkedHashMap<>();
        try (BatchCursor cursor = reader.read(ReadRequest.builder(file.toUri()).build()).cursor()) {
            while (cursor.next()) {
                RecordBatch batch = cursor.batch();
                List<Field> fields = batch.schema().fields();
                for (int column = 0; column < fields.size(); column++) {
                    List<Object> values =
                            columns.computeIfAbsent(
                                    fields.get(column).name(), name -> new ArrayList<>());
                    for (int row = 0; row < batch.rowCount(); row++) {
                        values.add(batch.column(column).getObject(row));
                    }
                }
            }
        }
        return columns;
    }
}
