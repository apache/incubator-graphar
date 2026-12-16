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
import static org.apache.graphar.reader.GraphReaderFixtureTest.assertRequest;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Test;

/** Batched vertex property reads of the canonical fixture. */
public class VertexReaderBatchTest {
    private static final List<String> ID_COLUMNS = List.of(VertexCursor.INDEX_COLUMN, "id");

    private final CapturingPhysicalReader physicalReader =
            new CapturingPhysicalReader(new ParquetPhysicalReader(new LocalStorage()));

    @Test
    public void matchesSingleVertexReadsInAscendingOrder() throws Exception {
        List<Long> ids = List.of(902L, 1L, 0L, 297L, 1L);
        List<String> properties = List.of("id", "firstName", "gender");
        Map<Long, Map<String, Object>> expected = new LinkedHashMap<>();
        for (long id : new long[] {0, 1, 297, 902}) {
            expected.put(id, persons().properties(id, properties));
        }

        Map<Long, Map<String, Object>> read = persons().properties(ids, properties);

        assertEquals(expected, read);
        assertEquals(List.of(0L, 1L, 297L, 902L), new ArrayList<>(read.keySet()));
    }

    @Test
    public void requestsOneRowRangePerRunAndChunk() throws Exception {
        persons().properties(List.of(100L, 297L, 99L, 98L), List.of("id"));

        assertEquals(3, physicalReader.requests.size());
        assertRequest(
                physicalReader.requests.get(0),
                FIXTURE,
                "vertex/person/id/chunk0",
                ID_COLUMNS,
                new RowRange(98, 100));
        assertRequest(
                physicalReader.requests.get(1),
                FIXTURE,
                "vertex/person/id/chunk1",
                ID_COLUMNS,
                new RowRange(0, 1));
        assertRequest(
                physicalReader.requests.get(2),
                FIXTURE,
                "vertex/person/id/chunk2",
                ID_COLUMNS,
                new RowRange(97, 98));
    }

    @Test
    public void emptyBatchReadsNothing() throws Exception {
        assertTrue(persons().properties(List.of(), List.of("id")).isEmpty());
        assertTrue(physicalReader.requests.isEmpty());
    }

    @Test
    public void rejectsInvalidIdsAndPropertiesBeforeReading() throws Exception {
        VertexReader persons = persons();

        assertThrows(
                IllegalArgumentException.class,
                () -> persons.properties(List.of(0L, 903L), List.of("id")));
        assertThrows(
                IllegalArgumentException.class,
                () -> persons.properties(List.of(-1L), List.of("id")));
        assertThrows(
                IllegalArgumentException.class,
                () -> persons.properties(List.of(0L), List.of("missing")));
        assertTrue(physicalReader.requests.isEmpty());
    }

    private VertexReader persons() throws IOException {
        return GraphReader.open(
                        FIXTURE.resolve("ldbc_sample.graph.yml").toUri(),
                        new LocalFileSystemStringGraphInfoLoader(),
                        new LocalStorage(),
                        physicalReader)
                .vertex("person");
    }
}
