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
import static org.apache.graphar.reader.GraphReaderFixtureTest.assertFullyApplied;
import static org.apache.graphar.reader.GraphReaderFixtureTest.assertRequest;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Test;

/**
 * Reads vertex properties of the canonical {@code testing/ldbc_sample/parquet} dataset, written by
 * the C++ and Spark implementations: 903 persons in 10 chunks of 100.
 */
public class VertexReaderFixtureTest {
    private static final String ID_GROUP = "vertex/person/id/chunk";
    private static final String NAME_GROUP = "vertex/person/firstName_lastName_gender/chunk";

    private final CapturingPhysicalReader physicalReader =
            new CapturingPhysicalReader(new ParquetPhysicalReader(new LocalStorage()));

    @Test
    public void readsOneVertexFromItsChunkOnly() throws Exception {
        VertexReader vertices = persons();

        assertEquals(903L, vertices.vertexCount());
        assertEquals(
                Map.of(
                        "id",
                        13194139533574L,
                        "firstName",
                        "Benhalima",
                        "lastName",
                        "Ferrer",
                        "gender",
                        "male"),
                vertices.properties(297, List.of("id", "firstName", "lastName", "gender")));

        assertEquals(2, physicalReader.requests.size());
        assertRequest(
                physicalReader.requests.get(0),
                FIXTURE,
                ID_GROUP + 2,
                List.of(VertexCursor.INDEX_COLUMN, "id"),
                new RowRange(97, 98));
        assertRequest(
                physicalReader.requests.get(1),
                FIXTURE,
                NAME_GROUP + 2,
                List.of("firstName", "lastName", "gender"),
                new RowRange(97, 98));
    }

    @Test
    public void readsOnlyTheProjectedPropertyGroup() throws Exception {
        VertexReader vertices = persons();

        assertEquals(Map.of("id", 933L), vertices.properties(0, List.of("id")));
        assertEquals(1, physicalReader.requests.size());
        assertRequest(
                physicalReader.requests.get(0),
                FIXTURE,
                ID_GROUP + 0,
                List.of(VertexCursor.INDEX_COLUMN, "id"),
                new RowRange(0, 1));

        physicalReader.requests.clear();
        assertEquals(
                Map.of("firstName", "Benhalima", "gender", "male"),
                vertices.properties(297, List.of("gender", "firstName")));
        assertEquals(1, physicalReader.requests.size());
        assertRequest(
                physicalReader.requests.get(0),
                FIXTURE,
                NAME_GROUP + 2,
                List.of(VertexCursor.INDEX_COLUMN, "firstName", "gender"),
                new RowRange(97, 98));
    }

    @Test
    public void readsTheLastVertexOfThePartialChunk() throws Exception {
        assertEquals(Map.of("id", 32985348834100L), persons().properties(902, List.of("id")));

        assertEquals(1, physicalReader.requests.size());
        assertRequest(
                physicalReader.requests.get(0),
                FIXTURE,
                ID_GROUP + 9,
                List.of(VertexCursor.INDEX_COLUMN, "id"),
                new RowRange(2, 3));
    }

    @Test
    public void scansEveryVertexInIndexOrder() throws Exception {
        VertexReader vertices = persons();

        long scanned = 0;
        try (VertexCursor cursor = vertices.scan(List.of("id"))) {
            while (cursor.next()) {
                GraphVertex vertex = cursor.vertex();
                assertEquals(scanned++, vertex.id());
                assertTrue(vertex.property("id") instanceof Long);
                if (vertex.id() == 0) {
                    assertEquals(Map.of("id", 933L), vertex.properties());
                }
                if (vertex.id() == 1) {
                    assertEquals(6597069767117L, vertex.property("id"));
                }
            }
            assertEquals(10, cursor.reports().size());
            assertFullyApplied(cursor.reports());
        }

        assertEquals(903L, scanned);
        assertEquals(10, physicalReader.requests.size());
        assertRequest(
                physicalReader.requests.get(9),
                FIXTURE,
                ID_GROUP + 9,
                List.of(VertexCursor.INDEX_COLUMN, "id"),
                new RowRange(0, 3));
    }

    @Test
    public void requestsOneExactRowRangePerTouchedChunk() throws Exception {
        List<Long> ids = new ArrayList<>();
        try (VertexCursor cursor = persons().scan(95, 105, List.of("id", "gender"))) {
            while (cursor.next()) {
                ids.add(cursor.vertex().id());
            }
            assertEquals(4, cursor.reports().size());
            assertFullyApplied(cursor.reports());
        }

        assertEquals(10, ids.size());
        assertEquals(95L, (long) ids.get(0));
        assertEquals(104L, (long) ids.get(9));
        assertEquals(4, physicalReader.requests.size());
        assertRequest(
                physicalReader.requests.get(0),
                FIXTURE,
                ID_GROUP + 0,
                List.of(VertexCursor.INDEX_COLUMN, "id"),
                new RowRange(95, 100));
        assertRequest(
                physicalReader.requests.get(1),
                FIXTURE,
                NAME_GROUP + 0,
                List.of("gender"),
                new RowRange(95, 100));
        assertRequest(
                physicalReader.requests.get(2),
                FIXTURE,
                ID_GROUP + 1,
                List.of(VertexCursor.INDEX_COLUMN, "id"),
                new RowRange(0, 5));
        assertRequest(
                physicalReader.requests.get(3),
                FIXTURE,
                NAME_GROUP + 1,
                List.of("gender"),
                new RowRange(0, 5));
    }

    @Test
    public void emptyRangeOpensNoChunk() throws Exception {
        try (VertexCursor cursor = persons().scan(100, 100, List.of("id"))) {
            assertTrue(!cursor.next());
        }
        assertTrue(physicalReader.requests.isEmpty());
    }

    @Test
    public void readsNoChunkWithoutSelectedProperties() throws Exception {
        VertexReader vertices = persons();

        long scanned = 0;
        try (VertexCursor cursor = vertices.scan(List.of())) {
            while (cursor.next()) {
                assertEquals(new GraphVertex(scanned++, Map.of()), cursor.vertex());
            }
            assertTrue(cursor.reports().isEmpty());
        }
        assertEquals(903L, scanned);
        assertEquals(Map.of(), vertices.properties(297, List.of()));
        assertTrue(physicalReader.requests.isEmpty());
    }

    @Test
    public void rejectsInvalidIdsRangesAndPropertiesBeforeReading() throws Exception {
        VertexReader vertices = persons();

        assertThrows(IllegalArgumentException.class, () -> vertices.properties(-1, List.of("id")));
        assertThrows(IllegalArgumentException.class, () -> vertices.properties(903, List.of("id")));
        assertThrows(IllegalArgumentException.class, () -> vertices.scan(-1, 2, List.of("id")));
        assertThrows(IllegalArgumentException.class, () -> vertices.scan(5, 4, List.of("id")));
        assertThrows(IllegalArgumentException.class, () -> vertices.scan(0, 904, List.of("id")));
        assertThrows(IllegalArgumentException.class, () -> vertices.scan(List.of("missing")));
        assertThrows(IllegalArgumentException.class, () -> vertices.scan(List.of("id", "id")));
        assertTrue(physicalReader.requests.isEmpty());
    }

    @Test
    public void vertexValueSemantics() {
        GraphVertex vertex = new GraphVertex(3, Map.of("id", 1L));

        assertEquals(vertex, new GraphVertex(3, Map.of("id", 1L)));
        assertEquals(vertex.hashCode(), new GraphVertex(3, Map.of("id", 1L)).hashCode());
        assertNotEquals(vertex, new GraphVertex(4, Map.of("id", 1L)));
        assertNotEquals(vertex, new GraphVertex(3, Map.of()));
        assertEquals("GraphVertex{id=3, properties={id=1}}", vertex.toString());
        assertThrows(UnsupportedOperationException.class, () -> vertex.properties().put("x", 2L));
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
