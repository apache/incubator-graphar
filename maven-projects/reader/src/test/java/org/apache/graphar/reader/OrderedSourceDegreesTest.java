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
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Test;

/** Degrees read from {@code ordered_by_source} offset chunks of the canonical fixture. */
public class OrderedSourceDegreesTest {
    private static final List<String> OFFSET = List.of("_graphArOffset");
    private static final String OFFSET_CHUNK =
            "edge/person_knows_person/ordered_by_source/offset/chunk";

    private final CapturingPhysicalReader physicalReader =
            new CapturingPhysicalReader(new ParquetPhysicalReader(new LocalStorage()));

    @Test
    public void degreesMatchTheTopologyRows() throws Exception {
        long[] scanned = new long[903];
        try (EdgeCursor cursor = edges().scanEdges()) {
            while (cursor.next()) {
                scanned[(int) cursor.edge().source()]++;
            }
        }
        physicalReader.requests.clear();

        long[] degrees = edges().degrees(0, 903);

        assertArrayEquals(scanned, degrees);
        assertEquals(53L, degrees[297]);
        assertEquals(6626L, Arrays.stream(degrees).sum());
        assertEquals(10, physicalReader.requests.size());
        for (int chunk = 0; chunk < 10; chunk++) {
            assertTrue(physicalReader.requests.get(chunk).uri().getPath().contains("/offset/"));
        }
    }

    @Test
    public void readsOnlyTheOffsetRowsOfTheRange() throws Exception {
        long[] degrees = edges().degrees(95, 205);

        assertEquals(110, degrees.length);
        assertEquals(53L, edges().degree(297));
        assertEquals(4, physicalReader.requests.size());
        assertRequest(
                physicalReader.requests.get(0),
                FIXTURE,
                OFFSET_CHUNK + "0",
                OFFSET,
                new RowRange(95, 101));
        assertRequest(
                physicalReader.requests.get(1),
                FIXTURE,
                OFFSET_CHUNK + "1",
                OFFSET,
                new RowRange(0, 101));
        assertRequest(
                physicalReader.requests.get(2),
                FIXTURE,
                OFFSET_CHUNK + "2",
                OFFSET,
                new RowRange(0, 6));
        assertRequest(
                physicalReader.requests.get(3),
                FIXTURE,
                OFFSET_CHUNK + "2",
                OFFSET,
                new RowRange(97, 99));
    }

    @Test
    public void anEmptyRangeReadsNothing() throws Exception {
        assertEquals(0, edges().degrees(10, 10).length);
        assertTrue(physicalReader.requests.isEmpty());
    }

    @Test
    public void rejectsInvalidRangesBeforeReadingChunks() throws Exception {
        OrderedSourceEdgeReader edges = edges();

        assertThrows(IllegalArgumentException.class, () -> edges.degrees(-1, 2));
        assertThrows(IllegalArgumentException.class, () -> edges.degrees(5, 4));
        assertThrows(IllegalArgumentException.class, () -> edges.degrees(0, 904));
        assertThrows(IllegalArgumentException.class, () -> edges.degree(903));
        assertThrows(IllegalArgumentException.class, () -> edges.degree(-1));
        assertTrue(physicalReader.requests.isEmpty());
    }

    private OrderedSourceEdgeReader edges() throws IOException {
        return GraphReader.open(
                        FIXTURE.resolve("ldbc_sample.graph.yml").toUri(),
                        new LocalFileSystemStringGraphInfoLoader(),
                        new LocalStorage(),
                        physicalReader)
                .edge("person", "knows", "person");
    }
}
