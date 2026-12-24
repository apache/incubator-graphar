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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Degrees read from {@code ordered_by_source} offset chunks of the canonical fixture. */
public class OrderedSourceDegreesTest {
    private static final List<String> OFFSET = List.of("_graphArOffset");
    private static final String OFFSET_CHUNK =
            "edge/person_knows_person/ordered_by_source/offset/chunk";

    private final CapturingPhysicalReader physicalReader =
            new CapturingPhysicalReader(new ParquetPhysicalReader(new LocalStorage()));

    @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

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
    public void degreeStatsMatchTheDegrees() throws Exception {
        long[] degrees = new long[903];
        try (EdgeCursor cursor = edges().scanEdges()) {
            while (cursor.next()) {
                degrees[(int) cursor.edge().source()]++;
            }
        }
        physicalReader.requests.clear();

        assertStats(degrees, edges().degreeStats());

        assertEquals(10, physicalReader.requests.size());
        for (ReadRequest request : physicalReader.requests) {
            assertTrue(request.uri().getPath().contains("/offset/"));
        }
        assertStats(Arrays.copyOfRange(degrees, 95, 205), edges().degreeStats(95, 205));
    }

    @Test
    public void degreeStatsReadALargeRangeInPartsOfWholeChunks() throws Exception {
        long[] degrees = edges().degrees(95, 903);
        physicalReader.requests.clear();

        for (long maxVertices : new long[] {1, 250, 5000}) {
            assertStats(degrees, edges().degreeStats(95, 903, maxVertices));
            // No offset chunk is read twice, whatever the size of the parts.
            assertEquals(10, physicalReader.requests.size());
            physicalReader.requests.clear();
        }
    }

    @Test
    public void degreeStatsOfAnEmptyRangeReadNothing() throws Exception {
        assertStats(new long[0], edges().degreeStats(10, 10));
        assertTrue(physicalReader.requests.isEmpty());
    }

    @Test
    public void degreeStatsNeedNoAdjacencyChunks() throws Exception {
        Path copy = temporaryFolder.newFolder().toPath();
        try (Stream<Path> files = Files.walk(FIXTURE)) {
            for (Path file : (Iterable<Path>) files::iterator) {
                Path target = copy.resolve(FIXTURE.relativize(file).toString());
                if (Files.isDirectory(file)) {
                    Files.createDirectories(target);
                } else if (file.toString().contains("/adj_list/")) {
                    Files.writeString(target, "not a parquet file");
                } else {
                    Files.copy(file, target);
                }
            }
        }

        DegreeStats stats = edges(copy).degreeStats();

        assertEquals(6626, stats.edgeCount());
        assertEquals(104, stats.maxDegree());
        assertEquals(695, stats.verticesWithEdges());
    }

    @Test
    public void rejectsInvalidRangesBeforeReadingChunks() throws Exception {
        OrderedSourceEdgeReader edges = edges();

        assertThrows(IllegalArgumentException.class, () -> edges.degrees(-1, 2));
        assertThrows(IllegalArgumentException.class, () -> edges.degrees(5, 4));
        assertThrows(IllegalArgumentException.class, () -> edges.degrees(0, 904));
        assertThrows(IllegalArgumentException.class, () -> edges.degreeStats(-1, 2));
        assertThrows(IllegalArgumentException.class, () -> edges.degreeStats(5, 4));
        assertThrows(IllegalArgumentException.class, () -> edges.degreeStats(0, 904, 100));
        assertThrows(IllegalArgumentException.class, () -> edges.degree(903));
        assertThrows(IllegalArgumentException.class, () -> edges.degree(-1));
        assertTrue(physicalReader.requests.isEmpty());
    }

    private static void assertStats(long[] degrees, DegreeStats stats) {
        long edgeCount = Arrays.stream(degrees).sum();
        assertEquals(degrees.length, stats.vertexCount());
        assertEquals(edgeCount, stats.edgeCount());
        assertEquals(
                Arrays.stream(degrees).filter(degree -> degree > 0).count(),
                stats.verticesWithEdges());
        assertEquals(Arrays.stream(degrees).max().orElse(0), stats.maxDegree());
        assertEquals(Arrays.stream(degrees).average().orElse(0), stats.average(), 1e-12);
    }

    private OrderedSourceEdgeReader edges() throws IOException {
        return edges(FIXTURE);
    }

    private OrderedSourceEdgeReader edges(Path root) throws IOException {
        return GraphReader.open(
                        root.resolve("ldbc_sample.graph.yml").toUri(),
                        new LocalFileSystemStringGraphInfoLoader(),
                        new LocalStorage(),
                        physicalReader)
                .edge("person", "knows", "person");
    }
}
