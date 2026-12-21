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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnRef;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.WriteRequest;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.io.parquet.ParquetPhysicalWriter;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Reads incoming edges through the {@code ordered_by_dest} adjacency list of the canonical {@code
 * person_knows_person} fixture and compares them with a scan of {@code ordered_by_source}.
 *
 * <p>Single-vertex lookups need a Parquet Offset Index, which the canonical Arrow C++ chunks lack,
 * so they run on a copy rewritten by {@link ParquetPhysicalWriter}. Scans run on the canonical
 * files.
 */
public class OrderedDestinationEdgeReaderTest {
    private static final String DEST = "edge/person_knows_person/ordered_by_dest/";
    private static final String EDGE_YAML = "person_knows_person.edge.yml";
    private static final long VERTICES = 903;
    private static final long EDGES = 6626;
    private static Path copy;

    private final CapturingPhysicalReader physicalReader =
            new CapturingPhysicalReader(new ParquetPhysicalReader(new LocalStorage()));

    @BeforeClass
    public static void rewriteCanonicalDestinationEdgesWithOffsetIndexes() throws IOException {
        copy = Files.createTempDirectory("graphar-reader-dest-");
        Path canonical = GraphReaderFixtureTest.FIXTURE;
        for (String file : List.of("ldbc_sample.graph.yml", "person.vertex.yml", EDGE_YAML)) {
            Files.copy(canonical.resolve(file), copy.resolve(file));
        }
        Files.createDirectories(copy.resolve(DEST));
        try (Stream<Path> files = Files.list(canonical.resolve(DEST))) {
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                Files.copy(file, copy.resolve(DEST).resolve(file.getFileName().toString()));
            }
        }
        for (String directory : List.of("offset", "adj_list", "creationDate")) {
            Path source = canonical.resolve(DEST).resolve(directory);
            try (Stream<Path> files = Files.walk(source)) {
                for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                    rewrite(
                            file,
                            copy.resolve(DEST)
                                    .resolve(directory)
                                    .resolve(source.relativize(file).toString()));
                }
            }
        }
    }

    @AfterClass
    public static void deleteCopy() throws IOException {
        delete(copy);
    }

    @Test
    public void countsMatchTheSourceLayout() throws Exception {
        OrderedDestinationEdgeReader edges = canonical().incomingEdges("person", "knows", "person");

        assertEquals(VERTICES, edges.vertexCount());
        assertEquals(EDGES, edges.edgeCount());
        assertEquals(canonical().edge("person", "knows", "person").edgeCount(), edges.edgeCount());
    }

    @Test
    public void scanReturnsTheSameEdgesAsTheSourceLayout() throws Exception {
        List<String> expected = new ArrayList<>();
        try (EdgeCursor cursor = canonical().edge("person", "knows", "person").scanEdges()) {
            while (cursor.next()) {
                expected.add(cursor.edge().source() + "->" + cursor.edge().destination());
            }
        }

        List<String> actual = new ArrayList<>();
        long previousDestination = -1;
        try (EdgeCursor cursor =
                canonical().incomingEdges("person", "knows", "person").scanEdges()) {
            while (cursor.next()) {
                GraphEdge edge = cursor.edge();
                assertTrue(edge.destination() >= previousDestination);
                previousDestination = edge.destination();
                actual.add(edge.source() + "->" + edge.destination());
            }
            GraphReaderFixtureTest.assertFullyApplied(cursor.reports());
        }

        assertEquals(EDGES, actual.size());
        Collections.sort(expected);
        Collections.sort(actual);
        assertEquals(expected, actual);
    }

    @Test
    public void sourcesOfEveryDestinationMatchTheSourceScan() throws Exception {
        Map<Long, List<Long>> expected = new HashMap<>();
        try (EdgeCursor cursor = canonical().edge("person", "knows", "person").scanEdges()) {
            while (cursor.next()) {
                expected.computeIfAbsent(cursor.edge().destination(), unused -> new ArrayList<>())
                        .add(cursor.edge().source());
            }
        }
        OrderedDestinationEdgeReader edges = incoming();

        long total = 0;
        for (long destination = 0; destination < VERTICES; destination++) {
            List<Long> sources = new ArrayList<>();
            try (EdgeCursor cursor = edges.sources(destination)) {
                while (cursor.next()) {
                    assertEquals(destination, cursor.edge().destination());
                    sources.add(cursor.edge().source());
                }
            }
            List<Long> wanted = expected.getOrDefault(destination, new ArrayList<>());
            Collections.sort(wanted);
            Collections.sort(sources);
            assertEquals("destination " + destination, wanted, sources);
            total += sources.size();
        }
        assertEquals(EDGES, total);
    }

    @Test
    public void degreesSumToTheEdgeCountAndMatchTheLookups() throws Exception {
        OrderedDestinationEdgeReader edges = incoming();

        long[] degrees = edges.degrees(0, VERTICES);

        assertEquals(VERTICES, degrees.length);
        assertEquals(edges.edgeCount(), Arrays.stream(degrees).sum());
        for (long destination : new long[] {0, 99, 100, 297, 902}) {
            int count = 0;
            try (EdgeCursor cursor = edges.sources(destination)) {
                while (cursor.next()) {
                    count++;
                }
            }
            assertEquals(count, edges.degree(destination));
            assertEquals(degrees[(int) destination], edges.degree(destination));
        }
    }

    @Test
    public void propertiesLineUpWithTheSameEdgeReadBySource() throws Exception {
        Map<String, String> bySource = new HashMap<>();
        try (EdgeCursor cursor =
                canonical().edge("person", "knows", "person").scanEdges(List.of("creationDate"))) {
            while (cursor.next()) {
                GraphEdge edge = cursor.edge();
                bySource.put(
                        edge.source() + "->" + edge.destination(),
                        (String) edge.properties().get("creationDate"));
            }
        }
        OrderedDestinationEdgeReader edges = incoming();

        int checked = 0;
        long expectedRows = 0;
        for (long destination : new long[] {0, 99, 100, 297, 500, 902}) {
            expectedRows += edges.degree(destination);
            try (EdgeCursor cursor = edges.edges(destination, List.of("creationDate"))) {
                while (cursor.next()) {
                    GraphEdge edge = cursor.edge();
                    assertEquals(destination, edge.destination());
                    assertEquals(
                            bySource.get(edge.source() + "->" + edge.destination()),
                            edge.properties().get("creationDate"));
                    checked++;
                }
            }
        }
        assertTrue(checked > 0);
        assertEquals(expectedRows, checked);
    }

    @Test
    public void oneLookupRequestsOnlyItsOffsetPairAndRowRange() throws Exception {
        OrderedDestinationEdgeReader edges = incoming();
        long degree = edges.degree(297);
        physicalReader.requests.clear();

        long rows = 0;
        try (EdgeCursor cursor = edges.edges(297, List.of("creationDate"))) {
            while (cursor.next()) {
                rows++;
            }
            GraphReaderFixtureTest.assertFullyApplied(cursor.reports());
        }

        assertEquals(degree, rows);
        List<ReadRequest> requests = physicalReader.requests;
        GraphReaderFixtureTest.assertRequest(
                requests.get(0),
                copy,
                DEST + "offset/chunk2",
                List.of("_graphArOffset"),
                new RowRange(97, 99));
        assertTrue(requests.size() >= 3 && requests.size() % 2 == 1);
        long requested = 0;
        for (int index = 1; index < requests.size(); index += 2) {
            ReadRequest adjacency = requests.get(index);
            ReadRequest property = requests.get(index + 1);
            String chunk = "chunk" + (index / 2);
            GraphReaderFixtureTest.assertRequest(
                    adjacency,
                    copy,
                    DEST + "adj_list/part2/" + chunk,
                    List.of("_graphArSrcIndex"),
                    adjacency.rowRange().orElseThrow());
            GraphReaderFixtureTest.assertRequest(
                    property,
                    copy,
                    DEST + "creationDate/part2/" + chunk,
                    List.of("creationDate"),
                    adjacency.rowRange().orElseThrow());
            RowRange range = adjacency.rowRange().orElseThrow();
            requested += range.endExclusive() - range.startInclusive();
        }
        assertEquals(degree, requested);
    }

    @Test
    public void batchedSourcesMatchPerVertexReadsWithFewerRequests() throws Exception {
        List<Long> frontier = List.of(297L, 5L, 6L, 7L, 298L, 150L, 297L, 902L);
        OrderedDestinationEdgeReader edges = incoming();
        Map<Long, List<Long>> expected = new HashMap<>();
        for (long destination : frontier) {
            List<Long> sources = new ArrayList<>();
            try (EdgeCursor cursor = edges.sources(destination)) {
                while (cursor.next()) {
                    sources.add(cursor.edge().source());
                }
            }
            expected.put(destination, sources);
        }
        int perVertexRequests = physicalReader.requests.size();
        physicalReader.requests.clear();

        Map<Long, List<Long>> batched = edges.sources(frontier);

        assertEquals(expected, batched);
        assertEquals(
                List.of(297L, 5L, 6L, 7L, 298L, 150L, 902L), new ArrayList<>(batched.keySet()));
        long edgesRead = 0;
        for (List<Long> sources : batched.values()) {
            edgesRead += sources.size();
        }
        assertTrue(edgesRead > 0);
        long rows = 0;
        int offsetRequests = 0;
        for (ReadRequest request : physicalReader.requests) {
            if (request.uri().getPath().contains("/offset/")) {
                offsetRequests++;
                continue;
            }
            assertTrue(request.uri().getPath().contains("/ordered_by_dest/adj_list/"));
            assertEquals(
                    List.of(ColumnRef.of(EdgeCursor.SOURCE_COLUMN)),
                    request.projection().columns());
            RowRange range = request.rowRange().orElseThrow();
            rows += range.endExclusive() - range.startInclusive();
        }
        assertEquals(4, offsetRequests);
        assertEquals(edgesRead, rows);
        assertTrue(physicalReader.requests.size() < perVertexRequests);
    }

    @Test
    public void rejectsInvalidBatchedDestinationsBeforeReadingAnyChunk() throws Exception {
        OrderedDestinationEdgeReader edges = incoming();

        assertTrue(edges.sources(List.of()).isEmpty());
        assertThrows(IllegalArgumentException.class, () -> edges.sources(List.of(1L, -1L)));
        assertThrows(IllegalArgumentException.class, () -> edges.sources(List.of(1L, VERTICES)));
        assertThrows(IllegalArgumentException.class, () -> edges.sources(Arrays.asList(1L, null)));
        assertTrue(physicalReader.requests.isEmpty());
    }

    @Test
    public void aDestinationWithoutEdgesOpensNoAdjacencyChunk() throws Exception {
        OrderedDestinationEdgeReader edges = incoming();
        long empty = -1;
        for (long destination = 0; destination < VERTICES && empty < 0; destination++) {
            if (edges.degree(destination) == 0) {
                empty = destination;
            }
        }
        assertTrue(empty >= 0);
        physicalReader.requests.clear();

        try (EdgeCursor cursor = edges.sources(empty)) {
            assertFalse(cursor.next());
        }

        assertEquals(1, physicalReader.requests.size());
    }

    @Test
    public void rejectsInvalidDestinationsAndRanges() throws Exception {
        OrderedDestinationEdgeReader edges = incoming();

        assertThrows(IllegalArgumentException.class, () -> edges.degrees(-1, 2));
        assertThrows(IllegalArgumentException.class, () -> edges.degrees(5, 4));
        assertThrows(IllegalArgumentException.class, () -> edges.degrees(0, VERTICES + 1));
        assertThrows(IllegalArgumentException.class, () -> edges.degree(VERTICES));
        assertThrows(IllegalArgumentException.class, () -> edges.sources(VERTICES));
    }

    @Test
    public void rejectsAnEdgeTypeWithoutTheDestinationLayout() throws Exception {
        Path graph = Files.createTempDirectory("graphar-reader-nodest-");
        try {
            for (String file : List.of("ldbc_sample.graph.yml", "person.vertex.yml")) {
                Files.copy(GraphReaderFixtureTest.FIXTURE.resolve(file), graph.resolve(file));
            }
            String yaml =
                    new String(
                            Files.readAllBytes(GraphReaderFixtureTest.FIXTURE.resolve(EDGE_YAML)),
                            java.nio.charset.StandardCharsets.UTF_8);
            String withoutDest =
                    yaml.replace(
                            "  - ordered: true\n    aligned_by: dst\n    file_type: parquet\n", "");
            assertTrue(!withoutDest.equals(yaml));
            Files.write(
                    graph.resolve(EDGE_YAML),
                    withoutDest.getBytes(java.nio.charset.StandardCharsets.UTF_8));
            GraphReader reader =
                    GraphReader.open(
                            graph.resolve("ldbc_sample.graph.yml").toUri(),
                            new LocalFileSystemStringGraphInfoLoader(),
                            new LocalStorage(),
                            physicalReader);

            assertThrows(
                    IllegalArgumentException.class,
                    () -> reader.incomingEdges("person", "knows", "person"));
            reader.edge("person", "knows", "person");
            assertTrue(physicalReader.requests.isEmpty());
        } finally {
            delete(graph);
        }
    }

    @Test
    public void rejectsRowsStoredInAnotherPartition() throws Exception {
        Path graph = Files.createTempDirectory("graphar-reader-misplaced-");
        try {
            Path canonical = GraphReaderFixtureTest.FIXTURE;
            for (String file : List.of("ldbc_sample.graph.yml", "person.vertex.yml", EDGE_YAML)) {
                Files.copy(canonical.resolve(file), graph.resolve(file));
            }
            Path target = graph.resolve(DEST);
            Files.createDirectories(target);
            try (Stream<Path> files = Files.list(canonical.resolve(DEST))) {
                for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                    Files.copy(file, target.resolve(file.getFileName().toString()));
                }
            }
            Files.createDirectories(target.resolve("adj_list/part0"));
            Files.copy(
                    canonical.resolve(DEST + "adj_list/part1/chunk0"),
                    target.resolve("adj_list/part0/chunk0"),
                    StandardCopyOption.REPLACE_EXISTING);
            OrderedDestinationEdgeReader edges =
                    GraphReader.open(
                                    graph.resolve("ldbc_sample.graph.yml").toUri(),
                                    new LocalFileSystemStringGraphInfoLoader(),
                                    new LocalStorage(),
                                    physicalReader)
                            .incomingEdges("person", "knows", "person");

            IllegalArgumentException failure =
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> {
                                try (EdgeCursor cursor = edges.scanEdges()) {
                                    while (cursor.next()) {
                                        cursor.edge();
                                    }
                                }
                            });
            assertTrue(failure.getMessage(), failure.getMessage().contains("partition 0"));
        } finally {
            delete(graph);
        }
    }

    private OrderedDestinationEdgeReader incoming() throws IOException {
        return GraphReader.open(
                        copy.resolve("ldbc_sample.graph.yml").toUri(),
                        new LocalFileSystemStringGraphInfoLoader(),
                        new LocalStorage(),
                        physicalReader)
                .incomingEdges("person", "knows", "person");
    }

    private GraphReader canonical() throws IOException {
        return GraphReader.open(
                GraphReaderFixtureTest.FIXTURE.resolve("ldbc_sample.graph.yml").toUri(),
                new LocalFileSystemStringGraphInfoLoader(),
                new LocalStorage(),
                new ParquetPhysicalReader(new LocalStorage()));
    }

    private static void delete(Path directory) throws IOException {
        try (Stream<Path> files = Files.walk(directory)) {
            for (Path file : files.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
                Files.delete(file);
            }
        }
    }

    private static void rewrite(Path source, Path target) throws IOException {
        LocalStorage local = new LocalStorage();
        ParquetPhysicalReader reader = new ParquetPhysicalReader(local);
        Schema schema;
        try (BatchCursor cursor =
                reader.read(ReadRequest.builder(source.toUri()).build()).cursor()) {
            assertTrue(cursor.next());
            schema = cursor.batch().schema();
        }
        Files.createDirectories(target.getParent());
        new ParquetPhysicalWriter(local)
                .write(
                        new WriteRequest(target.toUri(), schema, WriteMode.CREATE_NEW),
                        reader.read(ReadRequest.builder(source.toUri()).build()).cursor());
    }
}
