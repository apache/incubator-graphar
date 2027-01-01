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
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Scans unordered adjacency lists and compares them with the ordered ones of the same edges. The
 * canonical fixture stores {@code unordered_by_source}; {@code unordered_by_dest} is made from its
 * {@code ordered_by_dest} chunks, without the offsets.
 */
public class UnorderedEdgeReaderTest {
    private static final String EDGE = "edge/person_knows_person/";
    private static final String EDGE_YAML = "person_knows_person.edge.yml";
    private static final String CREATION_DATE = "creationDate";
    private static final long VERTICES = 903;
    private static final long EDGES = 6626;
    private static final long CHUNK_SIZE = 100;

    private final CapturingPhysicalReader physicalReader =
            new CapturingPhysicalReader(new ParquetPhysicalReader(new LocalStorage()));
    private Path graph;

    @Before
    public void createGraphDirectory() throws IOException {
        graph = Files.createTempDirectory("graphar-reader-unordered-");
    }

    @After
    public void deleteGraphDirectory() throws IOException {
        try (Stream<Path> files = Files.walk(graph)) {
            for (Path file : files.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
                Files.delete(file);
            }
        }
    }

    @Test
    public void countsMatchTheOrderedLayout() throws Exception {
        UnorderedEdgeReader edges = bySource(GraphReaderFixtureTest.FIXTURE);

        assertEquals(AdjListType.unordered_by_source, edges.layout());
        assertEquals("knows", edges.edgeInfo().getEdgeType());
        assertEquals(VERTICES, edges.vertexCount());
        assertEquals(10, edges.partitionCount());
        assertEquals(EDGES, edges.edgeCount());
        assertTrue(physicalReader.requests.isEmpty());
    }

    @Test
    public void scanReturnsTheEdgesAndPropertiesOfTheOrderedLayout() throws Exception {
        GraphReader reader = open(GraphReaderFixtureTest.FIXTURE);
        List<String> expected =
                rows(reader.edge("person", "knows", "person").scanEdges(List.of(CREATION_DATE)));
        physicalReader.requests.clear();

        List<String> actual =
                rows(bySource(GraphReaderFixtureTest.FIXTURE).scanEdges(List.of(CREATION_DATE)));

        assertEquals(EDGES, actual.size());
        assertEquals(sorted(expected), sorted(actual));
        assertFalse(physicalReader.requests.isEmpty());
        for (ReadRequest request : physicalReader.requests) {
            String path = request.uri().getPath();
            assertTrue(path, path.contains("/unordered_by_source/"));
            assertFalse(path, path.contains("/offset/"));
        }
    }

    @Test
    public void partitionsHoldTheirOwnSourcesAndAddUpToTheWholeList() throws Exception {
        UnorderedEdgeReader edges = bySource(GraphReaderFixtureTest.FIXTURE);
        List<String> joined = new ArrayList<>();
        for (long partition = 0; partition < edges.partitionCount(); partition++) {
            List<String> rows = new ArrayList<>();
            try (EdgeCursor cursor = edges.scanPartition(partition, List.of(CREATION_DATE))) {
                while (cursor.next()) {
                    assertEquals(partition, cursor.edge().source() / CHUNK_SIZE);
                    rows.add(row(cursor.edge()));
                }
            }
            assertNotEquals("partition " + partition, 0, rows.size());
            joined.addAll(rows);
        }

        assertEquals(rows(edges.scanEdges(List.of(CREATION_DATE))), joined);
    }

    @Test
    public void readsTheListAlignedByDestination() throws Exception {
        copyDestinationLayoutAsUnordered();
        UnorderedEdgeReader edges =
                open(graph)
                        .unorderedEdges("person", "knows", "person", AdjListType.unordered_by_dest);

        assertEquals(VERTICES, edges.vertexCount());
        assertEquals(EDGES, edges.edgeCount());
        assertEquals(
                sorted(
                        rows(
                                open(GraphReaderFixtureTest.FIXTURE)
                                        .edge("person", "knows", "person")
                                        .scanEdges())),
                sorted(rows(edges.scanEdges())));
        try (EdgeCursor cursor = edges.scanPartition(2, List.of())) {
            assertTrue(cursor.next());
            do {
                assertEquals(2, cursor.edge().destination() / CHUNK_SIZE);
            } while (cursor.next());
        }
    }

    @Test
    public void rejectsRowsStoredInAnotherPartition() throws Exception {
        copyDestinationLayoutAsUnordered();
        Path chunks = graph.resolve(EDGE + "unordered_by_dest/adj_list");
        Files.delete(chunks.resolve("part0/chunk0"));
        Files.copy(chunks.resolve("part1/chunk0"), chunks.resolve("part0/chunk0"));
        Files.copy(
                graph.resolve(EDGE + "unordered_by_dest/edge_count1"),
                graph.resolve(EDGE + "unordered_by_dest/edge_count0"),
                StandardCopyOption.REPLACE_EXISTING);
        UnorderedEdgeReader edges =
                open(graph)
                        .unorderedEdges("person", "knows", "person", AdjListType.unordered_by_dest);

        IllegalArgumentException failure =
                assertThrows(IllegalArgumentException.class, () -> rows(edges.scanEdges()));

        assertTrue(failure.getMessage(), failure.getMessage().contains("partition 0"));
        assertTrue(failure.getMessage(), failure.getMessage().contains("unordered_by_dest"));
    }

    @Test
    public void rejectsOrderedAndUndeclaredLayouts() throws Exception {
        GraphReader reader = open(GraphReaderFixtureTest.FIXTURE);

        for (AdjListType layout :
                List.of(
                        AdjListType.ordered_by_source,
                        AdjListType.ordered_by_dest,
                        AdjListType.unordered_by_dest)) {
            IllegalArgumentException failure =
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> reader.unorderedEdges("person", "knows", "person", layout));
            assertTrue(failure.getMessage(), failure.getMessage().contains(layout.name()));
        }
        assertThrows(
                NullPointerException.class,
                () -> reader.unorderedEdges("person", "knows", "person", null));
    }

    @Test
    public void rejectsPartitionsAndPropertiesThatDoNotExist() throws Exception {
        UnorderedEdgeReader edges = bySource(GraphReaderFixtureTest.FIXTURE);

        assertThrows(IllegalArgumentException.class, () -> edges.scanPartition(-1, List.of()));
        assertThrows(IllegalArgumentException.class, () -> edges.scanPartition(10, List.of()));
        assertThrows(IllegalArgumentException.class, () -> edges.scanEdges(List.of("missing")));
        assertThrows(
                IllegalArgumentException.class, () -> edges.scanPartition(0, List.of("missing")));
        assertTrue(physicalReader.requests.isEmpty());
    }

    @Test
    public void rejectsUndeclaredPropertiesBeforeReadingAnyCountFile() throws Exception {
        for (String file : List.of("ldbc_sample.graph.yml", "person.vertex.yml", EDGE_YAML)) {
            Files.copy(GraphReaderFixtureTest.FIXTURE.resolve(file), graph.resolve(file));
        }
        GraphReader reader = open(graph);
        List<String> missing = List.of("missing");

        assertThrows(IllegalArgumentException.class, () -> bySource(graph).scanEdges(missing));
        assertThrows(
                IllegalArgumentException.class, () -> bySource(graph).scanPartition(0, missing));
        assertThrows(
                IllegalArgumentException.class,
                () -> reader.edge("person", "knows", "person").scanEdges(missing));
        assertThrows(
                IllegalArgumentException.class,
                () -> reader.incomingEdges("person", "knows", "person").scanEdges(missing));
        assertThrows(IOException.class, () -> bySource(graph).scanEdges());
    }

    private void copyDestinationLayoutAsUnordered() throws IOException {
        Path canonical = GraphReaderFixtureTest.FIXTURE;
        for (String file : List.of("ldbc_sample.graph.yml", "person.vertex.yml")) {
            Files.copy(canonical.resolve(file), graph.resolve(file));
        }
        String yaml =
                new String(
                        Files.readAllBytes(canonical.resolve(EDGE_YAML)), StandardCharsets.UTF_8);
        String unordered =
                yaml.replace(
                        "  - ordered: true\n    aligned_by: dst",
                        "  - ordered: false\n    aligned_by: dst");
        assertNotEquals(yaml, unordered);
        Files.write(graph.resolve(EDGE_YAML), unordered.getBytes(StandardCharsets.UTF_8));
        Path source = canonical.resolve(EDGE + "ordered_by_dest");
        Path target = graph.resolve(EDGE + "unordered_by_dest");
        try (Stream<Path> files = Files.walk(source)) {
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                Path relative = source.relativize(file);
                if (!relative.startsWith("offset")) {
                    Path copy = target.resolve(relative.toString());
                    Files.createDirectories(copy.getParent());
                    Files.copy(file, copy);
                }
            }
        }
    }

    private UnorderedEdgeReader bySource(Path directory) throws IOException {
        return open(directory)
                .unorderedEdges("person", "knows", "person", AdjListType.unordered_by_source);
    }

    private GraphReader open(Path directory) throws IOException {
        return GraphReader.open(
                directory.resolve("ldbc_sample.graph.yml").toUri(),
                new LocalFileSystemStringGraphInfoLoader(),
                new LocalStorage(),
                physicalReader);
    }

    private static List<String> rows(EdgeCursor cursor) throws IOException {
        List<String> rows = new ArrayList<>();
        try (EdgeCursor open = cursor) {
            while (open.next()) {
                rows.add(row(open.edge()));
            }
        }
        return rows;
    }

    private static String row(GraphEdge edge) {
        return edge.source() + "->" + edge.destination() + " " + edge.properties();
    }

    private static List<String> sorted(List<String> rows) {
        List<String> copy = new ArrayList<>(rows);
        Collections.sort(copy);
        return copy;
    }
}
