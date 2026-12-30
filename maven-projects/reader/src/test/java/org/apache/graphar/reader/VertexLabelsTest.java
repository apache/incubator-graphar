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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnRef;
import org.apache.graphar.io.ReadRequest;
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
 * Reads the labels of {@code testing/ldbc/parquet}, written by the C++ implementation, and compares
 * them with values read independently through Arrow C++.
 *
 * <p>Reads of a part of a chunk need a Parquet Offset Index, which the canonical Arrow C++ chunks
 * lack, so they run on a copy rewritten by {@link ParquetPhysicalWriter}. Scans run on the
 * canonical files.
 */
public class VertexLabelsTest {
    private static final Path FIXTURE = Path.of("..", "..", "testing", "ldbc", "parquet");
    private static final String VERTICES = "vertex/organisation/";
    private static final long VERTEX_COUNT = 7955;
    private static final long CHUNK_SIZE = 4096;
    private static Path copy;

    private final CapturingPhysicalReader physicalReader =
            new CapturingPhysicalReader(new ParquetPhysicalReader(new LocalStorage()));

    @BeforeClass
    public static void rewriteCanonicalVerticesWithOffsetIndexes() throws IOException {
        copy = Files.createTempDirectory("graphar-reader-labels-");
        try (Stream<Path> files = Files.list(FIXTURE)) {
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                Files.copy(file, copy.resolve(file.getFileName().toString()));
            }
        }
        Files.createDirectories(copy.resolve(VERTICES));
        Files.copy(
                FIXTURE.resolve(VERTICES + "vertex_count"),
                copy.resolve(VERTICES + "vertex_count"));
        for (String group : List.of("labels", "name_url_id")) {
            for (String chunk : List.of("chunk0", "chunk1")) {
                String file = VERTICES + group + "/" + chunk;
                rewrite(FIXTURE.resolve(file), copy.resolve(file));
            }
        }
    }

    @AfterClass
    public static void deleteCopy() throws IOException {
        try (Stream<Path> files = Files.walk(copy)) {
            for (Path file : files.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
                Files.delete(file);
            }
        }
    }

    @Test
    public void scansEveryLabelOfTheCanonicalFiles() throws Exception {
        VertexReader organisations = organisations(FIXTURE);
        List<String> labels = organisations.vertexInfo().getLabels();
        assertEquals(List.of("university", "company", "public"), labels);

        Map<String, Integer> counts = new TreeMap<>();
        List<Long> publicOnes = new ArrayList<>();
        long rows = 0;
        try (VertexCursor cursor = organisations.scan(0, VERTEX_COUNT, List.of("name"), labels)) {
            while (cursor.next()) {
                GraphVertex vertex = cursor.vertex();
                assertEquals(rows++, vertex.id());
                vertex.labels().forEach(label -> counts.merge(label, 1, Integer::sum));
                if (vertex.labels().contains("public")) {
                    publicOnes.add(vertex.id());
                }
                if (vertex.id() == 0) {
                    assertEquals("Kam_Air", vertex.property("name"));
                    assertEquals(List.of("company", "public"), new ArrayList<>(vertex.labels()));
                }
                if (vertex.id() == VERTEX_COUNT - 1) {
                    assertEquals("Nkrumah_University", vertex.property("name"));
                    assertEquals(Set.of("university"), vertex.labels());
                }
            }
        }

        assertEquals(VERTEX_COUNT, rows);
        assertEquals(Map.of("university", 6380, "company", 1575, "public", 10), counts);
        assertEquals(
                List.of(0L, 10L, 25L, 35L, 128L, 5905L, 5908L, 5943L, 5981L, 5996L), publicOnes);
    }

    @Test
    public void readsLabelsAcrossAChunkBoundaryWithoutTouchingProperties() throws Exception {
        List<Set<String>> labels = new ArrayList<>();
        try (VertexCursor cursor =
                organisations(copy)
                        .scan(
                                CHUNK_SIZE - 1,
                                CHUNK_SIZE + 1,
                                List.of(),
                                List.of("company", "university"))) {
            while (cursor.next()) {
                assertEquals(CHUNK_SIZE - 1 + labels.size(), cursor.vertex().id());
                assertTrue(cursor.vertex().properties().isEmpty());
                labels.add(cursor.vertex().labels());
            }
        }

        assertEquals(List.of(Set.of("university"), Set.of("university")), labels);
        assertEquals(2, physicalReader.requests.size());
        for (int chunk = 0; chunk < 2; chunk++) {
            ReadRequest request = physicalReader.requests.get(chunk);
            assertTrue(request.uri().getPath().endsWith(VERTICES + "labels/chunk" + chunk));
            assertEquals(
                    List.of(ColumnRef.of("university"), ColumnRef.of("company")),
                    request.projection().columns());
            assertEquals(
                    1,
                    request.rowRange().orElseThrow().endExclusive()
                            - request.rowRange().orElseThrow().startInclusive());
        }
    }

    @Test
    public void aLabelThatWasNotSelectedIsNotReported() throws Exception {
        try (VertexCursor cursor =
                organisations(copy).scan(0, 1, List.of("id"), List.of("company"))) {
            assertTrue(cursor.next());
            assertEquals(Set.of("company"), cursor.vertex().labels());
            assertEquals(Map.of("id", 0L), cursor.vertex().properties());
            assertFalse(cursor.next());
        }
        try (VertexCursor cursor = organisations(copy).scan(0, 1, List.of("id"))) {
            assertTrue(cursor.next());
            assertTrue(cursor.vertex().labels().isEmpty());
        }
    }

    @Test
    public void looksUpTheLabelsOfOneVertex() throws Exception {
        VertexReader organisations = organisations(copy);

        assertEquals(Set.of("company", "public"), organisations.labels(0));
        assertEquals(Set.of("company"), organisations.labels(1));
        assertEquals(Set.of("university"), organisations.labels(VERTEX_COUNT - 1));
        assertEquals(3, physicalReader.requests.size());
        assertThrows(IllegalArgumentException.class, () -> organisations.labels(-1));
        assertThrows(IllegalArgumentException.class, () -> organisations.labels(VERTEX_COUNT));
    }

    @Test
    public void aVertexTypeWithoutLabelsHasNoneAndOpensNoChunk() throws Exception {
        VertexReader persons = open(FIXTURE).vertex("person");

        assertTrue(persons.vertexInfo().getLabels().isEmpty());
        assertTrue(persons.labels(0).isEmpty());
        assertTrue(physicalReader.requests.isEmpty());
        assertThrows(IllegalStateException.class, () -> persons.vertexInfo().getLabelChunkUri(0));
    }

    @Test
    public void rejectsLabelsThatCannotBeSelected() throws Exception {
        VertexReader organisations = organisations(FIXTURE);

        for (List<String> labels :
                List.of(
                        List.of("missing"),
                        List.of("company", "company"),
                        List.of(" "),
                        Arrays.asList("company", null))) {
            assertThrows(
                    IllegalArgumentException.class,
                    () -> organisations.scan(0, 1, List.of(), labels));
        }
        assertThrows(NullPointerException.class, () -> organisations.scan(0, 1, List.of(), null));
        assertTrue(physicalReader.requests.isEmpty());
    }

    @Test
    public void rejectsALabelChunkThatIsShorterThanItsVertexChunk() throws Exception {
        Path damaged = Files.createTempDirectory("graphar-reader-labels-short-");
        try {
            try (Stream<Path> files = Files.walk(copy)) {
                for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                    Path target = damaged.resolve(copy.relativize(file).toString());
                    Files.createDirectories(target.getParent());
                    Files.copy(file, target);
                }
            }
            Files.delete(damaged.resolve(VERTICES + "labels/chunk0"));
            Files.copy(
                    copy.resolve(VERTICES + "labels/chunk1"),
                    damaged.resolve(VERTICES + "labels/chunk0"));

            assertThrows(
                    IllegalArgumentException.class,
                    () -> {
                        try (VertexCursor cursor =
                                organisations(damaged)
                                        .scan(0, CHUNK_SIZE, List.of("id"), List.of("company"))) {
                            while (cursor.next()) {
                                cursor.vertex();
                            }
                        }
                    });
        } finally {
            try (Stream<Path> files = Files.walk(damaged)) {
                for (Path file :
                        files.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
                    Files.delete(file);
                }
            }
        }
    }

    @Test
    public void verticesWithDifferentLabelsAreNotEqual() {
        GraphVertex vertex = new GraphVertex(3, Map.of(), List.of("company"));

        assertEquals(vertex, new GraphVertex(3, Map.of(), List.of("company")));
        assertEquals(
                vertex.hashCode(), new GraphVertex(3, Map.of(), List.of("company")).hashCode());
        assertNotEquals(vertex, new GraphVertex(3, Map.of()));
        assertTrue(vertex.toString().contains("company"));
        assertThrows(UnsupportedOperationException.class, () -> vertex.labels().clear());
    }

    private VertexReader organisations(Path directory) throws IOException {
        return open(directory).vertex("organisation");
    }

    private GraphReader open(Path directory) throws IOException {
        return GraphReader.open(
                directory.resolve("ldbc.graph.yml").toUri(),
                new LocalFileSystemStringGraphInfoLoader(),
                new LocalStorage(),
                physicalReader);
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
