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

package org.apache.graphar.writer;

import static org.apache.graphar.writer.TestGraphs.STORAGE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.Cardinality;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.io.parquet.ParquetPhysicalWriter;
import org.apache.graphar.reader.GraphReader;
import org.apache.graphar.reader.GraphVertex;
import org.apache.graphar.reader.VertexCursor;
import org.apache.graphar.reader.VertexReader;
import org.apache.graphar.validator.DatasetValidator;
import org.apache.graphar.validator.ValidationReport;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Writes vertex chunks of the canonical {@code person} type and of small hand-built types, and
 * reads them back.
 */
public class GraphWriterVertexTest {
    private static final Path FIXTURE = Path.of("..", "..", "testing", "ldbc_sample", "parquet");
    private static final List<String> PERSON_PROPERTIES =
            List.of("id", "firstName", "lastName", "gender", "feature");
    private static final Property ID = new Property("id", DataType.INT64, true, false);
    private static final Property NAME = new Property("name", DataType.STRING, false, true);
    private static final Property TAGS =
            new Property("tags", DataType.listOf(DataType.INT32), false, true);

    @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    private static GraphInfo fixtureGraph() throws IOException {
        return new LocalFileSystemStringGraphInfoLoader()
                .loadGraphInfo(FIXTURE.resolve("ldbc_sample_with_feature.graph.yml").toUri());
    }

    private static VertexInfo tiny() {
        return new VertexInfo(
                "item",
                4,
                List.of(TestGraphs.group("id/", ID), TestGraphs.group("name_tags/", NAME, TAGS)),
                URI.create("vertex/item/"),
                "gar/v1");
    }

    private static VertexInfo itemOf(PropertyGroup... groups) {
        return new VertexInfo(
                "item", 4, Arrays.asList(groups), URI.create("vertex/item/"), "gar/v1");
    }

    private static Map<String, Object> row(String first, Object a, String second, Object b) {
        Map<String, Object> vertex = new LinkedHashMap<>();
        vertex.put(first, a);
        vertex.put(second, b);
        return vertex;
    }

    private static GraphInfo graphOf(VertexInfo vertexInfo, Path root) {
        return new GraphInfo(
                "tiny",
                Map.of(URI.create("item.vertex.yml"), vertexInfo),
                Map.of(),
                root.toUri(),
                "gar/v1");
    }

    private static Map<String, Object> item(Object id, Object name, Object tags) {
        Map<String, Object> vertex = new LinkedHashMap<>();
        vertex.put("id", id);
        vertex.put("name", name);
        vertex.put("tags", tags);
        return vertex;
    }

    private static List<Map<String, Object>> items(int count) {
        List<Map<String, Object>> items = new ArrayList<>();
        for (int index = 0; index < count; index++) {
            items.add(
                    item(
                            1000L + index,
                            index % 3 == 0 ? null : "n" + index,
                            index % 2 == 0 ? Arrays.asList(index, index + 1) : null));
        }
        return items;
    }

    private static List<Map<String, Object>> scan(VertexReader reader, List<String> properties)
            throws IOException {
        List<Map<String, Object>> vertices = new ArrayList<>();
        try (VertexCursor cursor = reader.scan(properties)) {
            long expected = 0;
            while (cursor.next()) {
                GraphVertex vertex = cursor.vertex();
                assertEquals(expected++, vertex.id());
                vertices.add(new LinkedHashMap<>(vertex.properties()));
            }
        }
        return vertices;
    }

    private static VertexReader reader(GraphInfo graph, Path root, String type) {
        return new GraphReader(graph, root.toUri(), STORAGE, new ParquetPhysicalReader(STORAGE))
                .vertex(type);
    }

    private GraphWriter writer(GraphInfo graph, Path root, WriteMode mode) {
        return new GraphWriter(
                graph, root.toUri(), STORAGE, new ParquetPhysicalWriter(STORAGE), mode);
    }

    @Test
    public void rewritesTheCanonicalPersonType() throws Exception {
        GraphInfo graph = fixtureGraph();
        List<Map<String, Object>> original =
                scan(
                        reader(graph, FIXTURE.toAbsolutePath().normalize(), "person"),
                        PERSON_PROPERTIES);
        assertEquals(903, original.size());
        assertTrue(original.get(0).get("feature") instanceof List);
        Path root = temporaryFolder.newFolder().toPath();

        long written = TestGraphs.writer(graph, root).writeVertices("person", original.iterator());

        assertEquals(903L, written);
        assertEquals(903L, TestGraphs.control(root.resolve("vertex/person/vertex_count")));
        assertEquals(original, scan(reader(graph, root, "person"), PERSON_PROPERTIES));
        for (String group : List.of("id", "firstName_lastName_gender", "feature")) {
            for (int chunk = 0; chunk < 10; chunk++) {
                List<List<Object>> rows =
                        TestGraphs.rows(root.resolve("vertex/person/" + group + "/chunk" + chunk));
                assertEquals(chunk < 9 ? 100 : 3, rows.size());
                assertEquals(chunk * 100L, rows.get(0).get(0));
            }
            assertFalse(Files.exists(root.resolve("vertex/person/" + group + "/chunk10")));
        }
    }

    @Test
    public void keepsChunkBoundariesAndTheLastPartialChunk() throws Exception {
        for (int count : new int[] {1, 3, 4, 5, 8, 9}) {
            Path root = temporaryFolder.newFolder().toPath();
            GraphInfo graph = graphOf(tiny(), root);
            List<Map<String, Object>> expected = items(count);

            assertEquals(
                    count,
                    TestGraphs.writer(graph, root).writeVertices("item", expected.iterator()));

            assertEquals(
                    expected, scan(reader(graph, root, "item"), List.of("id", "name", "tags")));
            long chunks = (count + 3) / 4;
            assertTrue(Files.exists(root.resolve("vertex/item/id/chunk" + (chunks - 1))));
            assertFalse(Files.exists(root.resolve("vertex/item/id/chunk" + chunks)));
            assertEquals(
                    count - 4 * (chunks - 1),
                    TestGraphs.rows(root.resolve("vertex/item/name_tags/chunk" + (chunks - 1)))
                            .size());
        }
    }

    @Test
    public void writesAnEmptyVertexTypeAsCountOnly() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph = graphOf(tiny(), root);

        assertEquals(
                0L,
                TestGraphs.writer(graph, root)
                        .writeVertices("item", Collections.<Map<String, Object>>emptyIterator()));

        assertEquals(List.of("vertex/item/vertex_count"), TestGraphs.files(root));
        assertEquals(0L, TestGraphs.control(root.resolve("vertex/item/vertex_count")));
    }

    @Test
    public void rejectsValuesThatDoNotMatchTheDeclaration() throws Exception {
        Map<String, Object> missing = item(1L, "a", null);
        missing.remove("name");
        Map<String, Object> unknown = item(1L, "a", null);
        unknown.put("extra", 1);
        List<Map<String, Object>> bad =
                Arrays.asList(
                        missing,
                        unknown,
                        item(null, "a", null),
                        item("one", "a", null),
                        item(1L, 5, null),
                        item(1L, "a", "not a list"),
                        item(1L, "a", Arrays.asList(1, null)),
                        item(1L, "a", List.of("x")),
                        null);
        for (Map<String, Object> vertex : bad) {
            Path root = temporaryFolder.newFolder().toPath();
            GraphWriter writer = TestGraphs.writer(graphOf(tiny(), root), root);
            Iterator<Map<String, Object>> input = Arrays.asList(vertex).iterator();

            assertThrows(IllegalArgumentException.class, () -> writer.writeVertices("item", input));
            assertFalse(Files.exists(root.resolve("vertex/item/vertex_count")));
        }
    }

    @Test
    public void publishesNoCountWhenTheInputFailsMidway() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphWriter writer = TestGraphs.writer(graphOf(tiny(), root), root);
        List<Map<String, Object>> vertices = items(6);
        Iterator<Map<String, Object>> failing =
                new Iterator<Map<String, Object>>() {
                    private int next;

                    @Override
                    public boolean hasNext() {
                        return true;
                    }

                    @Override
                    public Map<String, Object> next() {
                        if (next == vertices.size()) {
                            throw new IllegalStateException("input broke");
                        }
                        return vertices.get(next++);
                    }
                };

        assertThrows(IllegalStateException.class, () -> writer.writeVertices("item", failing));

        assertFalse(Files.exists(root.resolve("vertex/item/vertex_count")));
    }

    @Test
    public void refusesAnExistingTypeUnlessOverwriting() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph = graphOf(tiny(), root);
        TestGraphs.writer(graph, root).writeVertices("item", items(5).iterator());

        assertThrows(
                FileAlreadyExistsException.class,
                () -> TestGraphs.writer(graph, root).writeVertices("item", items(2).iterator()));
        assertEquals(5L, TestGraphs.control(root.resolve("vertex/item/vertex_count")));

        assertEquals(
                2L,
                writer(graph, root, WriteMode.OVERWRITE)
                        .writeVertices("item", items(2).iterator()));
        assertEquals(2L, TestGraphs.control(root.resolve("vertex/item/vertex_count")));
        assertEquals(items(2), scan(reader(graph, root, "item"), List.of("id", "name", "tags")));
    }

    @Test
    public void writesListAndSetCardinalityAsLists() throws Exception {
        for (Cardinality cardinality : List.of(Cardinality.LIST, Cardinality.SET)) {
            Path root = temporaryFolder.newFolder().toPath();
            Property emails = new Property("emails", DataType.STRING, cardinality, false, true);
            GraphInfo graph =
                    graphOf(
                            itemOf(TestGraphs.group("id/", ID), TestGraphs.group("m/", emails)),
                            root);
            List<Map<String, Object>> expected =
                    List.of(
                            row("id", 1L, "emails", List.of("a", "b")),
                            row("id", 2L, "emails", List.of()),
                            row("id", 3L, "emails", null));

            TestGraphs.writer(graph, root).writeVertices("item", expected.iterator());

            assertEquals(expected, scan(reader(graph, root, "item"), List.of("id", "emails")));
            ValidationReport report =
                    new DatasetValidator(STORAGE, new ParquetPhysicalReader(STORAGE))
                            .validate(graph, root.toUri());
            assertTrue(report.toString(), report.isValid());
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            writer(graph, root, WriteMode.OVERWRITE)
                                    .writeVertices(
                                            "item",
                                            List.of(row("id", 1L, "emails", "a")).iterator()));
        }
    }

    @Test
    public void snapshotsListsThatTheInputReuses() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph = graphOf(tiny(), root);
        List<Object> reused = new ArrayList<>();
        Iterator<Map<String, Object>> input =
                new Iterator<Map<String, Object>>() {
                    private int next;

                    @Override
                    public boolean hasNext() {
                        return next < 6;
                    }

                    @Override
                    public Map<String, Object> next() {
                        reused.clear();
                        reused.add(next);
                        return item((long) next, "n" + next++, reused);
                    }
                };

        TestGraphs.writer(graph, root).writeVertices("item", input);

        List<Map<String, Object>> written =
                scan(reader(graph, root, "item"), List.of("id", "tags"));
        assertEquals(6, written.size());
        for (int index = 0; index < 6; index++) {
            assertEquals(List.of(index), written.get(index).get("tags"));
        }
    }

    @Test
    public void rejectsPropertyGroupsThatShareAPathBeforeWriting() throws Exception {
        for (String prefix : List.of("same/", "./same/", "x/../same/")) {
            Path root = temporaryFolder.newFolder().toPath();
            GraphInfo graph =
                    graphOf(
                            itemOf(TestGraphs.group("same/", ID), TestGraphs.group(prefix, NAME)),
                            root);

            IllegalArgumentException error =
                    assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    writer(graph, root, WriteMode.OVERWRITE)
                                            .writeVertices(
                                                    "item",
                                                    List.of(row("id", 1L, "name", "a"))
                                                            .iterator()));

            assertTrue(error.getMessage(), error.getMessage().contains("same/chunk0"));
            assertEquals(List.of(), TestGraphs.files(root));
        }
    }

    @Test
    public void rejectsVertexTypesThatShareAPathBeforeWriting() throws Exception {
        String[][] cases = {
            {"same/", "id/", "same/", "id/", "same/vertex_count"},
            {"same/", "id/", "x/../same/", "name/", "same/vertex_count"},
            {"", "id/", "", "id/", "vertex_count"},
            {"a/", "b/id/", "a/b/", "id/", "a/b/id/chunk0"}
        };
        for (String[] item : cases) {
            for (WriteMode mode : List.of(WriteMode.CREATE_NEW, WriteMode.OVERWRITE)) {
                Path root = temporaryFolder.newFolder().toPath();
                GraphInfo graph =
                        new GraphInfo(
                                "tiny",
                                List.of(
                                        typeOf("person", item[0], TestGraphs.group(item[1], ID)),
                                        typeOf("item", item[2], TestGraphs.group(item[3], ID))),
                                List.of(),
                                root.toUri(),
                                "gar/v1");
                for (String type : List.of("person", "item")) {
                    IllegalArgumentException error =
                            assertThrows(
                                    IllegalArgumentException.class,
                                    () ->
                                            writer(graph, root, mode)
                                                    .writeVertices(
                                                            type,
                                                            List.of(
                                                                            Map.<String, Object>of(
                                                                                    "id", 1L))
                                                                    .iterator()));

                    assertTrue(error.getMessage(), error.getMessage().contains(item[4]));
                    assertTrue(error.getMessage(), error.getMessage().contains("'person'"));
                    assertTrue(error.getMessage(), error.getMessage().contains("'item'"));
                    assertEquals(List.of(), TestGraphs.files(root));
                }
            }
        }
    }

    @Test
    public void writesATypeNextToAnInvalidOne() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph =
                new GraphInfo(
                        "tiny",
                        List.of(
                                typeOf("person", "person/", TestGraphs.group("id/", ID)),
                                typeOf("item", null, TestGraphs.group("id/", ID))),
                        List.of(),
                        root.toUri(),
                        "gar/v1");

        assertEquals(
                1L,
                TestGraphs.writer(graph, root)
                        .writeVertices(
                                "person", List.of(Map.<String, Object>of("id", 1L)).iterator()));
    }

    private static VertexInfo typeOf(String type, String prefix, PropertyGroup group) {
        return new VertexInfo(
                type, 4, List.of(group), prefix == null ? null : URI.create(prefix), "gar/v1");
    }

    @Test
    public void rejectsAnUndeclaredVertexType() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphWriter writer = TestGraphs.writer(graphOf(tiny(), root), root);

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        writer.writeVertices(
                                "missing", Collections.<Map<String, Object>>emptyIterator()));
    }
}
