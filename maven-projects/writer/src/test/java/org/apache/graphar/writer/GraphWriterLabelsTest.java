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
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.reader.GraphReader;
import org.apache.graphar.reader.GraphVertex;
import org.apache.graphar.reader.VertexCursor;
import org.apache.graphar.reader.VertexReader;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Writes vertex labels and compares them with the label chunks of the testing data. */
public class GraphWriterLabelsTest {
    private static final Path LDBC = Path.of("..", "..", "testing", "ldbc", "parquet");
    private static final List<String> ORGANISATION_PROPERTIES = List.of("name", "url", "id");
    private static final Property ID = new Property("id", DataType.INT64, true, false);

    @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    private static VertexInfo item(List<String> labels, PropertyGroup... groups) {
        return new VertexInfo(
                "item", 4, Arrays.asList(groups), labels, URI.create("vertex/item/"), "gar/v1");
    }

    private static VertexInfo item(String... labels) {
        return item(Arrays.asList(labels), TestGraphs.group("id/", ID));
    }

    private static GraphInfo graphOf(VertexInfo vertexInfo, Path root) {
        return new GraphInfo(
                "tiny",
                Map.of(URI.create("item.vertex.yml"), vertexInfo),
                Map.of(),
                root.toUri(),
                "gar/v1");
    }

    private static VertexRecord vertex(long id, String... labels) {
        return new VertexRecord(Map.of("id", id), Arrays.asList(labels));
    }

    private static VertexReader reader(GraphInfo graph, Path root, String type) {
        return new GraphReader(graph, root.toUri(), STORAGE, new ParquetPhysicalReader(STORAGE))
                .vertex(type);
    }

    private static List<VertexRecord> scan(VertexReader reader, List<String> properties)
            throws IOException {
        List<VertexRecord> vertices = new ArrayList<>();
        try (VertexCursor cursor =
                reader.scan(0, reader.vertexCount(), properties, reader.vertexInfo().getLabels())) {
            while (cursor.next()) {
                GraphVertex vertex = cursor.vertex();
                vertices.add(new VertexRecord(vertex.properties(), vertex.labels()));
            }
        }
        return vertices;
    }

    private void rejects(VertexInfo info, VertexRecord... vertices) throws IOException {
        Path root = temporaryFolder.newFolder().toPath();
        GraphWriter writer = TestGraphs.writer(graphOf(info, root), root);

        assertThrows(
                IllegalArgumentException.class,
                () -> writer.writeVertexRecords("item", Arrays.asList(vertices).iterator()));

        assertEquals(List.of(), TestGraphs.files(root));
    }

    @Test
    public void rewritesTheLabelsOfTheLdbcOrganisations() throws Exception {
        GraphInfo graph =
                new LocalFileSystemStringGraphInfoLoader()
                        .loadGraphInfo(LDBC.resolve("ldbc.graph.yml").toUri());
        List<VertexRecord> original =
                scan(
                        reader(graph, LDBC.toAbsolutePath().normalize(), "organisation"),
                        ORGANISATION_PROPERTIES);
        assertEquals(7955, original.size());
        Path root = temporaryFolder.newFolder().toPath();

        long written =
                TestGraphs.writer(graph, root)
                        .writeVertexRecords("organisation", original.iterator());

        assertEquals(7955L, written);
        int carried = 0;
        for (int chunk = 0; chunk < 2; chunk++) {
            String labels = "vertex/organisation/labels/chunk" + chunk;
            List<List<Object>> expected = TestGraphs.rows(LDBC.resolve(labels));
            assertEquals(chunk == 0 ? 4096 : 3859, expected.size());
            assertEquals(expected, TestGraphs.rows(root.resolve(labels)));
            for (List<Object> row : expected) {
                carried += row.contains(true) ? 1 : 0;
            }
        }
        assertTrue(carried > 0);
        assertFalse(Files.exists(root.resolve("vertex/organisation/labels/chunk2")));
        List<VertexRecord> reread =
                scan(reader(graph, root, "organisation"), ORGANISATION_PROPERTIES);
        assertEquals(original.size(), reread.size());
        for (int index = 0; index < original.size(); index++) {
            assertEquals(original.get(index).properties(), reread.get(index).properties());
            assertEquals(original.get(index).labels(), reread.get(index).labels());
        }
    }

    @Test
    public void writesOneColumnPerDeclaredLabelInDeclaredOrder() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph = graphOf(item("b", "a"), root);
        List<VertexRecord> vertices =
                List.of(
                        vertex(10, "a"),
                        vertex(11),
                        vertex(12, "a", "b"),
                        vertex(13, "b", "b"),
                        vertex(14, "b"));

        TestGraphs.writer(graph, root).writeVertexRecords("item", vertices.iterator());

        assertEquals(
                List.of(
                        List.of(false, true),
                        List.of(false, false),
                        List.of(true, true),
                        List.of(true, false)),
                TestGraphs.rows(root.resolve("vertex/item/labels/chunk0")));
        assertEquals(
                List.of(List.of(true, false)),
                TestGraphs.rows(root.resolve("vertex/item/labels/chunk1")));
        assertEquals(Set.of("a", "b"), reader(graph, root, "item").labels(2));
    }

    @Test
    public void writesATypeWithoutLabelsFromRecords() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph = graphOf(item(), root);

        TestGraphs.writer(graph, root).writeVertexRecords("item", List.of(vertex(1)).iterator());

        assertEquals(
                Set.of("vertex/item/id/chunk0", "vertex/item/vertex_count"),
                new HashSet<>(TestGraphs.files(root)));
    }

    @Test
    public void writesNoLabelChunkForAnEmptyType() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph = graphOf(item("a"), root);

        TestGraphs.writer(graph, root)
                .writeVertexRecords("item", List.<VertexRecord>of().iterator());

        assertEquals(List.of("vertex/item/vertex_count"), TestGraphs.files(root));
    }

    @Test
    public void rejectsMapsForATypeWithLabels() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphWriter writer = TestGraphs.writer(graphOf(item("a"), root), root);
        List<Map<String, Object>> vertices = List.of(Map.of("id", 1L));

        IllegalArgumentException failure =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> writer.writeVertices("item", vertices.iterator()));

        assertTrue(failure.getMessage(), failure.getMessage().contains("[a]"));
        assertEquals(List.of(), TestGraphs.files(root));
    }

    @Test
    public void rejectsBadLabels() throws Exception {
        rejects(item("a"), vertex(1, "b"));
        rejects(item("a"), vertex(1, "a", null));
        rejects(item(), vertex(1, "a"));
        rejects(item("a"), (VertexRecord) null);
        rejects(item("a", "a"), vertex(1, "a"));
        rejects(item(List.of("a"), TestGraphs.group("labels/", ID)), vertex(1, "a"));
    }

    @Test
    public void recordsDoNotFollowLaterChangesOfTheInput() {
        List<Object> tags = new ArrayList<>(List.of(1));
        Map<String, Object> properties = new HashMap<>(Map.of("tags", tags));
        List<String> labels = new ArrayList<>(List.of("a"));
        VertexRecord vertex = new VertexRecord(properties, labels);

        tags.add(2);
        properties.put("other", 1);
        labels.add("b");

        assertEquals(Map.of("tags", List.of(1)), vertex.properties());
        assertEquals(Set.of("a"), vertex.labels());
    }
}
