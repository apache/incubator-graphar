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

import static org.apache.graphar.writer.TestGraphs.BY_DEST;
import static org.apache.graphar.writer.TestGraphs.BY_SOURCE;
import static org.apache.graphar.writer.TestGraphs.edgeOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.graphar.info.AdjacentList;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.info.type.Cardinality;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.parquet.ParquetPhysicalWriter;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Inputs the writer must refuse explicitly, before it publishes anything. */
public class GraphWriterRejectionTest {
    private static final long VERTICES = 8;
    private static final Property WEIGHT = new Property("weight", DataType.DOUBLE, false, true);

    @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    private final EdgeInfo edgeInfo =
            TestGraphs.edge(
                    3,
                    4,
                    TestGraphs.group(
                            "scalars/",
                            new Property("weight", DataType.DOUBLE, false, false),
                            new Property("count", DataType.INT32, false, true)),
                    TestGraphs.group(
                            "lists/",
                            new Property("scores", DataType.listOf(DataType.INT64), false, true),
                            new Property("tags", DataType.listOf(DataType.STRING), false, true)));

    private static EdgeRecord valid(long source, long destination) {
        return edgeOf(
                source,
                destination,
                "weight",
                1.0,
                "count",
                1,
                "scores",
                List.of(1L),
                "tags",
                List.of("a"));
    }

    private static EdgeRecord with(String key, Object value) {
        EdgeRecord valid = valid(1, 2);
        java.util.Map<String, Object> properties =
                new java.util.LinkedHashMap<>(valid.properties());
        properties.put(key, value);
        return new EdgeRecord(1, 2, properties);
    }

    private void rejects(EdgeInfo info, AdjListType layout, EdgeRecord... edges) throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        Path work = temporaryFolder.newFolder().toPath();
        GraphWriter writer = TestGraphs.writer(TestGraphs.graph(info, root.toUri()), root);

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        writer.writeEdges(
                                info,
                                layout,
                                VERTICES,
                                Arrays.asList(edges).iterator(),
                                EdgeWriteOptions.defaults().withWorkDirectory(work)));

        assertEquals(List.of(), TestGraphs.files(root));
        assertEquals(0, java.nio.file.Files.list(work).count());
    }

    private void rejects(AdjListType layout, EdgeRecord... edges) throws Exception {
        rejects(edgeInfo, layout, edges);
    }

    @Test
    public void rejectsChunksThatShareAPathBeforeWriting() throws Exception {
        Property weight = new Property("weight", DataType.DOUBLE, false, true);
        Property since = new Property("since", DataType.INT64, false, true);
        List<EdgeInfo> shared =
                List.of(
                        TestGraphs.edge(
                                3,
                                4,
                                TestGraphs.group("same/", weight),
                                TestGraphs.group("./same/", since)),
                        TestGraphs.edge(3, 4, TestGraphs.group("adj_list/", weight, since)));
        for (EdgeInfo info : shared) {
            Path root = temporaryFolder.newFolder().toPath();
            GraphWriter writer =
                    new GraphWriter(
                            TestGraphs.graph(info, root.toUri()),
                            root.toUri(),
                            TestGraphs.STORAGE,
                            new ParquetPhysicalWriter(TestGraphs.STORAGE),
                            WriteMode.OVERWRITE);

            IllegalArgumentException error =
                    assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    writer.writeEdges(
                                            info,
                                            AdjListType.ordered_by_source,
                                            VERTICES,
                                            List.of(edgeOf(1, 2, "weight", 0.5, "since", 3L))
                                                    .iterator(),
                                            EdgeWriteOptions.defaults()));

            assertTrue(error.getMessage(), error.getMessage().contains("write the same file"));
            assertEquals(List.of(), TestGraphs.files(root));
        }
    }

    @Test
    public void rejectsEdgeTypesThatShareAPathBeforeWriting() throws Exception {
        EdgeInfo[][] cases = {
            {edgeType("knows", "same/", "by_source/"), edgeType("likes", "same/", "by_source/")},
            {
                edgeType("knows", "same/", "by_source/"),
                edgeType("likes", "x/../same/", "by_source/")
            },
            {edgeType("knows", "./", "by_source/"), edgeType("likes", "x/../", "by_source/")},
            {
                edgeType("knows", "a/", "by_source/", TestGraphs.group("b/adj_list/", WEIGHT)),
                edgeType("likes", "a/by_source/", "b/", TestGraphs.group("weight/", WEIGHT))
            }
        };
        for (EdgeInfo[] types : cases) {
            for (WriteMode mode : List.of(WriteMode.CREATE_NEW, WriteMode.OVERWRITE)) {
                for (EdgeInfo written : types) {
                    Path root = temporaryFolder.newFolder().toPath();

                    IllegalArgumentException error =
                            assertThrows(
                                    IllegalArgumentException.class,
                                    () -> writeOne(types, written, root, mode));

                    assertTrue(
                            error.getMessage(), error.getMessage().contains("write the same file"));
                    assertTrue(error.getMessage(), error.getMessage().contains("'person_knows_"));
                    assertTrue(error.getMessage(), error.getMessage().contains("'person_likes_"));
                    assertEquals(List.of(), TestGraphs.files(root));
                }
            }
        }
    }

    @Test
    public void writesEdgeTypesWithSeparatePathsNextToAnInvalidOne() throws Exception {
        EdgeInfo knows = edgeType("knows", "knows/", "by_source/");
        EdgeInfo likes = edgeType("likes", "likes/", "by_source/");
        EdgeInfo invalid = edgeType("broken", "knows/", "by_source/", TestGraphs.group("none/"));
        assertFalse(invalid.isValidated());
        EdgeInfo[] types = {knows, likes, invalid};
        Path root = temporaryFolder.newFolder().toPath();

        writeOne(types, knows, root, WriteMode.CREATE_NEW);
        writeOne(types, likes, root, WriteMode.CREATE_NEW);

        assertEquals(
                List.of(List.of(1L, 2L)), TestGraphs.adjacency(root.resolve("knows/by_source"), 0));
        assertEquals(
                List.of(List.of(1L, 2L)), TestGraphs.adjacency(root.resolve("likes/by_source"), 0));
    }

    private static EdgeInfo edgeType(
            String type, String prefix, String layoutPrefix, PropertyGroup... groups) {
        return new EdgeInfo(
                "person",
                type,
                "person",
                3,
                4,
                4,
                true,
                URI.create(prefix),
                "gar/v1",
                List.of(new AdjacentList(BY_SOURCE, FileType.PARQUET, layoutPrefix)),
                Arrays.asList(groups));
    }

    private static void writeOne(EdgeInfo[] types, EdgeInfo written, Path root, WriteMode mode)
            throws IOException {
        GraphInfo graph =
                new GraphInfo("tiny", List.of(), Arrays.asList(types), root.toUri(), "gar/v1");
        EdgeRecord edge =
                written.getPropertyGroupNum() == 0 ? edgeOf(1, 2) : edgeOf(1, 2, "weight", 0.5);
        new GraphWriter(
                        graph,
                        root.toUri(),
                        TestGraphs.STORAGE,
                        new ParquetPhysicalWriter(TestGraphs.STORAGE),
                        mode)
                .writeEdges(
                        written,
                        BY_SOURCE,
                        VERTICES,
                        List.of(edge).iterator(),
                        EdgeWriteOptions.defaults());
    }

    @Test
    public void copiesListsThatTheInputReuses() {
        List<Object> reused = new ArrayList<>(List.of(1L));
        EdgeRecord record = edgeOf(0, 1, "scores", reused);

        reused.set(0, 2L);
        reused.add(null);

        assertEquals(List.of(1L), record.properties().get("scores"));
    }

    @Test
    public void rejectsEndpointsOutsideTheDeclaredVertexCount() throws Exception {
        rejects(BY_SOURCE, valid(1, 2), valid(VERTICES, 0));
        rejects(BY_DEST, valid(1, 2), valid(0, VERTICES));
        rejects(BY_SOURCE, valid(-1, 2));
        rejects(BY_DEST, valid(1, -2));
    }

    @Test
    public void rejectsNullRecords() throws Exception {
        rejects(BY_SOURCE, valid(1, 2), null);
    }

    @Test
    public void rejectsPropertiesThatDoNotMatchTheDeclaredNames() throws Exception {
        rejects(BY_SOURCE, edgeOf(1, 2, "weight", 1.0));
        rejects(BY_SOURCE, with("extra", 1));
    }

    @Test
    public void rejectsValuesOfTheWrongTypeOrNullability() throws Exception {
        rejects(BY_SOURCE, with("weight", "heavy"));
        rejects(BY_SOURCE, with("weight", 1));
        rejects(BY_SOURCE, with("weight", null));
        rejects(BY_SOURCE, with("count", 1L));
        rejects(BY_SOURCE, with("count", "1"));
    }

    @Test
    public void rejectsValuesThatDoNotMatchTheDeclaredCardinality() throws Exception {
        rejects(BY_SOURCE, with("scores", 5L));
        rejects(BY_SOURCE, with("scores", List.of("x")));
        rejects(BY_SOURCE, with("scores", Arrays.asList(1L, null)));
        rejects(BY_SOURCE, with("tags", "a"));
    }

    @Test
    public void rejectsEdgePropertiesWithMultipleCardinality() throws Exception {
        EdgeInfo multi =
                TestGraphs.edge(
                        3,
                        4,
                        TestGraphs.group(
                                "tags/",
                                new Property(
                                        "tags", DataType.STRING, Cardinality.SET, false, true)));
        rejects(multi, BY_SOURCE, edgeOf(1, 2, "tags", List.of("a")));
    }

    @Test
    public void rejectsUnorderedAndUndeclaredLayouts() throws Exception {
        EdgeInfo unordered =
                TestGraphs.edge(
                        3,
                        4,
                        FileType.PARQUET,
                        List.of(AdjListType.unordered_by_source, BY_SOURCE));
        rejects(unordered, AdjListType.unordered_by_source, edgeOf(1, 2));
        EdgeInfo sourceOnly = TestGraphs.edge(3, 4, FileType.PARQUET, List.of(BY_SOURCE));
        rejects(sourceOnly, BY_DEST, edgeOf(1, 2));
    }

    @Test
    public void rejectsNonParquetLayoutsAndPropertyGroups() throws Exception {
        rejects(TestGraphs.edge(3, 4, FileType.ORC, List.of(BY_SOURCE)), BY_SOURCE, edgeOf(1, 2));
        PropertyGroup csv =
                new PropertyGroup(
                        List.of(new Property("weight", DataType.DOUBLE, false, false)),
                        FileType.CSV,
                        "csv/");
        rejects(
                TestGraphs.edge(3, 4, FileType.PARQUET, List.of(BY_SOURCE), csv),
                BY_SOURCE,
                edgeOf(1, 2, "weight", 1.0));
    }

    @Test
    public void refusesToOverwriteAPublishedLayoutByDefault() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph = TestGraphs.graph(edgeInfo, root.toUri());
        GraphWriter writer = TestGraphs.writer(graph, root);
        writer.writeEdges(
                edgeInfo,
                BY_SOURCE,
                VERTICES,
                Arrays.asList(valid(1, 2)).iterator(),
                EdgeWriteOptions.defaults());
        List<String> before = TestGraphs.files(root);

        assertThrows(
                FileAlreadyExistsException.class,
                () ->
                        writer.writeEdges(
                                edgeInfo,
                                BY_SOURCE,
                                VERTICES,
                                Arrays.asList(valid(1, 3)).iterator(),
                                EdgeWriteOptions.defaults()));

        assertEquals(before, TestGraphs.files(root));
        assertEquals(
                List.of(List.<Object>of(1L, 2L)),
                TestGraphs.adjacency(
                        root.resolve("edge/person_knows_person/ordered_by_source"), 0));
    }

    @Test
    public void overwritesWhenAskedAndRefusesAppend() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph = TestGraphs.graph(edgeInfo, root.toUri());
        GraphWriter overwriting =
                new GraphWriter(
                        graph,
                        root.toUri(),
                        TestGraphs.STORAGE,
                        new ParquetPhysicalWriter(TestGraphs.STORAGE),
                        WriteMode.OVERWRITE);
        for (long destination : new long[] {2, 3}) {
            overwriting.writeEdges(
                    edgeInfo,
                    BY_SOURCE,
                    VERTICES,
                    Arrays.asList(valid(1, destination)).iterator(),
                    EdgeWriteOptions.defaults());
        }

        assertEquals(
                List.of(List.<Object>of(1L, 3L)),
                TestGraphs.adjacency(
                        root.resolve("edge/person_knows_person/ordered_by_source"), 0));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new GraphWriter(
                                graph,
                                root.toUri(),
                                TestGraphs.STORAGE,
                                new ParquetPhysicalWriter(TestGraphs.STORAGE),
                                WriteMode.APPEND));
    }
}
