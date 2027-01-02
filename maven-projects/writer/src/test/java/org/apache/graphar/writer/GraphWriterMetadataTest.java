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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.io.parquet.ParquetPhysicalWriter;
import org.apache.graphar.reader.GraphReader;
import org.apache.graphar.storage.InputFile;
import org.apache.graphar.storage.OutputFile;
import org.apache.graphar.storage.Storage;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Writes graph metadata and loads it back with the metadata loader of graphar-info. */
public class GraphWriterMetadataTest {
    private static final URI GRAPH_YAML = URI.create("tiny.graph.yml");

    @Rule public final TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void writtenMetadataLoadsBackUnchanged() throws IOException {
        Path root = folder.getRoot().toPath();
        GraphInfo graph = graph(root.toUri(), "person.vertex.yml", "person_knows_person.edge.yml");

        TestGraphs.writer(graph, root).writeMetadata(GRAPH_YAML);

        assertSameGraph(graph, load(root.resolve("tiny.graph.yml")));
    }

    @Test
    public void vertexAndEdgeFilesAreWrittenNextToTheGraphFile() throws IOException {
        Path root = folder.getRoot().toPath();
        GraphInfo graph = graph(root.toUri(), "types/person.yml", "../shared/knows.yml");

        TestGraphs.writer(graph, root).writeMetadata(URI.create("meta/tiny.graph.yml"));

        assertEquals(
                List.of(
                        "meta/person.vertex.yml",
                        "meta/person_knows_person.edge.yml",
                        "meta/tiny.graph.yml"),
                TestGraphs.files(root));
        assertSameGraph(graph, load(root.resolve("meta/tiny.graph.yml")));
    }

    @Test
    public void prefixLeadsFromTheGraphFileToTheData() throws IOException {
        String[][] cases = {
            {"dataset/graph.yml", null},
            {"dataset/meta/graph.yml", "../"},
            {"dataset/a/b/graph.yml", "../../"},
            {"graph.yml", "dataset/"},
            {"other/graph.yml", "../dataset/"}
        };
        for (String[] item : cases) {
            Path folderRoot = folder.newFolder().toPath();
            Path root = folderRoot.resolve("dataset");
            GraphInfo graph =
                    graph(URI.create("./"), "person.vertex.yml", "person_knows_person.edge.yml");
            URI graphYaml = folderRoot.resolve(item[0]).toUri();
            GraphWriter writer = TestGraphs.writer(graph, root);
            writer.writeEdges(
                    "person",
                    "knows",
                    "person",
                    AdjListType.ordered_by_source,
                    5,
                    List.of(TestGraphs.edgeOf(1, 2, "weight", 0.5)).iterator(),
                    EdgeWriteOptions.defaults());

            writer.writeMetadata(graphYaml);

            String yaml = Files.readString(Path.of(graphYaml));
            if (item[1] == null) {
                assertFalse(yaml, yaml.contains("prefix"));
            } else {
                assertTrue(yaml, yaml.contains("prefix: " + item[1] + "\n"));
            }
            GraphReader reader =
                    GraphReader.open(
                            graphYaml,
                            new LocalFileSystemStringGraphInfoLoader(),
                            TestGraphs.STORAGE,
                            new ParquetPhysicalReader(TestGraphs.STORAGE));
            assertEquals(item[0], 1L, reader.edge("person", "knows", "person").degree(1));
        }
    }

    @Test
    public void metadataOfALoadedGraphDescribesTheNewDatasetAndLeavesTheOldOne()
            throws IOException {
        for (WriteMode mode : List.of(WriteMode.CREATE_NEW, WriteMode.OVERWRITE)) {
            assertDescribesTheNewDataset(mode, Path::toUri);
        }
    }

    @Test
    public void aGraphLoadedFromAPathWithoutASchemeDescribesTheNewDatasetToo() throws IOException {
        for (WriteMode mode : List.of(WriteMode.CREATE_NEW, WriteMode.OVERWRITE)) {
            assertDescribesTheNewDataset(mode, path -> URI.create(path.toUri().getRawPath()));
        }
    }

    @Test
    public void aGraphLoadedFromARelativePathDescribesTheNewDatasetToo() throws IOException {
        Path workingDirectory = Path.of("").toAbsolutePath();
        for (WriteMode mode : List.of(WriteMode.CREATE_NEW, WriteMode.OVERWRITE)) {
            assertDescribesTheNewDataset(
                    mode, path -> URI.create(workingDirectory.relativize(path).toString()));
        }
    }

    private void assertDescribesTheNewDataset(WriteMode mode, Function<Path, URI> location)
            throws IOException {
        Path folderRoot = folder.newFolder().toPath();
        Path oldRoot = folderRoot.resolve("old");
        Path newRoot = folderRoot.resolve("new");
        TestGraphs.writer(graph(oldRoot.toUri(), "types/person.yml", "types/knows.yml"), oldRoot)
                .writeMetadata(GRAPH_YAML);
        Map<String, String> before = contents(oldRoot);
        assertEquals(3, before.size());
        GraphInfo loaded =
                new LocalFileSystemStringGraphInfoLoader()
                        .loadGraphInfo(location.apply(oldRoot.resolve("tiny.graph.yml")));

        new GraphWriter(
                        loaded,
                        newRoot.toUri(),
                        TestGraphs.STORAGE,
                        new ParquetPhysicalWriter(TestGraphs.STORAGE),
                        mode)
                .writeMetadata(GRAPH_YAML);

        assertEquals(before, contents(oldRoot));
        assertEquals(
                List.of("person.vertex.yml", "person_knows_person.edge.yml", "tiny.graph.yml"),
                TestGraphs.files(newRoot));
        for (String yaml : contents(newRoot).values()) {
            assertFalse(yaml, yaml.contains("old") || yaml.contains("file:"));
        }
        GraphInfo written = load(newRoot.resolve("tiny.graph.yml"));
        assertEquals(newRoot, Path.of(written.getBaseUri()));
        assertEquals(loaded.getEdgeInfos().get(0).dump(), written.getEdgeInfos().get(0).dump());
    }

    @Test
    public void aGraphWithoutAVersionIsWrittenWithoutOne() throws IOException {
        Path root = folder.getRoot().toPath();
        GraphInfo versioned = graph(root.toUri(), "person.vertex.yml", "knows.edge.yml");
        VertexInfo person = versioned.getVertexInfos().get(0);
        GraphInfo graph =
                new GraphInfo(
                        "tiny",
                        Map.of(
                                URI.create("person.vertex.yml"),
                                new VertexInfo(
                                        "person",
                                        4,
                                        person.getPropertyGroups(),
                                        URI.create("vertex/person/"),
                                        null)),
                        Map.of(URI.create("knows.edge.yml"), versioned.getEdgeInfos().get(0)),
                        root.toUri(),
                        null);
        assertTrue(graph.isValidated());

        TestGraphs.writer(graph, root).writeMetadata(GRAPH_YAML);

        assertFalse(contents(root).get("tiny.graph.yml").contains("version"));
        GraphInfo written = load(root.resolve("tiny.graph.yml"));
        assertNull(written.getVersion());
        assertNull(written.getVertexInfos().get(0).getVersion());
    }

    @Test
    public void aDeclaredLocationInAnotherDatasetIsNotWritten() throws IOException {
        for (WriteMode mode : List.of(WriteMode.CREATE_NEW, WriteMode.OVERWRITE)) {
            Path root = folder.newFolder().toPath();
            Path oldRoot = root.resolve("old");
            TestGraphs.writer(graph(URI.create("./"), "person.yml", "knows.yml"), oldRoot)
                    .writeMetadata(GRAPH_YAML);
            Map<String, String> before = contents(oldRoot);
            GraphInfo graph =
                    graph(
                            URI.create("./"),
                            "old/person.vertex.yml",
                            "old/person_knows_person.edge.yml");

            new GraphWriter(
                            graph,
                            root.toUri(),
                            TestGraphs.STORAGE,
                            new ParquetPhysicalWriter(TestGraphs.STORAGE),
                            mode)
                    .writeMetadata(GRAPH_YAML);

            assertEquals(before, contents(oldRoot));
            assertTrue(Files.exists(root.resolve("person.vertex.yml")));
            assertTrue(Files.exists(root.resolve("person_knows_person.edge.yml")));
            load(root.resolve("tiny.graph.yml"));
        }
    }

    @Test
    public void graphFileIsWrittenLast() throws IOException {
        Path root = folder.getRoot().toPath();
        GraphInfo graph = graph(root.toUri(), "person.vertex.yml", "person_knows_person.edge.yml");
        RecordingStorage storage = new RecordingStorage();

        new GraphWriter(graph, root.toUri(), storage, new ParquetPhysicalWriter(storage))
                .writeMetadata(GRAPH_YAML);

        assertEquals(
                List.of(
                        root.toUri().resolve("person.vertex.yml"),
                        root.toUri().resolve("person_knows_person.edge.yml"),
                        root.toUri().resolve("tiny.graph.yml")),
                storage.outputs);
    }

    @Test
    public void createNewWritesNothingWhenOneFileExists() throws IOException {
        Path root = folder.getRoot().toPath();
        GraphInfo graph = graph(root.toUri(), "person.vertex.yml", "person_knows_person.edge.yml");
        byte[] existing = "existing".getBytes(StandardCharsets.UTF_8);
        Files.write(root.resolve("tiny.graph.yml"), existing);

        assertThrows(
                FileAlreadyExistsException.class,
                () -> TestGraphs.writer(graph, root).writeMetadata(GRAPH_YAML));

        assertFalse(Files.exists(root.resolve("person.vertex.yml")));
        assertFalse(Files.exists(root.resolve("person_knows_person.edge.yml")));
        assertArrayEquals(existing, Files.readAllBytes(root.resolve("tiny.graph.yml")));
    }

    @Test
    public void overwriteReplacesExistingFiles() throws IOException {
        Path root = folder.getRoot().toPath();
        GraphInfo graph = graph(root.toUri(), "person.vertex.yml", "person_knows_person.edge.yml");
        Files.write(root.resolve("person.vertex.yml"), new byte[1 << 16]);

        new GraphWriter(
                        graph,
                        root.toUri(),
                        TestGraphs.STORAGE,
                        new ParquetPhysicalWriter(TestGraphs.STORAGE),
                        WriteMode.OVERWRITE)
                .writeMetadata(GRAPH_YAML);

        assertSameGraph(graph, load(root.resolve("tiny.graph.yml")));
    }

    @Test
    public void rejectsTwoFilesAtOneLocation() throws IOException {
        Path root = folder.getRoot().toPath();
        GraphInfo graph = graph(root.toUri(), "person.vertex.yml", "person_knows_person.edge.yml");

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        TestGraphs.writer(graph, root)
                                .writeMetadata(URI.create("x/../person.vertex.yml")));

        assertEquals(List.of(), TestGraphs.files(root));
    }

    @Test
    public void rejectsADirectoryAsTheGraphFile() {
        Path root = folder.getRoot().toPath();
        GraphInfo graph = graph(root.toUri(), "person.vertex.yml", "person_knows_person.edge.yml");

        assertThrows(
                IllegalArgumentException.class,
                () -> TestGraphs.writer(graph, root).writeMetadata(URI.create("meta/")));
    }

    private static GraphInfo graph(URI prefix, String vertexFile, String edgeFile) {
        EdgeInfo edge =
                TestGraphs.edge(
                        2,
                        4,
                        TestGraphs.group(
                                "weight/", new Property("weight", DataType.DOUBLE, false, true)));
        VertexInfo person =
                new VertexInfo(
                        "person",
                        4,
                        List.of(
                                TestGraphs.group(
                                        "id/", new Property("id", DataType.INT64, true, false))),
                        URI.create("vertex/person/"),
                        "gar/v1");
        return new GraphInfo(
                "tiny",
                Map.of(URI.create(vertexFile), person),
                Map.of(URI.create(edgeFile), edge),
                prefix,
                "gar/v1");
    }

    private static Map<String, String> contents(Path root) throws IOException {
        Map<String, String> contents = new TreeMap<>();
        for (String file : TestGraphs.files(root)) {
            contents.put(file, Files.readString(root.resolve(file)));
        }
        return contents;
    }

    private static GraphInfo load(Path graphYaml) throws IOException {
        return new LocalFileSystemStringGraphInfoLoader().loadGraphInfo(graphYaml.toUri());
    }

    private static void assertSameGraph(GraphInfo expected, GraphInfo actual) {
        assertEquals(Path.of(expected.getBaseUri()), Path.of(actual.getBaseUri()));
        assertEquals(expected.getName(), actual.getName());
        assertEquals(expected.getVersion().toString(), actual.getVersion().toString());
        assertEquals(1, actual.getVertexInfos().size());
        assertEquals(1, actual.getEdgeInfos().size());
        assertEquals(
                expected.getVertexInfos().get(0).dump(), actual.getVertexInfos().get(0).dump());
        assertEquals(expected.getEdgeInfos().get(0).dump(), actual.getEdgeInfos().get(0).dump());
    }

    /** Records the order in which output files are opened. */
    private static final class RecordingStorage implements Storage {
        private final List<URI> outputs = new ArrayList<>();

        @Override
        public InputFile inputFile(URI uri) {
            return TestGraphs.STORAGE.inputFile(uri);
        }

        @Override
        public OutputFile outputFile(URI uri) {
            outputs.add(uri);
            return TestGraphs.STORAGE.outputFile(uri);
        }

        @Override
        public boolean exists(URI uri) throws IOException {
            return TestGraphs.STORAGE.exists(uri);
        }
    }
}
