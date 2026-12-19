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
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.parquet.ParquetPhysicalWriter;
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
    public void vertexAndEdgeFilesResolveAgainstTheGraphFile() throws IOException {
        Path root = folder.getRoot().toPath();
        GraphInfo graph = graph(root.toUri(), "types/person.yml", "../shared/knows.yml");

        TestGraphs.writer(graph, root).writeMetadata(URI.create("meta/tiny.graph.yml"));

        assertTrue(Files.exists(root.resolve("meta/types/person.yml")));
        assertTrue(Files.exists(root.resolve("shared/knows.yml")));
        assertSameGraph(graph, load(root.resolve("meta/tiny.graph.yml")));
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
        GraphInfo graph = graph(root.toUri(), "person.yml", "types/../person.yml");

        assertThrows(
                IllegalArgumentException.class,
                () -> TestGraphs.writer(graph, root).writeMetadata(GRAPH_YAML));

        assertFalse(Files.exists(root.resolve("person.yml")));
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

    private static GraphInfo load(Path graphYaml) throws IOException {
        return new LocalFileSystemStringGraphInfoLoader().loadGraphInfo(graphYaml.toUri());
    }

    private static void assertSameGraph(GraphInfo expected, GraphInfo actual) {
        assertEquals(expected.getName(), actual.getName());
        assertEquals(expected.getPrefix(), actual.getPrefix());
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
