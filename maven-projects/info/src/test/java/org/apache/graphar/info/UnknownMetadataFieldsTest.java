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

package org.apache.graphar.info;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import org.apache.graphar.info.loader.GraphInfoLoader;
import org.apache.graphar.info.loader.impl.LocalFileSystemReaderGraphInfoLoader;
import org.apache.graphar.info.loader.impl.LocalFileSystemStreamGraphInfoLoader;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/** Loads metadata with fields that this version does not know, at every level of the files. */
@RunWith(Parameterized.class)
public class UnknownMetadataFieldsTest {
    private static final String GRAPH =
            String.join(
                    "\n",
                    "name: tiny",
                    "vertices: [person.vertex.yml]",
                    "edges: [knows.edge.yml]",
                    "version: gar/v1",
                    "future: {nested: [1, 2]}",
                    "");
    private static final String VERTEX =
            String.join(
                    "\n",
                    "type: person",
                    "chunk_size: 100",
                    "prefix: vertex/person/",
                    "property_groups:",
                    "  - properties:",
                    "      - name: id",
                    "        data_type: int64",
                    "        is_primary: true",
                    "        statistics: {min: '0', max: '932'}",
                    "    file_type: parquet",
                    "    future: 1",
                    "version: gar/v1",
                    "future: text",
                    "");
    private static final String EDGE =
            String.join(
                    "\n",
                    "src_type: person",
                    "edge_type: knows",
                    "dst_type: person",
                    "chunk_size: 1024",
                    "src_chunk_size: 100",
                    "dst_chunk_size: 100",
                    "directed: false",
                    "prefix: edge/person_knows_person/",
                    "adj_lists:",
                    "  - ordered: true",
                    "    aligned_by: src",
                    "    file_type: parquet",
                    "    sorted_by: [src, dst]",
                    "version: gar/v1",
                    "future: true",
                    "");

    @Rule public final TemporaryFolder folder = new TemporaryFolder();

    private final GraphInfoLoader loader;

    public UnknownMetadataFieldsTest(GraphInfoLoader loader) {
        this.loader = loader;
    }

    @Parameterized.Parameters
    public static Collection<GraphInfoLoader> loaders() {
        return Arrays.asList(
                new LocalFileSystemStringGraphInfoLoader(),
                new LocalFileSystemStreamGraphInfoLoader(),
                new LocalFileSystemReaderGraphInfoLoader());
    }

    @Test
    public void unknownFieldsAreIgnored() throws IOException {
        GraphInfo graph = loader.loadGraphInfo(write(GRAPH, VERTEX, EDGE));

        assertTrue(graph.isValidated());
        VertexInfo person = graph.getVertexInfos().get(0);
        assertEquals("person", person.getType());
        assertEquals(100, person.getChunkSize());
        assertEquals("id", person.getPropertyGroups().get(0).getPropertyList().get(0).getName());
        EdgeInfo knows = graph.getEdgeInfos().get(0);
        assertEquals("person_knows_person", knows.getConcat());
        assertEquals(1, knows.getAdjacentLists().size());
    }

    @Test
    public void vertexWithoutTypeIsRejected() throws IOException {
        URI graph = write(GRAPH, VERTEX.replace("type: person", "label: person"), EDGE);

        IllegalArgumentException failure =
                assertThrows(IllegalArgumentException.class, () -> loader.loadGraphInfo(graph));
        assertTrue(failure.getMessage().contains("'type'"));
    }

    @Test
    public void edgeWithoutTypesIsRejected() throws IOException {
        for (String field : Arrays.asList("src_type", "edge_type", "dst_type")) {
            URI graph = write(GRAPH, VERTEX, EDGE.replace(field + ":", "old_" + field + ":"));

            IllegalArgumentException failure =
                    assertThrows(IllegalArgumentException.class, () -> loader.loadGraphInfo(graph));
            assertTrue(failure.getMessage().contains("'" + field + "'"));
        }
    }

    private URI write(String graph, String vertex, String edge) throws IOException {
        Path root = folder.getRoot().toPath();
        Files.writeString(root.resolve("person.vertex.yml"), vertex);
        Files.writeString(root.resolve("knows.edge.yml"), edge);
        return Files.writeString(root.resolve("tiny.graph.yml"), graph).toUri();
    }
}
