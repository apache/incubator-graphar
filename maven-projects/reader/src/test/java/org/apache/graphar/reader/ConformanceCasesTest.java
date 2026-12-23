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

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Assume;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.yaml.snakeyaml.Yaml;

/**
 * Runs the shared conformance cases of the {@code testing} data repository: every directory below
 * {@code testing/conformance} with a {@code case.json}. The format of the cases is described in
 * {@code testing/conformance/README.md}. When the testing data has no conformance cases, the test
 * is skipped.
 */
@RunWith(Parameterized.class)
public class ConformanceCasesTest {
    private static final Path ROOT = Path.of("..", "..", "testing", "conformance");
    private static final String MISSING_REQUIRED_FIELD = "missing_required_field";

    private final Path caseDirectory;

    public ConformanceCasesTest(String name, Path caseDirectory) {
        this.caseDirectory = caseDirectory;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> cases() throws IOException {
        if (!Files.isDirectory(ROOT)) {
            return List.<Object[]>of(new Object[] {"no conformance cases", null});
        }
        try (Stream<Path> files = Files.walk(ROOT)) {
            List<Object[]> cases =
                    files.filter(path -> path.getFileName().toString().equals("case.json"))
                            .sorted()
                            .map(
                                    path ->
                                            new Object[] {
                                                ROOT.relativize(path.getParent()).toString(),
                                                path.getParent()
                                            })
                            .collect(Collectors.toList());
            assertFalse("No case.json below " + ROOT.toAbsolutePath(), cases.isEmpty());
            return cases;
        }
    }

    @Test
    public void producesTheExpectedResult() throws IOException {
        Assume.assumeNotNull(caseDirectory);
        Map<String, Object> definition = json(caseDirectory.resolve("case.json"));
        Object expected = json(caseDirectory.resolve("expected.json"));

        assertEquals(definition.get("name").toString(), expected, run(definition));
    }

    private Map<String, Object> run(Map<String, Object> definition) throws IOException {
        Path graph = caseDirectory.resolve((String) definition.get("graph"));
        GraphInfo graphInfo;
        try {
            graphInfo = new LocalFileSystemStringGraphInfoLoader().loadGraphInfo(graph.toUri());
        } catch (IllegalArgumentException failure) {
            return Map.of("error", errorKind(failure));
        }
        if (!graphInfo.isValidated()) {
            return Map.of("error", "invalid_metadata");
        }
        String operation = (String) definition.get("operation");
        switch (operation) {
            case "load_graph_info":
                return Map.of("result", describe(graphInfo));
            case "degrees":
                return Map.of("result", degrees(graph, definition));
            default:
                throw new IllegalArgumentException("Unknown operation: " + operation);
        }
    }

    private static String errorKind(IllegalArgumentException failure) {
        String message = String.valueOf(failure.getMessage());
        if (message.contains("must have a non-empty field")) {
            return MISSING_REQUIRED_FIELD;
        }
        throw failure;
    }

    private static Map<String, Object> describe(GraphInfo graphInfo) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("name", graphInfo.getName());
        List<Object> vertices = new ArrayList<>();
        List<VertexInfo> sortedVertices = new ArrayList<>(graphInfo.getVertexInfos());
        sortedVertices.sort(Comparator.comparing(VertexInfo::getType));
        for (VertexInfo vertex : sortedVertices) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("type", vertex.getType());
            entry.put("chunk_size", int64(vertex.getChunkSize()));
            entry.put("property_groups", groups(vertex.getPropertyGroups()));
            vertices.add(entry);
        }
        result.put("vertices", vertices);
        List<Object> edges = new ArrayList<>();
        List<EdgeInfo> sortedEdges = new ArrayList<>(graphInfo.getEdgeInfos());
        sortedEdges.sort(
                Comparator.comparing(EdgeInfo::getSrcType)
                        .thenComparing(EdgeInfo::getEdgeType)
                        .thenComparing(EdgeInfo::getDstType));
        for (EdgeInfo edge : sortedEdges) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("src_type", edge.getSrcType());
            entry.put("edge_type", edge.getEdgeType());
            entry.put("dst_type", edge.getDstType());
            entry.put("chunk_size", int64(edge.getChunkSize()));
            entry.put("src_chunk_size", int64(edge.getSrcChunkSize()));
            entry.put("dst_chunk_size", int64(edge.getDstChunkSize()));
            entry.put("directed", edge.isDirected());
            entry.put(
                    "adj_lists",
                    edge.getAdjacentLists().keySet().stream()
                            .map(Object::toString)
                            .sorted()
                            .collect(Collectors.toList()));
            entry.put("property_groups", groups(edge.getPropertyGroups()));
            edges.add(entry);
        }
        result.put("edges", edges);
        return result;
    }

    private static List<Object> groups(List<PropertyGroup> groups) {
        List<Object> result = new ArrayList<>();
        for (PropertyGroup group : groups) {
            List<Object> properties = new ArrayList<>();
            for (Property property : group.getPropertyList()) {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("name", property.getName());
                entry.put("data_type", property.getDataType().toString());
                entry.put("is_primary", property.isPrimary());
                properties.add(entry);
            }
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("file_type", group.getFileType().toString().toLowerCase());
            entry.put("properties", properties);
            result.add(entry);
        }
        return result;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> degrees(Path graph, Map<String, Object> definition)
            throws IOException {
        Map<String, String> edge = (Map<String, String>) definition.get("edge");
        Map<String, Map<String, String>> range =
                (Map<String, Map<String, String>>) definition.get("range");
        assertEquals("ordered_by_source", definition.get("adj_list"));
        LocalStorage storage = new LocalStorage();
        long[] degrees =
                GraphReader.open(
                                graph.toUri(),
                                new LocalFileSystemStringGraphInfoLoader(),
                                storage,
                                new ParquetPhysicalReader(storage))
                        .edge(edge.get("src_type"), edge.get("edge_type"), edge.get("dst_type"))
                        .degrees(
                                Long.parseLong(range.get("begin").get("value")),
                                Long.parseLong(range.get("end").get("value")));
        Map<String, Object> result = new LinkedHashMap<>();
        result.put(
                "degrees",
                Arrays.stream(degrees).mapToObj(Long::toString).collect(Collectors.toList()));
        result.put("sum", int64(Arrays.stream(degrees).sum()));
        return result;
    }

    private static Map<String, Object> int64(long value) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("type", "int64");
        result.put("value", Long.toString(value));
        return result;
    }

    @SuppressWarnings("unchecked")
    private static <T> T json(Path path) throws IOException {
        return (T) new Yaml().load(new String(Files.readAllBytes(path), StandardCharsets.UTF_8));
    }
}
