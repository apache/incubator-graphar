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

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.graphar.info.loader.impl.LocalFileSystemStreamGraphInfoLoader;
import org.apache.graphar.info.saver.impl.LocalFileSystemYamlGraphSaver;
import org.apache.graphar.info.type.AdjListType;
import org.junit.Assert;
import org.junit.Assume;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

/**
 * Loads every {@code *.graph.yml} of the canonical {@code testing} data repository, except the
 * conformance cases, the same metadata the C++ implementation reads, and checks that each one is
 * valid and survives a dump-and-reload with identical semantic content.
 */
@RunWith(Parameterized.class)
public class TestDataRepositoryMetadataTest {

    private static final String GRAPH_FILE_SUFFIX = ".graph.yml";

    /**
     * The shared conformance cases, some of them invalid on purpose. They are run by the
     * conformance test of {@code graphar-reader}.
     */
    private static final String CONFORMANCE_DIRECTORY = "conformance";

    private static final String LEGACY_VERTEX_LABEL_KEY =
            "names the vertex type with the legacy key 'label'; the current key, which C++"
                    + " VertexInfo::Load reads, is 'type'";

    /**
     * Files that the Java loader rejects today. Each one is asserted to still be rejected, so the
     * entry has to be removed once the loader accepts the file.
     */
    private static final Map<String, String> KNOWN_LOAD_FAILURES = new HashMap<>();

    static {
        KNOWN_LOAD_FAILURES.put(
                "java/ldbc_sample/csv/ldbc_sample.graph.yml", LEGACY_VERTEX_LABEL_KEY);
        KNOWN_LOAD_FAILURES.put(
                "java/ldbc_sample/orc/ldbc_sample.graph.yml", LEGACY_VERTEX_LABEL_KEY);
        KNOWN_LOAD_FAILURES.put(
                "java/ldbc_sample/parquet/ldbc_sample.graph.yml", LEGACY_VERTEX_LABEL_KEY);
    }

    /**
     * Edge properties that each file declares, as {@code src_edge_dst} and property name. They
     * guard against metadata whose properties a loader silently drops.
     */
    private static final Map<String, List<String[]>> EXPECTED_EDGE_PROPERTIES = new HashMap<>();

    static {
        EXPECTED_EDGE_PROPERTIES.put(
                "ldbc/ldbc.graph.yml",
                List.of(
                        new String[] {"person", "studyAt", "organisation", "classYear"},
                        new String[] {"person", "workAt", "organisation", "workFrom"}));
        EXPECTED_EDGE_PROPERTIES.put(
                "nebula/basketballplayergraph.graph.yml",
                List.of(
                        new String[] {"player", "serve", "team", "start_year"},
                        new String[] {"player", "follow", "player", "degree"}));
    }

    private final String relativePath;

    @Rule public TemporaryFolder temporaryFolder = new TemporaryFolder();

    public TestDataRepositoryMetadataTest(String relativePath) {
        this.relativePath = relativePath;
    }

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> graphFiles() throws IOException {
        Assert.assertTrue(
                "GraphAr testing data is missing, set GAR_TEST_DATA or check out the submodule",
                TestUtil.hasTestData());
        Path root = Paths.get(TestUtil.getTestData()).toRealPath();
        List<Object[]> files;
        try (Stream<Path> walk = Files.walk(root)) {
            files =
                    walk.filter(Files::isRegularFile)
                            .filter(p -> !root.relativize(p).startsWith(CONFORMANCE_DIRECTORY))
                            .filter(p -> p.getFileName().toString().endsWith(GRAPH_FILE_SUFFIX))
                            .map(p -> root.relativize(p).toString())
                            .sorted()
                            .map(p -> new Object[] {p})
                            .collect(Collectors.toList());
        }
        Assert.assertFalse("No *.graph.yml found under " + root, files.isEmpty());
        return files;
    }

    @Test
    public void testKnownLoadFailureIsStillRejected() throws IOException {
        String reason = KNOWN_LOAD_FAILURES.get(relativePath);
        Assume.assumeNotNull(reason);
        try {
            load(sourceUri());
        } catch (IllegalArgumentException expected) {
            Assert.assertEquals(
                    "Vertex metadata must have a non-empty field 'type'.", expected.getMessage());
            return;
        }
        Assert.fail(relativePath + " now loads, drop it from KNOWN_LOAD_FAILURES: " + reason);
    }

    @Test
    public void testLoadsAndIsValidated() throws IOException {
        assumeLoadable();
        GraphInfo graphInfo = load(sourceUri());
        Assert.assertTrue(relativePath + ": isValidated() is false", graphInfo.isValidated());
        Assert.assertTrue(
                relativePath + ": no vertex or edge info loaded",
                graphInfo.getVertexInfoNum() + graphInfo.getEdgeInfoNum() > 0);
    }

    @Test
    public void testDeclaredEdgePropertiesAreLoaded() throws IOException {
        List<String[]> expected = EXPECTED_EDGE_PROPERTIES.get(relativePath);
        Assume.assumeNotNull(expected);
        GraphInfo graphInfo = load(sourceUri());
        for (String[] property : expected) {
            EdgeInfo edge = graphInfo.getEdgeInfo(property[0], property[1], property[2]);
            Assert.assertNotNull(relativePath + ": edge " + property[1], edge);
            Assert.assertTrue(
                    relativePath + ": " + property[1] + " lost " + property[3],
                    edge.hasProperty(property[3]));
        }
    }

    @Test
    public void testDumpAndReloadKeepsSemantics() throws IOException {
        assumeLoadable();
        GraphInfo original = load(sourceUri());
        Path outputDirectory = temporaryFolder.newFolder().toPath();
        URI outputUri = outputDirectory.resolve("roundtrip.graph.yml").toUri();
        URI savePath = URI.create(outputDirectory.resolve("roundtrip.graph.yml").toString());
        for (VertexInfo vertex : original.getVertexInfos()) {
            original.setStoreUri(vertex, URI.create(vertex.getType() + ".vertex.yaml"));
        }
        for (EdgeInfo edge : original.getEdgeInfos()) {
            original.setStoreUri(edge, URI.create(edge.getConcat() + ".edge.yaml"));
        }
        new LocalFileSystemYamlGraphSaver().save(savePath, original);
        try (Stream<Path> saved = Files.list(outputDirectory)) {
            Assert.assertEquals(
                    relativePath + ": saved file count",
                    1 + original.getVertexInfoNum() + original.getEdgeInfoNum(),
                    saved.count());
        }

        GraphInfo reloaded = load(outputUri);
        Assert.assertTrue(
                relativePath + ": reloaded isValidated() is false", reloaded.isValidated());
        assertGraphEquals(relativePath, original, reloaded);
    }

    private void assumeLoadable() {
        Assume.assumeTrue(
                relativePath + " is a known load failure: " + KNOWN_LOAD_FAILURES.get(relativePath),
                !KNOWN_LOAD_FAILURES.containsKey(relativePath));
    }

    private URI sourceUri() {
        return Paths.get(TestUtil.getTestData()).resolve(relativePath).toUri();
    }

    private static GraphInfo load(URI uri) throws IOException {
        return new LocalFileSystemStreamGraphInfoLoader().loadGraphInfo(uri);
    }

    private static void assertGraphEquals(String where, GraphInfo expected, GraphInfo actual) {
        Assert.assertEquals(where + ": graph name", expected.getName(), actual.getName());
        Assert.assertEquals(where + ": graph prefix", expected.getPrefix(), actual.getPrefix());
        assertVersionEquals(where + ": graph version", expected.getVersion(), actual.getVersion());
        Assert.assertEquals(where + ": graph labels", expected.getLabels(), actual.getLabels());
        Assert.assertEquals(
                where + ": graph extra_info", expected.getExtraInfo(), actual.getExtraInfo());
        Assert.assertEquals(
                where + ": vertex count", expected.getVertexInfoNum(), actual.getVertexInfoNum());
        Assert.assertEquals(
                where + ": edge count", expected.getEdgeInfoNum(), actual.getEdgeInfoNum());
        for (VertexInfo vertex : expected.getVertexInfos()) {
            Assert.assertTrue(
                    where + ": vertex missing after reload: " + vertex.getType(),
                    actual.hasVertexInfo(vertex.getType()));
            assertVertexEquals(
                    where + ": vertex " + vertex.getType(),
                    vertex,
                    actual.getVertexInfo(vertex.getType()));
        }
        for (EdgeInfo edge : expected.getEdgeInfos()) {
            Assert.assertTrue(
                    where + ": edge missing after reload: " + edge.getConcat(),
                    actual.hasEdgeInfo(edge.getSrcType(), edge.getEdgeType(), edge.getDstType()));
            assertEdgeEquals(
                    where + ": edge " + edge.getConcat(),
                    edge,
                    actual.getEdgeInfo(edge.getSrcType(), edge.getEdgeType(), edge.getDstType()));
        }
    }

    private static void assertVersionEquals(
            String where, VersionInfo expected, VersionInfo actual) {
        Assert.assertEquals(where + " number", expected.getVersion(), actual.getVersion());
        Assert.assertEquals(
                where + " user defined types",
                expected.getUserDefinedTypes(),
                actual.getUserDefinedTypes());
    }

    private static void assertVertexEquals(String where, VertexInfo expected, VertexInfo actual) {
        Assert.assertEquals(where + ": type", expected.getType(), actual.getType());
        Assert.assertEquals(where + ": chunk_size", expected.getChunkSize(), actual.getChunkSize());
        Assert.assertEquals(where + ": prefix", expected.getPrefix(), actual.getPrefix());
        Assert.assertEquals(where + ": labels", expected.getLabels(), actual.getLabels());
        assertVersionEquals(where + ": version", expected.getVersion(), actual.getVersion());
        assertPropertyGroupsEqual(where, expected.getPropertyGroups(), actual.getPropertyGroups());
    }

    private static void assertEdgeEquals(String where, EdgeInfo expected, EdgeInfo actual) {
        Assert.assertEquals(where + ": chunk_size", expected.getChunkSize(), actual.getChunkSize());
        Assert.assertEquals(
                where + ": src_chunk_size", expected.getSrcChunkSize(), actual.getSrcChunkSize());
        Assert.assertEquals(
                where + ": dst_chunk_size", expected.getDstChunkSize(), actual.getDstChunkSize());
        Assert.assertEquals(where + ": directed", expected.isDirected(), actual.isDirected());
        Assert.assertEquals(where + ": prefix", expected.getPrefix(), actual.getPrefix());
        assertVersionEquals(where + ": version", expected.getVersion(), actual.getVersion());
        Assert.assertEquals(
                where + ": adjacency list types",
                expected.getAdjacentLists().keySet(),
                actual.getAdjacentLists().keySet());
        for (Map.Entry<AdjListType, AdjacentList> entry : expected.getAdjacentLists().entrySet()) {
            AdjacentList other = actual.getAdjacentLists().get(entry.getKey());
            String adjWhere = where + ": adj_list " + entry.getKey();
            AdjacentList adj = entry.getValue();
            Assert.assertEquals(adjWhere + " file_type", adj.getFileType(), other.getFileType());
            Assert.assertEquals(adjWhere + " prefix", adj.getPrefix(), other.getPrefix());
        }
        assertPropertyGroupsEqual(where, expected.getPropertyGroups(), actual.getPropertyGroups());
    }

    private static void assertPropertyGroupsEqual(
            String where, List<PropertyGroup> expected, List<PropertyGroup> actual) {
        Assert.assertEquals(where + ": property group count", expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            PropertyGroup left = expected.get(i);
            PropertyGroup right = actual.get(i);
            String groupWhere = where + ": property group #" + i;
            Assert.assertEquals(groupWhere + " file_type", left.getFileType(), right.getFileType());
            Assert.assertEquals(groupWhere + " prefix", left.getPrefix(), right.getPrefix());
            Assert.assertEquals(groupWhere + " size", left.size(), right.size());
            List<Property> leftProps = new ArrayList<>(left.getPropertyList());
            List<Property> rightProps = new ArrayList<>(right.getPropertyList());
            for (int j = 0; j < leftProps.size(); j++) {
                Property a = leftProps.get(j);
                Property b = rightProps.get(j);
                String propWhere = groupWhere + " property #" + j + " (" + a.getName() + ")";
                Assert.assertEquals(propWhere + " name", a.getName(), b.getName());
                Assert.assertEquals(propWhere + " data_type", a.getDataType(), b.getDataType());
                Assert.assertEquals(propWhere + " is_primary", a.isPrimary(), b.isPrimary());
                Assert.assertEquals(propWhere + " is_nullable", a.isNullable(), b.isNullable());
                Assert.assertEquals(
                        propWhere + " cardinality", a.getCardinality(), b.getCardinality());
            }
        }
    }
}
