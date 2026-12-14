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
import static org.apache.graphar.writer.TestGraphs.STORAGE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.stream.Collectors;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.reader.EdgeCursor;
import org.apache.graphar.reader.GraphEdge;
import org.apache.graphar.reader.GraphReader;
import org.apache.graphar.reader.OrderedSourceEdgeReader;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Rewrites the canonical {@code person_knows_person} edges, written by the C++ and Spark
 * implementations, and compares the result with the original.
 */
public class GraphWriterCanonicalFixtureTest {
    private static final Path FIXTURE = Path.of("..", "..", "testing", "ldbc_sample", "parquet");
    private static final String EDGES = "edge/person_knows_person/";
    private static final int PARTITIONS = 10;

    @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    private final GraphInfo graphInfo = load();
    private final EdgeInfo edgeInfo = graphInfo.getEdgeInfo("person", "knows", "person");

    private static GraphInfo load() {
        try {
            return new LocalFileSystemStringGraphInfoLoader()
                    .loadGraphInfo(FIXTURE.resolve("ldbc_sample.graph.yml").toUri());
        } catch (IOException exception) {
            throw new IllegalStateException(exception);
        }
    }

    private static OrderedSourceEdgeReader reader(GraphInfo graph, Path root) {
        return new GraphReader(graph, root.toUri(), STORAGE, new ParquetPhysicalReader(STORAGE))
                .edge("person", "knows", "person");
    }

    private static List<EdgeRecord> scan(OrderedSourceEdgeReader reader) throws IOException {
        List<EdgeRecord> edges = new ArrayList<>();
        try (EdgeCursor cursor = reader.scanEdges(List.of("creationDate"))) {
            while (cursor.next()) {
                GraphEdge edge = cursor.edge();
                edges.add(new EdgeRecord(edge.source(), edge.destination(), edge.properties()));
            }
        }
        return edges;
    }

    private static List<String> describe(List<EdgeRecord> edges) {
        return edges.stream()
                .map(e -> e.source() + ":" + e.destination() + ":" + e.properties())
                .collect(Collectors.toList());
    }

    private Path rewrite(AdjListType layout, List<EdgeRecord> edges, long vertices, int bound)
            throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        EdgeWriteStats stats =
                TestGraphs.writer(graphInfo, root)
                        .writeEdges(
                                edgeInfo,
                                layout,
                                vertices,
                                edges.iterator(),
                                new EdgeWriteOptions(bound));
        assertEquals(edges.size(), stats.edgeCount());
        assertEquals(PARTITIONS, stats.partitionCount());
        return root;
    }

    @Test
    public void rewrittenOrderedBySourceReadsIdenticallyThroughTheUpstreamReader()
            throws Exception {
        OrderedSourceEdgeReader canonical = reader(graphInfo, FIXTURE);
        List<EdgeRecord> edges = scan(canonical);
        assertEquals(6626, edges.size());
        Path rewritten = rewrite(BY_SOURCE, edges, canonical.vertexCount(), 500);

        OrderedSourceEdgeReader copy = reader(graphInfo, rewritten);
        assertEquals(canonical.vertexCount(), copy.vertexCount());
        assertEquals(canonical.edgeCount(), copy.edgeCount());
        assertEquals(describe(edges), describe(scan(copy)));
        for (long source : new long[] {0, 297, 501, 902}) {
            assertEquals(destinations(canonical, source), destinations(copy, source));
        }
        Path original = FIXTURE.resolve(EDGES + "ordered_by_source");
        Path layout = rewritten.resolve(EDGES + "ordered_by_source");
        assertControlFilesAndOffsetsMatch(original, layout);
        assertTrue(Files.exists(layout.resolve("adj_list/part2/chunk1")));
        for (String file : TestGraphs.files(layout)) {
            assertTrue(file, Files.exists(original.resolve(file)));
        }
    }

    @Test
    public void shuffledInputRewritesTheSameDataset() throws Exception {
        OrderedSourceEdgeReader canonical = reader(graphInfo, FIXTURE);
        List<EdgeRecord> edges = scan(canonical);
        List<EdgeRecord> shuffled = new ArrayList<>(edges);
        Collections.shuffle(shuffled, new Random(42));

        Path rewritten = rewrite(BY_SOURCE, shuffled, canonical.vertexCount(), 400);

        List<EdgeRecord> copy = scan(reader(graphInfo, rewritten));
        assertEquals(describe(TestGraphs.sorted(edges, BY_SOURCE)), describe(copy));
        assertEquals(
                edges.stream()
                        .map(e -> e.source() + ":" + e.destination())
                        .sorted()
                        .collect(Collectors.toList()),
                copy.stream()
                        .map(e -> e.source() + ":" + e.destination())
                        .sorted()
                        .collect(Collectors.toList()));
    }

    @Test
    public void rewrittenOrderedByDestinationMatchesTheCanonicalCountsOffsetsAndRows()
            throws Exception {
        OrderedSourceEdgeReader canonical = reader(graphInfo, FIXTURE);
        List<EdgeRecord> edges = scan(canonical);
        Path original = FIXTURE.resolve(EDGES + "ordered_by_dest");
        long vertices = TestGraphs.control(original.resolve("vertex_count"));
        Path rewritten = rewrite(BY_DEST, edges, vertices, 500);

        Path layout = rewritten.resolve(EDGES + "ordered_by_dest");
        assertControlFilesAndOffsetsMatch(original, layout);
        for (long partition = 0; partition < PARTITIONS; partition++) {
            List<String> originalRows = joined(original, partition);
            List<String> copyRows = joined(layout, partition);
            assertEquals(originalRows.size(), copyRows.size());
            Collections.sort(originalRows);
            Collections.sort(copyRows);
            assertEquals(originalRows, copyRows);
        }
    }

    private static List<String> joined(Path layout, long partition) throws IOException {
        List<List<Object>> topology = TestGraphs.adjacency(layout, partition);
        List<List<Object>> dates = TestGraphs.property(layout, "creationDate", partition);
        assertEquals(topology.size(), dates.size());
        List<String> rows = new ArrayList<>();
        for (int index = 0; index < topology.size(); index++) {
            rows.add(topology.get(index) + ":" + dates.get(index));
        }
        return rows;
    }

    private static void assertControlFilesAndOffsetsMatch(Path original, Path rewritten)
            throws IOException {
        assertEquals(
                TestGraphs.control(original.resolve("vertex_count")),
                TestGraphs.control(rewritten.resolve("vertex_count")));
        for (int partition = 0; partition < PARTITIONS; partition++) {
            assertEquals(
                    TestGraphs.control(original.resolve("edge_count" + partition)),
                    TestGraphs.control(rewritten.resolve("edge_count" + partition)));
            assertEquals(
                    TestGraphs.offsets(original, partition),
                    TestGraphs.offsets(rewritten, partition));
        }
    }

    private static List<Long> destinations(OrderedSourceEdgeReader reader, long source)
            throws IOException {
        List<Long> values = new ArrayList<>();
        try (EdgeCursor cursor = reader.neighbors(source)) {
            while (cursor.next()) {
                values.add(cursor.edge().destination());
            }
        }
        return values;
    }
}
