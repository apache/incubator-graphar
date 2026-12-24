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
import static org.apache.graphar.writer.TestGraphs.edgeOf;
import static org.junit.Assert.assertEquals;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.reader.DegreeStats;
import org.apache.graphar.reader.EdgeCursor;
import org.apache.graphar.reader.GraphEdge;
import org.apache.graphar.reader.GraphReader;
import org.apache.graphar.reader.OrderedSourceEdgeReader;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Writes edges through {@link GraphWriter} and reads them back with the upstream reader. */
public class GraphWriterRoundTripTest {
    @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    private static final long VERTICES = 10;

    private static List<EdgeRecord> edges() {
        return List.of(
                edgeOf(5, 1, "weight", 1.5, "label", "a"),
                edgeOf(0, 3, "weight", 2.5, "label", null),
                edgeOf(9, 0, "weight", 3.5, "label", "c"),
                edgeOf(0, 1, "weight", 4.5, "label", "d"),
                edgeOf(5, 7, "weight", 5.5, "label", "e"),
                edgeOf(2, 2, "weight", 6.5, "label", "f"),
                edgeOf(5, 1, "weight", 7.5, "label", "g"),
                edgeOf(6, 4, "weight", 8.5, "label", "h"),
                edgeOf(4, 9, "weight", 9.5, "label", "i"));
    }

    private EdgeInfo edgeInfo() {
        return TestGraphs.edge(
                3,
                4,
                TestGraphs.group("weight/", new Property("weight", DataType.DOUBLE, false, false)),
                TestGraphs.group("label/", new Property("label", DataType.STRING, false, true)));
    }

    @Test
    public void orderedBySourceReopensThroughTheUpstreamReader() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph = TestGraphs.graph(edgeInfo(), root.toUri());

        EdgeWriteStats stats =
                TestGraphs.writer(graph, root)
                        .writeEdges(
                                "person",
                                "knows",
                                "person",
                                BY_SOURCE,
                                VERTICES,
                                edges().iterator(),
                                EdgeWriteOptions.defaults());

        assertEquals(9, stats.edgeCount());
        assertEquals(3, stats.partitionCount());
        OrderedSourceEdgeReader reader =
                new GraphReader(graph, root.toUri(), STORAGE, new ParquetPhysicalReader(STORAGE))
                        .edge("person", "knows", "person");
        assertEquals(VERTICES, reader.vertexCount());
        assertEquals(9, reader.edgeCount());
        List<EdgeRecord> expected = TestGraphs.sorted(edges(), BY_SOURCE);
        assertEquals(describe(expected), scan(reader.scanEdges(List.of("weight", "label"))));
        assertEquals(List.of(1L, 1L, 7L), destinations(reader.neighbors(5)));
        assertEquals(List.of(1L, 3L), destinations(reader.neighbors(0)));
        assertEquals(List.of(), destinations(reader.neighbors(1)));
        assertEquals(List.of(), destinations(reader.neighbors(7)));
        assertEquals(List.of(0L), destinations(reader.neighbors(9)));
        assertEquals(
                List.of("5:1:{weight=1.5}", "5:1:{weight=7.5}", "5:7:{weight=5.5}"),
                scan(reader.edges(5, List.of("weight"))));
    }

    @Test
    public void everyPropertyTypeSurvivesTheRoundTrip() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        EdgeInfo edgeInfo =
                TestGraphs.edge(
                        2,
                        4,
                        TestGraphs.group(
                                "scalars/",
                                new Property("flag", DataType.BOOL, false, false),
                                new Property("i32", DataType.INT32, false, false),
                                new Property("i64", DataType.INT64, false, true),
                                new Property("f", DataType.FLOAT, false, false),
                                new Property("d", DataType.DOUBLE, false, false),
                                new Property("s", DataType.STRING, false, true),
                                new Property("day", DataType.DATE, false, false),
                                new Property("ts", DataType.TIMESTAMP, false, false)),
                        TestGraphs.group(
                                "lists/",
                                new Property(
                                        "names", DataType.listOf(DataType.STRING), false, true),
                                new Property(
                                        "scores", DataType.listOf(DataType.INT64), false, false),
                                new Property(
                                        "tags", DataType.listOf(DataType.STRING), false, true)));
        GraphInfo graph = TestGraphs.graph(edgeInfo, root.toUri());
        List<EdgeRecord> input = new ArrayList<>();
        for (int index = 0; index < 5; index++) {
            input.add(
                    edgeOf(
                            index % 3,
                            index,
                            "flag",
                            index % 2 == 0,
                            "i32",
                            index * 1000,
                            "i64",
                            index == 3 ? null : (long) index * 10_000_000_000L,
                            "f",
                            index + 0.25f,
                            "d",
                            index + 0.125,
                            "s",
                            index == 2 ? null : "s" + index,
                            "day",
                            LocalDate.of(2020, 1, 1).plusDays(index),
                            "ts",
                            Instant.ofEpochMilli(1_600_000_000_000L + index),
                            "names",
                            index == 1 ? null : List.of("x" + index, "y"),
                            "scores",
                            List.of((long) index, 7L),
                            "tags",
                            index == 4 ? List.of() : List.of("t" + index)));
        }

        TestGraphs.writer(graph, root)
                .writeEdges(
                        edgeInfo,
                        BY_SOURCE,
                        VERTICES,
                        input.iterator(),
                        EdgeWriteOptions.defaults());

        OrderedSourceEdgeReader reader =
                new GraphReader(graph, root.toUri(), STORAGE, new ParquetPhysicalReader(STORAGE))
                        .edge("person", "knows", "person");
        List<String> names =
                List.of(
                        "flag", "i32", "i64", "f", "d", "s", "day", "ts", "names", "scores",
                        "tags");
        assertEquals(describe(TestGraphs.sorted(input, BY_SOURCE)), scan(reader.scanEdges(names)));
    }

    @Test
    public void degreeStatsCountVerticesWithoutEdges() throws Exception {
        // Chunks of 4 vertices: one with edges, one without, one partial with edges.
        OrderedSourceEdgeReader edges =
                reopen(10, edgeOf(1, 0), edgeOf(1, 2), edgeOf(9, 1), edgeOf(9, 2), edgeOf(9, 3));

        assertStats(edges.degreeStats(), 10, 5, 2, 3);
        assertStats(edges.degreeStats(0, 4), 4, 2, 1, 2);
        assertStats(edges.degreeStats(4, 8), 4, 0, 0, 0);
        assertStats(reopen(5).degreeStats(), 5, 0, 0, 0);
        assertStats(reopen(0).degreeStats(), 0, 0, 0, 0);
    }

    @Test
    public void orderedByDestinationIsSortedAndAlignedInDirectParquetReads() throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph = TestGraphs.graph(edgeInfo(), root.toUri());

        EdgeWriteStats stats =
                TestGraphs.writer(graph, root)
                        .writeEdges(
                                "person",
                                "knows",
                                "person",
                                BY_DEST,
                                VERTICES,
                                edges().iterator(),
                                EdgeWriteOptions.defaults());

        assertEquals(9, stats.edgeCount());
        Path layout = root.resolve("edge/person_knows_person/ordered_by_dest");
        assertEquals(VERTICES, TestGraphs.control(layout.resolve("vertex_count")));
        List<EdgeRecord> sorted = TestGraphs.sorted(edges(), BY_DEST);
        List<Long> destinations =
                sorted.stream().map(EdgeRecord::destination).collect(Collectors.toList());
        long total = 0;
        for (long partition = 0; partition < 3; partition++) {
            long start = partition * 4;
            long end = Math.min(start + 4, VERTICES);
            List<EdgeRecord> inPartition =
                    sorted.stream()
                            .filter(e -> e.destination() >= start && e.destination() < end)
                            .collect(Collectors.toList());
            assertEquals(
                    inPartition.stream()
                            .map(e -> List.<Object>of(e.source(), e.destination()))
                            .collect(Collectors.toList()),
                    TestGraphs.adjacency(layout, partition));
            assertEquals(
                    inPartition.stream()
                            .map(e -> List.<Object>of(e.properties().get("weight")))
                            .collect(Collectors.toList()),
                    TestGraphs.property(layout, "weight", partition));
            assertEquals(
                    TestGraphs.expectedOffsets(destinations, start, end),
                    TestGraphs.offsets(layout, partition));
            assertEquals(
                    inPartition.size(),
                    TestGraphs.control(layout.resolve("edge_count" + partition)));
            total += inPartition.size();
        }
        assertEquals(9, total);
    }

    private OrderedSourceEdgeReader reopen(long vertices, EdgeRecord... edges) throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        EdgeInfo edgeInfo = TestGraphs.edge(3, 4);
        GraphInfo graph = TestGraphs.graph(edgeInfo, root.toUri());
        TestGraphs.writer(graph, root)
                .writeEdges(
                        edgeInfo,
                        BY_SOURCE,
                        vertices,
                        List.of(edges).iterator(),
                        EdgeWriteOptions.defaults());
        return new GraphReader(graph, root.toUri(), STORAGE, new ParquetPhysicalReader(STORAGE))
                .edge("person", "knows", "person");
    }

    private static void assertStats(
            DegreeStats stats, long vertices, long edges, long withEdges, long max) {
        assertEquals(vertices, stats.vertexCount());
        assertEquals(edges, stats.edgeCount());
        assertEquals(withEdges, stats.verticesWithEdges());
        assertEquals(max, stats.maxDegree());
        assertEquals(vertices == 0 ? 0 : (double) edges / vertices, stats.average(), 0);
    }

    private static String format(long source, long destination, Map<String, Object> properties) {
        return source + ":" + destination + ":" + new TreeMap<>(properties);
    }

    private static List<String> describe(Collection<EdgeRecord> edges) {
        return edges.stream()
                .map(e -> format(e.source(), e.destination(), e.properties()))
                .collect(Collectors.toList());
    }

    private static List<String> scan(EdgeCursor cursor) throws IOException {
        List<String> rows = new ArrayList<>();
        try (EdgeCursor open = cursor) {
            while (open.next()) {
                GraphEdge edge = open.edge();
                rows.add(format(edge.source(), edge.destination(), edge.properties()));
            }
        }
        return rows;
    }

    private static List<Long> destinations(EdgeCursor cursor) throws IOException {
        List<Long> values = new ArrayList<>();
        try (EdgeCursor open = cursor) {
            while (open.next()) {
                values.add(open.edge().destination());
            }
        }
        return values;
    }
}
