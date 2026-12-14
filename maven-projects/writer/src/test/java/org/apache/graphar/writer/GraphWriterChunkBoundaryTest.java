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

import static org.apache.graphar.writer.TestGraphs.BY_SOURCE;
import static org.apache.graphar.writer.TestGraphs.edgeOf;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.type.DataType;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Chunk and partition edge cases of the writer, checked through direct Parquet reads. */
public class GraphWriterChunkBoundaryTest {
    @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    private final EdgeInfo edgeInfo =
            TestGraphs.edge(
                    3,
                    4,
                    TestGraphs.group(
                            "weight/", new Property("weight", DataType.DOUBLE, false, false)));

    private Path write(long vertices, List<EdgeRecord> edges) throws Exception {
        Path root = temporaryFolder.newFolder().toPath();
        GraphInfo graph = TestGraphs.graph(edgeInfo, root.toUri());
        TestGraphs.writer(graph, root)
                .writeEdges(
                        edgeInfo,
                        BY_SOURCE,
                        vertices,
                        edges.iterator(),
                        EdgeWriteOptions.defaults());
        return root.resolve("edge/person_knows_person/ordered_by_source");
    }

    private static List<EdgeRecord> fromSource(long source, int count) {
        List<EdgeRecord> edges = new ArrayList<>();
        for (int index = 0; index < count; index++) {
            edges.add(edgeOf(source, index, "weight", (double) index));
        }
        return edges;
    }

    private static long rowCount(Path chunk) throws Exception {
        return TestGraphs.rows(chunk).size();
    }

    @Test
    public void edgesExactlyFillingOneChunkWriteNoSecondChunk() throws Exception {
        Path layout = write(4, fromSource(1, 3));

        assertTrue(Files.exists(layout.resolve("adj_list/part0/chunk0")));
        assertFalse(Files.exists(layout.resolve("adj_list/part0/chunk1")));
        assertFalse(Files.exists(layout.resolve("weight/part0/chunk1")));
        assertEquals(3, rowCount(layout.resolve("adj_list/part0/chunk0")));
        assertEquals(3, TestGraphs.control(layout.resolve("edge_count0")));
        assertEquals(List.of(0L, 0L, 3L, 3L, 3L), TestGraphs.offsets(layout, 0));
    }

    @Test
    public void edgesFillingTwoChunksExactlyWriteNoThirdChunk() throws Exception {
        Path layout = write(4, fromSource(1, 6));

        assertEquals(3, rowCount(layout.resolve("adj_list/part0/chunk0")));
        assertEquals(3, rowCount(layout.resolve("adj_list/part0/chunk1")));
        assertFalse(Files.exists(layout.resolve("adj_list/part0/chunk2")));
        assertEquals(List.of(0L, 0L, 6L, 6L, 6L), TestGraphs.offsets(layout, 0));
    }

    @Test
    public void severalEdgeChunksPerPartitionKeepPropertiesAligned() throws Exception {
        Path layout = write(4, fromSource(2, 7));

        assertEquals(3, rowCount(layout.resolve("adj_list/part0/chunk0")));
        assertEquals(3, rowCount(layout.resolve("adj_list/part0/chunk1")));
        assertEquals(1, rowCount(layout.resolve("adj_list/part0/chunk2")));
        assertFalse(Files.exists(layout.resolve("adj_list/part0/chunk3")));
        for (int chunk = 0; chunk < 3; chunk++) {
            List<List<Object>> adjacency =
                    TestGraphs.rows(layout.resolve("adj_list/part0/chunk" + chunk));
            List<List<Object>> weights =
                    TestGraphs.rows(layout.resolve("weight/part0/chunk" + chunk));
            assertEquals(adjacency.size(), weights.size());
            for (int row = 0; row < adjacency.size(); row++) {
                assertEquals(
                        ((Long) adjacency.get(row).get(1)).doubleValue(),
                        (Double) weights.get(row).get(0),
                        0);
            }
        }
        assertEquals(7, TestGraphs.control(layout.resolve("edge_count0")));
    }

    @Test
    public void emptyAndPartialPartitionsStillGetOffsetsAndCounts() throws Exception {
        List<EdgeRecord> edges = new ArrayList<>(fromSource(1, 2));
        edges.addAll(fromSource(9, 4));
        Path layout = write(10, edges);

        assertEquals(List.of(0L, 0L, 2L, 2L, 2L), TestGraphs.offsets(layout, 0));
        assertEquals(List.of(0L, 0L, 0L, 0L, 0L), TestGraphs.offsets(layout, 1));
        assertEquals(List.of(0L, 0L, 4L), TestGraphs.offsets(layout, 2));
        assertEquals(2, TestGraphs.control(layout.resolve("edge_count0")));
        assertEquals(0, TestGraphs.control(layout.resolve("edge_count1")));
        assertEquals(4, TestGraphs.control(layout.resolve("edge_count2")));
        assertFalse(Files.exists(layout.resolve("adj_list/part1")));
        assertFalse(Files.exists(layout.resolve("weight/part1")));
        assertEquals(10, TestGraphs.control(layout.resolve("vertex_count")));
    }

    @Test
    public void noVerticesWritesOnlyTheVertexCount() throws Exception {
        Path layout = write(0, List.of());

        assertEquals(List.of("vertex_count"), TestGraphs.files(layout));
        assertEquals(0, TestGraphs.control(layout.resolve("vertex_count")));
    }

    @Test
    public void noEdgesWritesZeroOffsetsAndCounts() throws Exception {
        Path layout = write(5, List.of());

        assertEquals(List.of(0L, 0L, 0L, 0L, 0L), TestGraphs.offsets(layout, 0));
        assertEquals(List.of(0L, 0L), TestGraphs.offsets(layout, 1));
        assertEquals(0, TestGraphs.control(layout.resolve("edge_count1")));
        assertFalse(Files.exists(layout.resolve("adj_list")));
    }
}
