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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.info.type.DataType;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/** Bounded-memory sorting: spilled output equals in-memory output and is order independent. */
public class GraphWriterSpillTest {
    private static final long VERTICES = 13;

    @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    private final EdgeInfo edgeInfo =
            TestGraphs.edge(
                    5,
                    4,
                    TestGraphs.group(
                            "weight/", new Property("weight", DataType.DOUBLE, false, false)));

    private EdgeWriteStats write(
            Path root, AdjListType layout, List<EdgeRecord> edges, EdgeWriteOptions options)
            throws Exception {
        GraphInfo graph = TestGraphs.graph(edgeInfo, root.toUri());
        return TestGraphs.writer(graph, root)
                .writeEdges(edgeInfo, layout, VERTICES, edges.iterator(), options);
    }

    private static List<EdgeRecord> randomEdges(int count, long seed) {
        Random random = new Random(seed);
        List<EdgeRecord> edges = new ArrayList<>();
        for (int index = 0; index < count; index++) {
            edges.add(
                    edgeOf(
                            random.nextInt((int) VERTICES),
                            random.nextInt((int) VERTICES),
                            "weight",
                            (double) index));
        }
        return edges;
    }

    private static void assertSameDataset(Path expected, Path actual) throws Exception {
        List<String> files = TestGraphs.files(expected);
        assertEquals(files, TestGraphs.files(actual));
        for (String file : files) {
            if (file.contains("count")) {
                assertEquals(
                        TestGraphs.control(expected.resolve(file)),
                        TestGraphs.control(actual.resolve(file)));
            } else {
                assertEquals(
                        file,
                        TestGraphs.rows(expected.resolve(file)),
                        TestGraphs.rows(actual.resolve(file)));
            }
        }
    }

    @Test
    public void spilledOutputEqualsInMemoryOutputForBothLayouts() throws Exception {
        List<EdgeRecord> edges = randomEdges(120, 7);
        for (AdjListType layout : List.of(BY_SOURCE, BY_DEST)) {
            Path inMemory = temporaryFolder.newFolder().toPath();
            EdgeWriteStats reference = write(inMemory, layout, edges, EdgeWriteOptions.defaults());
            assertEquals(4, reference.spillRunCount());
            for (int bound : new int[] {1, 2, 3, 7, 20}) {
                Path spilled = temporaryFolder.newFolder().toPath();
                EdgeWriteStats stats = write(spilled, layout, edges, new EdgeWriteOptions(bound));

                assertEquals(120, stats.edgeCount());
                assertEquals(bound, stats.peakRecordsBuffered());
                assertTrue(stats.spillRunCount() > reference.spillRunCount());
                assertSameDataset(inMemory, spilled);
            }
        }
    }

    @Test
    public void inputOrderDoesNotChangeAdjacencyOrPropertyRows() throws Exception {
        List<EdgeRecord> edges = new ArrayList<>();
        for (int index = 0; index < 120; index++) {
            long source = (index * 7L) % VERTICES;
            long destination = (index * 11L) % VERTICES;
            edges.add(edgeOf(source, destination, "weight", source * 100.0 + destination));
        }
        edges.add(edgeOf(3, 3, "weight", 303.0));
        edges.add(edgeOf(3, 3, "weight", 303.0));
        List<EdgeRecord> shuffled = new ArrayList<>(edges);
        Collections.shuffle(shuffled, new Random(11));
        List<EdgeRecord> reversed = new ArrayList<>(edges);
        Collections.reverse(reversed);
        for (AdjListType layout : List.of(BY_SOURCE, BY_DEST)) {
            Path reference = temporaryFolder.newFolder().toPath();
            write(reference, layout, edges, EdgeWriteOptions.defaults());
            Path other = temporaryFolder.newFolder().toPath();
            write(other, layout, shuffled, new EdgeWriteOptions(4));
            Path third = temporaryFolder.newFolder().toPath();
            write(third, layout, reversed, new EdgeWriteOptions(1));

            assertSameDataset(reference, other);
            assertSameDataset(reference, third);
        }
    }

    @Test
    public void adjacencyIsSortedByBothEndpoints() throws Exception {
        List<EdgeRecord> edges = randomEdges(200, 3);
        for (AdjListType layout : List.of(BY_SOURCE, BY_DEST)) {
            Path root = temporaryFolder.newFolder().toPath();
            write(root, layout, edges, new EdgeWriteOptions(9));
            Path directory = root.resolve("edge/person_knows_person/" + layout.name());
            List<List<Object>> rows = new ArrayList<>();
            for (long partition = 0; partition < 4; partition++) {
                rows.addAll(TestGraphs.adjacency(directory, partition));
            }
            assertEquals(200, rows.size());
            for (int index = 1; index < rows.size(); index++) {
                long[] previous = key(rows.get(index - 1), layout);
                long[] current = key(rows.get(index), layout);
                assertTrue(
                        previous[0] < current[0]
                                || (previous[0] == current[0] && previous[1] <= current[1]));
            }
        }
    }

    private static long[] key(List<Object> row, AdjListType layout) {
        long source = (Long) row.get(0);
        long destination = (Long) row.get(1);
        return layout == BY_SOURCE
                ? new long[] {source, destination}
                : new long[] {destination, source};
    }

    @Test
    public void parallelEdgesKeepInputOrderWhateverTheRunSize() throws Exception {
        List<EdgeRecord> edges = new ArrayList<>();
        for (int index = 0; index < 40; index++) {
            edges.add(edgeOf(2, 5, "weight", (double) index));
        }
        for (int bound : new int[] {1, 3, 100}) {
            Path root = temporaryFolder.newFolder().toPath();
            write(root, BY_SOURCE, edges, new EdgeWriteOptions(bound));
            Path directory = root.resolve("edge/person_knows_person/ordered_by_source");

            List<Double> weights = new ArrayList<>();
            for (List<Object> row : TestGraphs.property(directory, "weight", 0)) {
                weights.add((Double) row.get(0));
            }
            List<Double> expected = new ArrayList<>();
            for (int index = 0; index < 40; index++) {
                expected.add((double) index);
            }
            assertEquals(expected, weights);
        }
    }

    @Test
    public void workDirectoryIsDeletedAfterSuccess() throws Exception {
        Path work = temporaryFolder.newFolder().toPath();
        Path root = temporaryFolder.newFolder().toPath();

        write(
                root,
                BY_SOURCE,
                randomEdges(100, 5),
                new EdgeWriteOptions(4).withWorkDirectory(work));

        assertEquals(0, Files.list(work).count());
    }

    @Test
    public void workDirectoryIsDeletedAfterFailure() throws Exception {
        Path work = temporaryFolder.newFolder().toPath();
        Path root = temporaryFolder.newFolder().toPath();
        List<EdgeRecord> edges = new ArrayList<>(randomEdges(100, 5));
        edges.add(edgeOf(VERTICES, 0, "weight", 1.0));

        assertThrows(
                IllegalArgumentException.class,
                () ->
                        write(
                                root,
                                BY_SOURCE,
                                edges,
                                new EdgeWriteOptions(4).withWorkDirectory(work)));

        assertEquals(0, Files.list(work).count());
        assertEquals(List.of(), TestGraphs.files(root));
    }
}
