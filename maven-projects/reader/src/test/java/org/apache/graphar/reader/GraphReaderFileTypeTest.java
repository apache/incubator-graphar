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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.ReadCapability;
import org.apache.graphar.io.ReadReport;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.ReadResult;
import org.apache.graphar.io.csv.CsvPhysicalReader;
import org.apache.graphar.io.orc.OrcPhysicalReader;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Test;

/**
 * Reads the CSV and ORC copies of {@code ldbc_sample} through the graph reader, and the Parquet
 * copy through readers that offer fewer capabilities, and compares them with the plain Parquet
 * read.
 */
public class GraphReaderFileTypeTest {
    private static final Path LDBC =
            Path.of("..", "..", "testing", "ldbc_sample").toAbsolutePath().normalize();
    private static final LocalStorage STORAGE = new LocalStorage();
    private static final List<String> NAMES = List.of("id", "firstName", "lastName", "gender");

    private final GraphReader parquet =
            open("parquet", Map.of(FileType.PARQUET, new ParquetPhysicalReader(STORAGE)));

    @Test
    public void csvGraphReadsLikeItsParquetCopy() throws IOException {
        assertSameGraph(open("csv", Map.of(FileType.CSV, new CsvPhysicalReader(STORAGE))));
    }

    @Test
    public void orcGraphReadsLikeItsParquetCopy() throws IOException {
        assertSameGraph(open("orc", Map.of(FileType.ORC, new OrcPhysicalReader(STORAGE))));
    }

    @Test
    public void everyMixOfCapabilitiesReadsTheSameGraph() throws IOException {
        for (Set<ReadCapability> offered :
                List.of(
                        EnumSet.noneOf(ReadCapability.class),
                        EnumSet.of(ReadCapability.PROJECTION),
                        EnumSet.of(ReadCapability.ROW_RANGE))) {
            assertSameGraph(open("parquet", Map.of(FileType.PARQUET, new LimitedReader(offered))));
        }
    }

    @Test
    public void reportsWhatTheFormatCouldNotDo() throws IOException {
        GraphReader csv = open("csv", Map.of(FileType.CSV, new CsvPhysicalReader(STORAGE)));

        try (VertexCursor cursor = csv.vertex("person").scan(150, 160, List.of("lastName"))) {
            assertTrue(cursor.next());
            assertEquals(
                    List.of(
                            new ReadReport(
                                    EnumSet.noneOf(ReadCapability.class),
                                    EnumSet.of(
                                            ReadCapability.PROJECTION, ReadCapability.ROW_RANGE))),
                    cursor.reports());
        }
    }

    @Test
    public void picksTheReaderOfTheDeclaredFileType() throws IOException {
        CapturingPhysicalReader csvReader =
                new CapturingPhysicalReader(new CsvPhysicalReader(STORAGE));
        CapturingPhysicalReader parquetReader =
                new CapturingPhysicalReader(new ParquetPhysicalReader(STORAGE));
        Map<FileType, PhysicalReader> readers =
                Map.of(FileType.CSV, csvReader, FileType.PARQUET, parquetReader);

        open("csv", readers).edge("person", "knows", "person").degree(297);
        assertEquals(1, csvReader.requests.size());
        assertEquals(0, parquetReader.requests.size());

        open("parquet", readers).edge("person", "knows", "person").degree(297);
        assertEquals(1, csvReader.requests.size());
        assertEquals(1, parquetReader.requests.size());
    }

    @Test
    public void aFileTypeWithoutAReaderIsNamed() {
        GraphReader graph =
                open("csv", Map.of(FileType.PARQUET, new ParquetPhysicalReader(STORAGE)));

        IllegalArgumentException error =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> graph.edge("person", "knows", "person").degree(0));

        assertTrue(error.getMessage(), error.getMessage().contains("csv chunk"));
        assertTrue(error.getMessage(), error.getMessage().contains("[parquet]"));
        assertThrows(IllegalArgumentException.class, () -> open("csv", Map.of()));
    }

    private void assertSameGraph(GraphReader actual) throws IOException {
        List<Object> vertices = vertices(actual.vertex("person").scan(0, 903, NAMES));
        assertEquals(903, vertices.size());
        assertEquals(vertices(parquet.vertex("person").scan(0, 903, NAMES)), vertices);
        for (long[] range : new long[][] {{0, 1}, {99, 101}, {150, 420}, {899, 903}, {7, 7}}) {
            Collection<String> some = List.of("gender", "id");
            assertEquals(
                    vertices(parquet.vertex("person").scan(range[0], range[1], some)),
                    vertices(actual.vertex("person").scan(range[0], range[1], some)));
        }

        OrderedSourceEdgeReader expectedOut = parquet.edge("person", "knows", "person");
        OrderedSourceEdgeReader actualOut = actual.edge("person", "knows", "person");
        List<Object> edges = edges(actualOut.scanEdges(List.of("creationDate")));
        assertEquals(6626, edges.size());
        assertEquals(edges(expectedOut.scanEdges(List.of("creationDate"))), edges);
        assertEquals(boxed(expectedOut.degrees(0, 903)), boxed(actualOut.degrees(0, 903)));
        OrderedDestinationEdgeReader expectedIn =
                parquet.incomingEdges("person", "knows", "person");
        OrderedDestinationEdgeReader actualIn = actual.incomingEdges("person", "knows", "person");
        for (long vertex : new long[] {0, 87, 100, 297, 455, 899, 902}) {
            assertEquals(
                    edges(expectedOut.edges(vertex, List.of("creationDate"))),
                    edges(actualOut.edges(vertex, List.of("creationDate"))));
            assertEquals(
                    edges(expectedIn.edges(vertex, List.of())),
                    edges(actualIn.edges(vertex, List.of())));
        }
    }

    private static List<Object> vertices(VertexCursor open) throws IOException {
        List<Object> rows = new ArrayList<>();
        try (VertexCursor cursor = open) {
            while (cursor.next()) {
                rows.add(List.of(cursor.vertex().id(), cursor.vertex().properties()));
            }
        }
        return rows;
    }

    private static List<Object> edges(EdgeCursor open) throws IOException {
        List<Object> rows = new ArrayList<>();
        try (EdgeCursor cursor = open) {
            while (cursor.next()) {
                GraphEdge edge = cursor.edge();
                rows.add(List.of(edge.source(), edge.destination(), edge.properties()));
            }
        }
        return rows;
    }

    private static List<Long> boxed(long[] values) {
        List<Long> boxed = new ArrayList<>();
        for (long value : values) {
            boxed.add(value);
        }
        return boxed;
    }

    private static GraphReader open(String copy, Map<FileType, PhysicalReader> readers) {
        Path directory = LDBC.resolve(copy);
        try {
            GraphInfo info =
                    new LocalFileSystemStringGraphInfoLoader()
                            .loadGraphInfo(directory.resolve("ldbc_sample.graph.yml").toUri());
            return new GraphReader(info, directory.toUri(), STORAGE, readers);
        } catch (IOException exception) {
            throw new IllegalStateException(exception);
        }
    }

    /** A Parquet reader that offers, and accepts requests for, only some capabilities. */
    private static final class LimitedReader implements PhysicalReader {
        private final PhysicalReader delegate = new ParquetPhysicalReader(STORAGE);
        private final Set<ReadCapability> offered;

        LimitedReader(Set<ReadCapability> offered) {
            this.offered = offered;
        }

        @Override
        public Set<ReadCapability> capabilities() {
            return offered;
        }

        @Override
        public ReadResult read(ReadRequest request) throws IOException {
            if (!offered.containsAll(request.requestedCapabilities())) {
                throw new UnsupportedOperationException(request.requestedCapabilities().toString());
            }
            return delegate.read(request);
        }
    }
}
