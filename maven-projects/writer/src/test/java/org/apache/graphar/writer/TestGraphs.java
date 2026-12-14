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

import static org.junit.Assert.assertEquals;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.graphar.info.AdjacentList;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.io.parquet.ParquetPhysicalWriter;
import org.apache.graphar.storage.local.LocalStorage;

/** Builds small graph metadata and reads written datasets back for the writer tests. */
final class TestGraphs {
    static final LocalStorage STORAGE = new LocalStorage();
    static final AdjListType BY_SOURCE = AdjListType.ordered_by_source;
    static final AdjListType BY_DEST = AdjListType.ordered_by_dest;

    private TestGraphs() {}

    static PropertyGroup group(String prefix, Property... properties) {
        return new PropertyGroup(Arrays.asList(properties), FileType.PARQUET, prefix);
    }

    static EdgeInfo edge(
            long chunkSize,
            long vertexChunkSize,
            FileType fileType,
            List<AdjListType> layouts,
            PropertyGroup... groups) {
        List<AdjacentList> lists = new ArrayList<>();
        for (AdjListType layout : layouts) {
            lists.add(new AdjacentList(layout, fileType, layout.name() + "/"));
        }
        return new EdgeInfo(
                "person",
                "knows",
                "person",
                chunkSize,
                vertexChunkSize,
                vertexChunkSize,
                true,
                URI.create("edge/person_knows_person/"),
                "gar/v1",
                lists,
                Arrays.asList(groups));
    }

    static EdgeInfo edge(long chunkSize, long vertexChunkSize, PropertyGroup... groups) {
        return edge(
                chunkSize, vertexChunkSize, FileType.PARQUET, List.of(BY_SOURCE, BY_DEST), groups);
    }

    static GraphInfo graph(EdgeInfo edge, URI root) {
        PropertyGroup id = group("id/", new Property("id", DataType.INT64, true, false));
        VertexInfo person =
                new VertexInfo("person", 4, List.of(id), URI.create("vertex/person/"), "gar/v1");
        return new GraphInfo(
                "tiny",
                Map.of(URI.create("person.vertex.yml"), person),
                Map.of(URI.create("person_knows_person.edge.yml"), edge),
                root,
                "gar/v1");
    }

    static GraphWriter writer(GraphInfo graph, Path root) {
        return new GraphWriter(graph, root.toUri(), STORAGE, new ParquetPhysicalWriter(STORAGE));
    }

    static EdgeRecord edgeOf(long source, long destination, Object... keyValues) {
        Map<String, Object> properties = new LinkedHashMap<>();
        for (int index = 0; index < keyValues.length; index += 2) {
            properties.put((String) keyValues[index], keyValues[index + 1]);
        }
        return new EdgeRecord(source, destination, properties);
    }

    static List<List<Object>> rows(Path file) throws IOException {
        List<List<Object>> rows = new ArrayList<>();
        try (BatchCursor cursor =
                new ParquetPhysicalReader(STORAGE)
                        .read(ReadRequest.builder(file.toUri()).build())
                        .cursor()) {
            while (cursor.next()) {
                RecordBatch batch = cursor.batch();
                for (int row = 0; row < batch.rowCount(); row++) {
                    List<Object> values = new ArrayList<>();
                    for (int column = 0; column < batch.columnCount(); column++) {
                        values.add(batch.column(column).getObject(row));
                    }
                    rows.add(values);
                }
            }
        }
        return rows;
    }

    static long control(Path file) throws IOException {
        byte[] bytes = Files.readAllBytes(file);
        assertEquals(Long.BYTES, bytes.length);
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getLong();
    }

    static List<Long> offsets(Path layout, long partition) throws IOException {
        return rows(layout.resolve("offset/chunk" + partition)).stream()
                .map(row -> (Long) row.get(0))
                .collect(Collectors.toList());
    }

    static List<List<Object>> adjacency(Path layout, long partition) throws IOException {
        return chunks(layout.resolve("adj_list/part" + partition));
    }

    static List<List<Object>> property(Path layout, String group, long partition)
            throws IOException {
        return chunks(layout.resolve(group + "/part" + partition));
    }

    static List<List<Object>> chunks(Path directory) throws IOException {
        List<List<Object>> rows = new ArrayList<>();
        if (!Files.isDirectory(directory)) {
            return rows;
        }
        List<Path> files;
        try (Stream<Path> list = Files.list(directory)) {
            files =
                    list.sorted(Comparator.comparingInt(TestGraphs::chunkNumber))
                            .collect(Collectors.toList());
        }
        for (Path file : files) {
            rows.addAll(rows(file));
        }
        return rows;
    }

    static int chunkNumber(Path file) {
        return Integer.parseInt(file.getFileName().toString().substring("chunk".length()));
    }

    static List<String> files(Path root) throws IOException {
        try (Stream<Path> paths = Files.walk(root)) {
            return paths.filter(Files::isRegularFile)
                    .map(path -> root.relativize(path).toString())
                    .sorted()
                    .collect(Collectors.toList());
        }
    }

    static List<Long> expectedOffsets(List<Long> alignedIds, long start, long end) {
        List<Long> offsets = new ArrayList<>();
        offsets.add(0L);
        for (long vertex = start; vertex < end; vertex++) {
            long upTo = vertex;
            offsets.add(alignedIds.stream().filter(id -> id >= start && id <= upTo).count());
        }
        return offsets;
    }

    static List<EdgeRecord> sorted(List<EdgeRecord> edges, AdjListType layout) {
        List<EdgeRecord> copy = new ArrayList<>(edges);
        copy.sort(
                layout == BY_SOURCE
                        ? Comparator.comparingLong(EdgeRecord::source)
                                .thenComparingLong(EdgeRecord::destination)
                        : Comparator.comparingLong(EdgeRecord::destination)
                                .thenComparingLong(EdgeRecord::source));
        return copy;
    }
}
