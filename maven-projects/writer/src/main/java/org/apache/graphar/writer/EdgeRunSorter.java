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

import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import org.apache.graphar.core.ChunkMath;
import org.apache.graphar.info.type.AdjListType;

/**
 * Orders unsorted edges by (aligned vertex, other endpoint) with bounded memory: (source,
 * destination) for {@code ordered_by_source} and (destination, source) for {@code ordered_by_dest}.
 *
 * <p>Records are routed to one spill file per vertex partition. A partition is then cut into runs
 * of at most {@code maxRecordsInMemory} records, each sorted in heap and written back, and the runs
 * are merged k-way. Sorting and merging are stable, so parallel edges, which have equal source and
 * destination, keep their input order whatever the run size.
 */
final class EdgeRunSorter implements AutoCloseable {
    private static final int MAX_MERGE_INPUTS = 32;

    /** Receives the edges of one partition in aligned-vertex order. */
    @FunctionalInterface
    interface EdgeSink {
        void accept(EdgeRecord record) throws IOException;
    }

    private final EdgeRecordCodec codec;
    private final boolean alignedBySource;
    private final long vertexChunkSize;
    private final int maxRecordsInMemory;
    private final Path workDirectory;
    private final PartitionSpill spill;
    private long runCount;
    private int peakRecords;

    EdgeRunSorter(
            EdgeRecordCodec codec,
            AdjListType layout,
            long vertexChunkSize,
            int maxRecordsInMemory,
            Path workDirectory) {
        this.codec = codec;
        this.alignedBySource = layout.getAlignedBy().equals("src");
        this.vertexChunkSize = vertexChunkSize;
        this.maxRecordsInMemory = maxRecordsInMemory;
        this.workDirectory = workDirectory;
        this.spill = new PartitionSpill(workDirectory, codec);
    }

    long runCount() {
        return runCount;
    }

    int peakRecords() {
        return peakRecords;
    }

    void add(EdgeRecord record) throws IOException {
        spill.write(ChunkMath.chunkIndex(aligned(record), vertexChunkSize), record);
    }

    void endInput() throws IOException {
        spill.close();
    }

    void drain(long partition, EdgeSink sink) throws IOException {
        Path input = PartitionSpill.path(workDirectory, partition);
        if (!Files.exists(input)) {
            return;
        }
        List<Path> runs = compact(sortedRuns(input, partition), partition);
        merge(runs, sink);
        for (Path run : runs) {
            Files.deleteIfExists(run);
        }
    }

    @Override
    public void close() throws IOException {
        spill.close();
    }

    private List<Path> sortedRuns(Path input, long partition) throws IOException {
        List<Path> runs = new ArrayList<>();
        try (EdgeRecordInput records = new EdgeRecordInput(input, codec)) {
            while (true) {
                List<EdgeRecord> run = new ArrayList<>();
                EdgeRecord record;
                while (run.size() < maxRecordsInMemory && (record = records.next()) != null) {
                    run.add(record);
                }
                if (run.isEmpty()) {
                    break;
                }
                peakRecords = Math.max(peakRecords, run.size());
                run.sort(order());
                Path path = workDirectory.resolve("partition-" + partition + "-run-" + runs.size());
                try (DataOutputStream output = SpillFiles.create(path)) {
                    for (EdgeRecord sorted : run) {
                        codec.write(output, sorted);
                    }
                }
                runs.add(path);
                runCount++;
            }
        }
        Files.delete(input);
        return runs;
    }

    private List<Path> compact(List<Path> initial, long partition) throws IOException {
        List<Path> current = initial;
        int generation = 0;
        while (current.size() > MAX_MERGE_INPUTS) {
            List<Path> next = new ArrayList<>();
            for (int start = 0; start < current.size(); start += MAX_MERGE_INPUTS) {
                List<Path> group =
                        current.subList(start, Math.min(start + MAX_MERGE_INPUTS, current.size()));
                Path merged =
                        workDirectory.resolve(
                                "partition-"
                                        + partition
                                        + "-merge-"
                                        + generation
                                        + "-"
                                        + next.size());
                try (DataOutputStream output = SpillFiles.create(merged)) {
                    merge(group, record -> codec.write(output, record));
                }
                for (Path path : group) {
                    Files.delete(path);
                }
                next.add(merged);
                runCount++;
            }
            current = next;
            generation++;
        }
        return current;
    }

    private void merge(List<Path> runs, EdgeSink sink) throws IOException {
        List<EdgeRecordInput> inputs = new ArrayList<>(runs.size());
        PriorityQueue<Head> heads =
                new PriorityQueue<>(
                        Comparator.comparing((Head head) -> head.record, order())
                                .thenComparingInt(head -> head.run));
        try {
            for (int run = 0; run < runs.size(); run++) {
                EdgeRecordInput input = new EdgeRecordInput(runs.get(run), codec);
                inputs.add(input);
                EdgeRecord record = input.next();
                if (record != null) {
                    heads.add(new Head(run, record));
                }
            }
            while (!heads.isEmpty()) {
                Head head = heads.remove();
                sink.accept(head.record);
                EdgeRecord next = inputs.get(head.run).next();
                if (next != null) {
                    heads.add(new Head(head.run, next));
                }
            }
        } finally {
            SpillFiles.closeAll(inputs);
        }
    }

    private Comparator<EdgeRecord> order() {
        return alignedBySource
                ? Comparator.comparingLong(EdgeRecord::source)
                        .thenComparingLong(EdgeRecord::destination)
                : Comparator.comparingLong(EdgeRecord::destination)
                        .thenComparingLong(EdgeRecord::source);
    }

    private long aligned(EdgeRecord record) {
        return alignedBySource ? record.source() : record.destination();
    }

    private static final class Head {
        private final int run;
        private final EdgeRecord record;

        private Head(int run, EdgeRecord record) {
            this.run = run;
            this.record = record;
        }
    }
}
