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

import java.io.Closeable;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.apache.graphar.core.EdgeChunkPlacement;
import org.apache.graphar.core.OffsetBuilder;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.type.AdjListType;

/**
 * Publishes one vertex partition of an ordered adjacency layout from edges that arrive in
 * aligned-vertex order.
 *
 * <p>Edges are collected into one spill file per edge chunk. A full chunk is written together with
 * its property chunks and deleted at once, so heap use does not depend on the chunk size. {@link
 * EdgeChunkPlacement} decides where a row goes and {@link OffsetBuilder} what the offsets are;
 * {@link EdgeChunkWriter} does the physical writes.
 */
final class EdgePartitionWriter implements Closeable {
    private final EdgeInfo edgeInfo;
    private final AdjListType layout;
    private final long partition;
    private final Path workDirectory;
    private final EdgeRecordCodec codec;
    private final EdgeChunkWriter chunks;
    private final ControlFiles files;
    private final EdgeChunkPlacement placement;
    private final OffsetBuilder offsets;
    private final Path offsetPath;
    private final DataOutputStream offsetOutput;
    private long edgeCount;
    private Path chunkPath;
    private DataOutputStream chunkOutput;

    EdgePartitionWriter(
            EdgeInfo edgeInfo,
            AdjListType layout,
            long partition,
            long firstVertex,
            long endVertex,
            Path workDirectory,
            EdgeRecordCodec codec,
            EdgeChunkWriter chunks,
            ControlFiles files)
            throws IOException {
        this.edgeInfo = edgeInfo;
        this.layout = layout;
        this.partition = partition;
        this.workDirectory = workDirectory;
        this.codec = codec;
        this.chunks = chunks;
        this.files = files;
        this.placement = new EdgeChunkPlacement(edgeInfo.getChunkSize());
        this.offsetPath = workDirectory.resolve("offset-" + partition);
        this.offsetOutput = SpillFiles.create(offsetPath);
        this.offsets = new OffsetBuilder(firstVertex, endVertex, offsetOutput::writeLong);
    }

    void accept(EdgeRecord record) throws IOException {
        long vertex = layout.getAlignedBy().equals("src") ? record.source() : record.destination();
        offsets.place(vertex, edgeCount);
        if (chunkOutput == null) {
            chunkPath = workDirectory.resolve("chunk-" + partition + "-" + placement.chunkIndex());
            chunkOutput = SpillFiles.create(chunkPath);
        }
        codec.write(chunkOutput, record);
        edgeCount = Math.addExact(edgeCount, 1);
        if (placement.placeRow()) {
            flushChunk();
            placement.nextChunk();
        }
    }

    long finish() throws IOException {
        flushChunk();
        offsets.finish(edgeCount);
        offsetOutput.close();
        chunks.writeOffsets(partition, offsetPath, offsets.offsetCount());
        files.writeLong(edgeInfo.getEdgesNumFileUri(layout, partition), edgeCount);
        return edgeCount;
    }

    @Override
    public void close() throws IOException {
        try {
            SpillFiles.closeAll(
                    chunkOutput == null
                            ? List.of(offsetOutput)
                            : List.of(offsetOutput, chunkOutput));
        } finally {
            Files.deleteIfExists(offsetPath);
            if (chunkPath != null) {
                Files.deleteIfExists(chunkPath);
            }
        }
    }

    private void flushChunk() throws IOException {
        if (chunkOutput == null) {
            return;
        }
        chunkOutput.close();
        try {
            chunks.writeChunk(
                    partition, placement.chunkIndex(), chunkPath, placement.rowsInChunk());
        } finally {
            Files.deleteIfExists(chunkPath);
            chunkPath = null;
            chunkOutput = null;
        }
    }
}
