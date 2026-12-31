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

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.graphar.io.ReadReport;
import org.apache.graphar.io.RowRange;

/**
 * The same row range of several GraphAr chunks that GraphAr aligns by row position, such as a
 * topology chunk and its edge property chunks. The chunks are consumed in lockstep and must hold
 * exactly the rows of the range.
 */
final class AlignedRows implements Closeable {
    private final List<ChunkReaders.Chunk> chunks;
    private final List<ChunkRows> streams;
    private final long expectedRows;
    private long rows;

    private AlignedRows(
            List<ChunkReaders.Chunk> chunks, List<ChunkRows> streams, long expectedRows) {
        this.chunks = chunks;
        this.streams = streams;
        this.expectedRows = expectedRows;
    }

    /** Requests {@code range} of every chunk, projected to its columns, and records each report. */
    static AlignedRows open(
            ChunkReaders readers,
            List<ChunkReaders.Chunk> chunks,
            RowRange range,
            List<ReadReport> reports)
            throws IOException {
        List<ChunkRows> streams = new ArrayList<>(chunks.size());
        try {
            for (ChunkReaders.Chunk chunk : chunks) {
                ChunkRows stream = readers.open(chunk, range);
                streams.add(stream);
                reports.add(stream.report());
            }
        } catch (IOException | RuntimeException failure) {
            closeAll(streams, failure);
            throw failure;
        }
        return new AlignedRows(
                List.copyOf(chunks), streams, range.endExclusive() - range.startInclusive());
    }

    /** Advances every chunk by one row, failing if they disagree on where the range ends. */
    boolean next() throws IOException {
        boolean advanced = streams.get(0).next();
        for (int index = 1; index < streams.size(); index++) {
            if (streams.get(index).next() != advanced) {
                throw new IllegalArgumentException(
                        "GraphAr chunk "
                                + chunks.get(index).uri
                                + " is not row-aligned with "
                                + chunks.get(0).uri);
            }
        }
        if (advanced ? ++rows > expectedRows : rows != expectedRows) {
            throw new IllegalArgumentException(
                    "GraphAr chunk "
                            + chunks.get(0).uri
                            + " returned a different row count than its range: expected "
                            + expectedRows);
        }
        return advanced;
    }

    /** Returns a value of the current row from one chunk's projected columns. */
    Object value(int chunk, int column) {
        return streams.get(chunk).value(column);
    }

    /** Returns a vertex ID of the current row, or -1 if the value is not a non-negative INT64. */
    long id(int chunk, int column) {
        return streams.get(chunk).id(column);
    }

    @Override
    public void close() throws IOException {
        IOException failure = closeAll(streams, null);
        if (failure != null) {
            throw failure;
        }
    }

    private static IOException closeAll(List<ChunkRows> streams, Exception primary) {
        IOException failure = null;
        for (ChunkRows stream : streams) {
            try {
                stream.close();
            } catch (IOException exception) {
                if (primary != null) {
                    primary.addSuppressed(exception);
                } else if (failure == null) {
                    failure = exception;
                } else {
                    failure.addSuppressed(exception);
                }
            }
        }
        return failure;
    }
}
