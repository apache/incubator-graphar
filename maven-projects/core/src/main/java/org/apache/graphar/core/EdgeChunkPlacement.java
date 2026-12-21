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

package org.apache.graphar.core;

/**
 * Places the rows of one vertex partition (a "part") of an edge layout into consecutive edge chunks
 * of a fixed size.
 *
 * <p>Every chunk but the last holds exactly {@code chunkSize} rows, so a chunk boundary depends
 * only on the number of rows placed so far. The class does no I/O: a writer asks it where the next
 * row goes and closes the current chunk when {@link #placeRow()} returns {@code true}. Only a full
 * chunk can be followed by another one, so a short chunk is always the last of its part and the
 * writer closes it without calling {@link #nextChunk()}.
 *
 * <p>Instances are not thread-safe.
 */
public final class EdgeChunkPlacement {
    private final long chunkSize;
    private long chunkIndex;
    private long rowsInChunk;
    private long rowsPlaced;

    /**
     * Creates a placement that starts at chunk 0.
     *
     * @param chunkSize the positive number of edge rows per chunk
     */
    public EdgeChunkPlacement(long chunkSize) {
        ChunkMath.validateChunkSize(chunkSize);
        this.chunkSize = chunkSize;
    }

    /** Returns the edge chunk size. */
    public long chunkSize() {
        return chunkSize;
    }

    /** Returns the index of the chunk that receives the next row. */
    public long chunkIndex() {
        return chunkIndex;
    }

    /** Returns the number of rows placed in the current chunk. */
    public long rowsInChunk() {
        return rowsInChunk;
    }

    /** Returns the number of rows placed in all chunks of this part. */
    public long rowsPlaced() {
        return rowsPlaced;
    }

    /**
     * Places one row in the current chunk.
     *
     * @return {@code true} if the current chunk is now full and must be closed with {@link
     *     #nextChunk()}
     */
    public boolean placeRow() {
        if (rowsInChunk == chunkSize) {
            throw new IllegalStateException(
                    "Edge chunk " + chunkIndex + " is full; call nextChunk() first.");
        }
        rowsInChunk++;
        rowsPlaced = Math.addExact(rowsPlaced, 1);
        return rowsInChunk == chunkSize;
    }

    /**
     * Moves to the next chunk.
     *
     * @throws IllegalStateException if the current chunk is not full
     */
    public void nextChunk() {
        if (rowsInChunk != chunkSize) {
            throw new IllegalStateException(
                    "Edge chunk "
                            + chunkIndex
                            + " holds "
                            + rowsInChunk
                            + " of "
                            + chunkSize
                            + " rows; only a full chunk can be followed by another one.");
        }
        chunkIndex++;
        rowsInChunk = 0;
    }
}
