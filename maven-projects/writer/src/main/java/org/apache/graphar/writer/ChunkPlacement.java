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

/**
 * Places the rows of one partition into consecutive edge chunks of a fixed size.
 *
 * <p>Every chunk but the last holds exactly {@code chunkSize} rows, so a chunk boundary depends
 * only on the number of rows placed so far.
 */
final class ChunkPlacement {
    private final long chunkSize;
    private long chunkIndex;
    private long rowsInChunk;

    ChunkPlacement(long chunkSize) {
        if (chunkSize <= 0) {
            throw new IllegalArgumentException("Edge chunk size must be positive.");
        }
        this.chunkSize = chunkSize;
    }

    long chunkIndex() {
        return chunkIndex;
    }

    long rowsInChunk() {
        return rowsInChunk;
    }

    boolean placeRow() {
        rowsInChunk++;
        return rowsInChunk == chunkSize;
    }

    void nextChunk() {
        chunkIndex++;
        rowsInChunk = 0;
    }
}
