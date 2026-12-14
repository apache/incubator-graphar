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

import java.io.IOException;

/**
 * Maintains the CSR or CSC offsets of one vertex partition while its edges arrive in aligned-vertex
 * order.
 *
 * <p>A partition of {@code n} vertices has {@code n + 1} offsets. Offset {@code 0} is zero and
 * offset {@code i + 1} is the number of edges whose aligned vertex is one of the first {@code i +
 * 1} vertices of the partition, so a vertex without edges repeats the previous offset.
 */
final class OffsetMaintainer {
    /** Receives the offsets of a partition in order. */
    @FunctionalInterface
    interface Sink {
        void append(long offset) throws IOException;
    }

    private final long endVertex;
    private final Sink sink;
    private long nextVertex;
    private long offsetCount;

    OffsetMaintainer(long firstVertex, long endVertex, Sink sink) throws IOException {
        this.nextVertex = firstVertex;
        this.endVertex = endVertex;
        this.sink = sink;
        append(0);
    }

    long offsetCount() {
        return offsetCount;
    }

    void place(long vertex, long edgesBefore) throws IOException {
        if (vertex < nextVertex || vertex >= endVertex) {
            throw new IllegalStateException(
                    "Edge of vertex "
                            + vertex
                            + " is out of order or outside the partition ["
                            + nextVertex
                            + ", "
                            + endVertex
                            + ").");
        }
        advanceTo(vertex, edgesBefore);
    }

    void finish(long edgeCount) throws IOException {
        advanceTo(endVertex, edgeCount);
    }

    private void advanceTo(long vertex, long edgeCount) throws IOException {
        while (nextVertex < vertex) {
            append(edgeCount);
            nextVertex++;
        }
    }

    private void append(long offset) throws IOException {
        sink.append(offset);
        offsetCount++;
    }
}
