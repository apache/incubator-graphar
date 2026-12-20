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

import java.io.IOException;
import java.util.Objects;

/**
 * Builds the CSR or CSC offsets of one vertex partition while its edges arrive in aligned-vertex
 * order.
 *
 * <p>A partition of {@code n} vertices has {@code n + 1} offsets. Offset {@code 0} is zero and
 * offset {@code i + 1} is the number of edges whose aligned vertex is one of the first {@code i +
 * 1} vertices of the partition, so a vertex without edges repeats the previous offset. The offsets
 * are streamed to a {@link Sink} as soon as they are known, so memory does not depend on the
 * partition size.
 *
 * <p>The first call to {@link #place(long, long)} records the first edge of the partition, so its
 * count must be {@code 0}. Later counts must strictly increase, since every call records one more
 * edge; gaps are allowed, so a caller may report only the first edge of each vertex. The count
 * passed to {@link #finish(long)} must exceed the last of them, or be {@code 0} if no edge was
 * placed. A count that breaks these rules would produce wrong offsets that still look valid, so it
 * is rejected before anything is emitted, and the builder stays usable.
 *
 * <p>Instances are not thread-safe.
 */
public final class OffsetBuilder {
    /** Receives the offsets of a partition in order. */
    @FunctionalInterface
    public interface Sink {
        /**
         * Appends the next offset.
         *
         * @param offset the offset value
         * @throws IOException if the offset cannot be stored
         */
        void append(long offset) throws IOException;
    }

    private final long endVertex;
    private final Sink sink;
    private long nextVertex;
    private long minEdgeCount;
    private boolean placedAny;
    private long offsetCount;
    private boolean finished;

    /**
     * Creates a builder for the vertices {@code [firstVertex, endVertex)} and emits the leading
     * zero.
     *
     * @param firstVertex the first vertex ID of the partition
     * @param endVertex the first vertex ID after the partition
     * @param sink the receiver of the offsets
     * @throws IOException if the sink fails
     */
    public OffsetBuilder(long firstVertex, long endVertex, Sink sink) throws IOException {
        ChunkMath.validateElementId(firstVertex);
        if (endVertex < firstVertex) {
            throw new IllegalArgumentException(
                    "Partition end must not precede its start: ["
                            + firstVertex
                            + ", "
                            + endVertex
                            + ")");
        }
        this.nextVertex = firstVertex;
        this.endVertex = endVertex;
        this.sink = Objects.requireNonNull(sink, "Offset sink cannot be null.");
        append(0);
    }

    /**
     * Creates a builder for one vertex chunk of an aligned vertex type.
     *
     * @param vertexChunkIndex the vertex chunk (partition) index
     * @param vertexChunkSize the vertex chunk size of the aligned vertex type
     * @param vertexCount the number of vertices of the aligned vertex type
     * @param sink the receiver of the offsets
     * @return a builder that emits {@code width + 1} offsets
     * @throws IOException if the sink fails
     * @throws IllegalArgumentException if {@code vertexChunkIndex} is not a chunk of {@code
     *     vertexCount} vertices; a vertex type without vertices has no chunks
     */
    public static OffsetBuilder forVertexChunk(
            long vertexChunkIndex, long vertexChunkSize, long vertexCount, Sink sink)
            throws IOException {
        long first = Math.multiplyExact(vertexChunkIndex, vertexChunkSize);
        long width = ChunkMath.chunkWidth(vertexCount, vertexChunkSize, vertexChunkIndex);
        return new OffsetBuilder(first, first + width, sink);
    }

    /** Returns the number of offsets emitted so far. */
    public long offsetCount() {
        return offsetCount;
    }

    /**
     * Records that the next edge belongs to {@code vertex}.
     *
     * @param vertex the aligned vertex of the edge
     * @param edgesBefore the number of edges of this partition placed before this edge
     * @throws IOException if the sink fails
     * @throws IllegalStateException if the vertex is out of order or outside the partition, if this
     *     is the first edge and {@code edgesBefore} is not {@code 0}, or if {@code edgesBefore}
     *     does not exceed the count of the previous edge
     * @throws ArithmeticException if {@code edgesBefore} is {@link Long#MAX_VALUE}
     */
    public void place(long vertex, long edgesBefore) throws IOException {
        if (finished) {
            throw new IllegalStateException("The offsets of this partition are already finished.");
        }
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
        if (!placedAny && edgesBefore != 0) {
            throw new IllegalStateException(
                    "The first edge of a partition has no edges before it, got "
                            + edgesBefore
                            + ".");
        }
        requireEdgeCount(edgesBefore);
        // Computed before any offset is emitted, so an overflow leaves the builder unchanged.
        long nextMinEdgeCount = Math.addExact(edgesBefore, 1);
        advanceTo(vertex, edgesBefore);
        minEdgeCount = nextMinEdgeCount;
        placedAny = true;
    }

    /**
     * Emits the remaining offsets of the partition.
     *
     * @param edgeCount the total number of edges in the partition
     * @throws IOException if the sink fails
     * @throws IllegalStateException if {@code edgeCount} is less than the number of edges placed,
     *     or is not {@code 0} when no edge was placed
     */
    public void finish(long edgeCount) throws IOException {
        if (finished) {
            throw new IllegalStateException("The offsets of this partition are already finished.");
        }
        if (!placedAny && edgeCount != 0) {
            throw new IllegalStateException(
                    "No edge was placed in this partition, so its edge count must be 0, got "
                            + edgeCount
                            + ".");
        }
        requireEdgeCount(edgeCount);
        advanceTo(endVertex, edgeCount);
        finished = true;
    }

    private void requireEdgeCount(long edgeCount) {
        if (edgeCount < minEdgeCount) {
            throw new IllegalStateException(
                    "Edge count "
                            + edgeCount
                            + " goes back; it must be at least "
                            + minEdgeCount
                            + ".");
        }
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
