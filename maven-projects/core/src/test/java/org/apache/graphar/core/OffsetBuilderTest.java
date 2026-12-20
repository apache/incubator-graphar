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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.util.ArrayList;
import java.util.List;
import org.junit.Test;

public class OffsetBuilderTest {
    private final List<Long> offsets = new ArrayList<>();

    @Test
    public void repeatsTheRunningCountForVerticesWithoutEdges() throws Exception {
        OffsetBuilder builder = new OffsetBuilder(8, 12, offsets::add);

        builder.place(9, 0);
        builder.place(9, 1);
        builder.place(11, 2);
        builder.finish(3);

        assertEquals(List.of(0L, 0L, 2L, 2L, 3L), offsets);
        assertEquals(5, builder.offsetCount());
    }

    @Test
    public void emptyPartitionHasOnlyZeroOffsets() throws Exception {
        OffsetBuilder builder = new OffsetBuilder(0, 3, offsets::add);

        builder.finish(0);

        assertEquals(List.of(0L, 0L, 0L, 0L), offsets);
    }

    @Test
    public void lastVertexChunkIsNotPadded() throws Exception {
        // 6 vertices, chunk size 4: the last chunk holds 2 vertices with 2 and 1 edges.
        OffsetBuilder builder = OffsetBuilder.forVertexChunk(1, 4, 6, offsets::add);

        builder.place(4, 0);
        builder.place(4, 1);
        builder.place(5, 2);
        builder.finish(3);

        assertEquals(List.of(0L, 2L, 3L), offsets);
    }

    @Test
    public void rejectsVerticesOutOfOrderOrOutsideThePartition() throws Exception {
        OffsetBuilder builder = new OffsetBuilder(4, 8, offsets::add);
        builder.place(6, 0);

        assertThrows(IllegalStateException.class, () -> builder.place(5, 1));
        assertThrows(IllegalStateException.class, () -> builder.place(8, 1));
    }

    @Test
    public void rejectsUseAfterFinish() throws Exception {
        OffsetBuilder builder = new OffsetBuilder(0, 2, offsets::add);
        builder.finish(0);

        assertThrows(IllegalStateException.class, () -> builder.place(1, 0));
        assertThrows(IllegalStateException.class, () -> builder.finish(0));
    }

    @Test
    public void rejectsAnInvalidPartition() {
        assertThrows(IllegalArgumentException.class, () -> new OffsetBuilder(-1, 2, offsets::add));
        assertThrows(IllegalArgumentException.class, () -> new OffsetBuilder(3, 2, offsets::add));
        assertThrows(NullPointerException.class, () -> new OffsetBuilder(0, 2, null));
        assertThrows(
                IllegalArgumentException.class,
                () -> OffsetBuilder.forVertexChunk(2, 4, 6, offsets::add));
    }

    @Test
    public void rejectsAnEdgeCountThatGoesBack() throws Exception {
        OffsetBuilder builder = new OffsetBuilder(0, 4, offsets::add);
        assertThrows(IllegalStateException.class, () -> builder.place(0, -1));

        builder.place(0, 0);
        builder.place(1, 1);
        builder.place(1, 2);

        assertThrows(IllegalStateException.class, () -> builder.place(2, 2));
        assertThrows(IllegalStateException.class, () -> builder.place(3, 1));
        assertThrows(IllegalStateException.class, () -> builder.finish(2));
        // Nothing past the offsets of the accepted edges was emitted by the rejected calls.
        assertEquals(List.of(0L, 1L), offsets);

        builder.finish(3);
        assertEquals(List.of(0L, 1L, 3L, 3L, 3L), offsets);
    }

    @Test
    public void acceptsGapsBetweenEdgeCounts() throws Exception {
        // A caller may report only the first edge of each vertex.
        OffsetBuilder builder = new OffsetBuilder(0, 3, offsets::add);
        builder.place(0, 0);
        builder.place(2, 5);
        builder.finish(7);

        assertEquals(List.of(0L, 5L, 5L, 7L), offsets);
    }

    @Test
    public void rejectsAVertexChunkOfAnEmptyVertexType() {
        assertThrows(
                IllegalArgumentException.class,
                () -> OffsetBuilder.forVertexChunk(0, 4, 0, offsets::add));
        assertEquals(List.of(), offsets);
    }

    @Test
    public void overflowingEdgeCountEmitsNothing() throws Exception {
        OffsetBuilder builder = new OffsetBuilder(0, 3, offsets::add);
        builder.place(0, 0);

        assertThrows(ArithmeticException.class, () -> builder.place(1, Long.MAX_VALUE));
        assertEquals(List.of(0L), offsets);

        builder.place(1, 1);
        builder.finish(2);
        assertEquals(List.of(0L, 1L, 2L, 2L), offsets);
    }

    @Test
    public void firstEdgeMustHaveNoEdgesBeforeIt() throws Exception {
        OffsetBuilder builder = new OffsetBuilder(0, 3, offsets::add);

        assertThrows(IllegalStateException.class, () -> builder.place(2, 3));
        assertEquals(List.of(0L), offsets);

        builder.place(2, 0);
        builder.finish(1);
        assertEquals(List.of(0L, 0L, 0L, 1L), offsets);
    }

    @Test
    public void partitionWithoutPlacedEdgesMustFinishWithZero() throws Exception {
        OffsetBuilder builder = new OffsetBuilder(0, 3, offsets::add);

        assertThrows(IllegalStateException.class, () -> builder.finish(2));
        assertEquals(List.of(0L), offsets);

        builder.finish(0);
        assertEquals(List.of(0L, 0L, 0L, 0L), offsets);
    }
}
