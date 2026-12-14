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
import static org.junit.Assert.assertThrows;

import java.util.ArrayList;
import java.util.List;
import org.junit.Test;

public class OffsetMaintainerTest {
    private final List<Long> offsets = new ArrayList<>();

    @Test
    public void repeatsTheRunningCountForVerticesWithoutEdges() throws Exception {
        OffsetMaintainer maintainer = new OffsetMaintainer(8, 12, offsets::add);

        maintainer.place(9, 0);
        maintainer.place(9, 1);
        maintainer.place(11, 2);
        maintainer.finish(3);

        assertEquals(List.of(0L, 0L, 2L, 2L, 3L), offsets);
        assertEquals(5, maintainer.offsetCount());
    }

    @Test
    public void emptyPartitionHasOnlyZeroOffsets() throws Exception {
        OffsetMaintainer maintainer = new OffsetMaintainer(0, 3, offsets::add);

        maintainer.finish(0);

        assertEquals(List.of(0L, 0L, 0L, 0L), offsets);
    }

    @Test
    public void rejectsVerticesOutOfOrderOrOutsideThePartition() throws Exception {
        OffsetMaintainer maintainer = new OffsetMaintainer(4, 8, offsets::add);
        maintainer.place(6, 0);

        assertThrows(IllegalStateException.class, () -> maintainer.place(5, 1));
        assertThrows(IllegalStateException.class, () -> maintainer.place(8, 1));
    }
}
