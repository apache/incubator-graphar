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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import org.junit.Test;

public class EdgeChunkPlacementTest {
    @Test
    public void fillsEveryChunkToItsSizeBeforeOpeningTheNext() {
        EdgeChunkPlacement placement = new EdgeChunkPlacement(2);

        assertFalse(placement.placeRow());
        assertTrue(placement.placeRow());
        assertEquals(0, placement.chunkIndex());
        assertEquals(2, placement.rowsInChunk());
        placement.nextChunk();
        assertEquals(1, placement.chunkIndex());
        assertEquals(0, placement.rowsInChunk());
        assertFalse(placement.placeRow());
        assertEquals(3, placement.rowsPlaced());
    }

    @Test
    public void rejectsAFullChunk() {
        EdgeChunkPlacement placement = new EdgeChunkPlacement(1);
        assertTrue(placement.placeRow());
        assertThrows(IllegalStateException.class, placement::placeRow);
    }

    @Test
    public void rejectsMovingPastAShortChunk() {
        EdgeChunkPlacement placement = new EdgeChunkPlacement(2);
        assertThrows(IllegalStateException.class, placement::nextChunk);

        assertFalse(placement.placeRow());
        assertThrows(IllegalStateException.class, placement::nextChunk);
        assertEquals(0, placement.chunkIndex());
        assertEquals(1, placement.rowsInChunk());
    }

    @Test
    public void rejectsANonPositiveChunkSize() {
        assertThrows(IllegalArgumentException.class, () -> new EdgeChunkPlacement(0));
    }
}
