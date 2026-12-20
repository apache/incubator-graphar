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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import org.junit.Test;

public class ControlFileCodecTest {
    @Test
    public void encodesLittleEndianInt64() {
        assertArrayEquals(new byte[] {1, 1, 0, 0, 0, 0, 0, 0}, ControlFileCodec.encode(257));
        assertArrayEquals(new byte[8], ControlFileCodec.encode(0));
    }

    @Test
    public void decodesWhatItEncodes() {
        assertEquals(0L, ControlFileCodec.decode(ControlFileCodec.encode(0)));
        assertEquals(257L, ControlFileCodec.decode(ControlFileCodec.encode(257)));
        assertEquals(
                Long.MAX_VALUE, ControlFileCodec.decode(ControlFileCodec.encode(Long.MAX_VALUE)));
    }

    @Test
    public void rejectsNegativeValues() {
        assertThrows(IllegalArgumentException.class, () -> ControlFileCodec.encode(-1));
        byte[] minusOne = {-1, -1, -1, -1, -1, -1, -1, -1};
        assertThrows(IllegalArgumentException.class, () -> ControlFileCodec.decode(minusOne));
    }

    @Test
    public void rejectsContentThatIsNotOneInt64() {
        assertThrows(IllegalArgumentException.class, () -> ControlFileCodec.decode(new byte[7]));
        assertThrows(IllegalArgumentException.class, () -> ControlFileCodec.decode(new byte[9]));
        assertThrows(NullPointerException.class, () -> ControlFileCodec.decode(null));
        assertThrows(IllegalArgumentException.class, () -> ControlFileCodec.checkSize(0));
        ControlFileCodec.checkSize(ControlFileCodec.SIZE);
    }
}
