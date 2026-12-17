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

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;

/**
 * Encodes and decodes the GraphAr control files ({@code vertex_count}, {@code edge_count<p>}): one
 * fixed-width little-endian INT64. The codec does no I/O, so engines write the bytes with their own
 * file system.
 */
public final class ControlFileCodec {
    /** The size of a control file in bytes. */
    public static final int SIZE = Long.BYTES;

    private ControlFileCodec() {}

    /**
     * Encodes a count.
     *
     * @param value a non-negative count
     * @return the eight bytes of the control file
     */
    public static byte[] encode(long value) {
        if (value < 0) {
            throw new IllegalArgumentException(
                    "A control file value must be non-negative: " + value);
        }
        return ByteBuffer.allocate(SIZE).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array();
    }

    /**
     * Decodes a control file.
     *
     * @param bytes the content of the control file
     * @return the stored count
     */
    public static long decode(byte[] bytes) {
        Objects.requireNonNull(bytes, "Control file bytes cannot be null.");
        if (bytes.length != SIZE) {
            throw new IllegalArgumentException(
                    "A control file must hold exactly "
                            + SIZE
                            + " bytes, not "
                            + bytes.length
                            + ".");
        }
        return ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getLong();
    }
}
