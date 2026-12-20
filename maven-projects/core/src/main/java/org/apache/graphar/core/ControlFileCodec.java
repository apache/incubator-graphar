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
 * fixed-width little-endian INT64 that holds a non-negative count. The codec does no I/O, so
 * engines read and write the bytes with their own file system.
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
     * @throws IllegalArgumentException if the value is negative
     */
    public static byte[] encode(long value) {
        checkValue(value);
        return ByteBuffer.allocate(SIZE).order(ByteOrder.LITTLE_ENDIAN).putLong(value).array();
    }

    /**
     * Decodes a control file.
     *
     * @param bytes the content of the control file
     * @return the stored count
     * @throws IllegalArgumentException if the content is not {@link #SIZE} bytes or holds a
     *     negative value
     */
    public static long decode(byte[] bytes) {
        Objects.requireNonNull(bytes, "Control file bytes cannot be null.");
        checkSize(bytes.length);
        long value = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getLong();
        checkValue(value);
        return value;
    }

    /**
     * Checks the size of a control file before its content is read, so a reader never loads a file
     * of unexpected size.
     *
     * <p>{@link #decode(byte[])} checks the length of the bytes it is given, not the length of the
     * file. A reader that fills a fixed {@link #SIZE}-byte buffer must call this method first for
     * correctness: a 9-byte file fills the buffer, and {@code decode} cannot see the trailing byte.
     * Calling it first also avoids loading a large file into memory.
     *
     * @param size the size of the file in bytes
     * @throws IllegalArgumentException if the size is not {@link #SIZE}
     */
    public static void checkSize(long size) {
        if (size != SIZE) {
            throw new IllegalArgumentException(
                    "A control file must hold exactly one INT64 ("
                            + SIZE
                            + " bytes), not "
                            + size
                            + " bytes.");
        }
    }

    private static void checkValue(long value) {
        if (value < 0) {
            throw new IllegalArgumentException(
                    "A control file value must be non-negative: " + value + ".");
        }
    }
}
