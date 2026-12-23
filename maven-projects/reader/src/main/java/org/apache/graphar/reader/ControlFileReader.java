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

package org.apache.graphar.reader;

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.Objects;
import org.apache.graphar.core.ControlFileCodec;
import org.apache.graphar.storage.InputFile;
import org.apache.graphar.storage.SeekableInput;
import org.apache.graphar.storage.Storage;

/** Reads GraphAr control files from storage and decodes them with {@link ControlFileCodec}. */
final class ControlFileReader {
    private ControlFileReader() {}

    static long readNonNegativeLong(Storage storage, URI uri) throws IOException {
        Objects.requireNonNull(storage, "Storage cannot be null.");
        Objects.requireNonNull(uri, "Control file URI cannot be null.");
        InputFile file = storage.inputFile(uri);
        try {
            ControlFileCodec.checkSize(file.size());
            byte[] bytes = new byte[ControlFileCodec.SIZE];
            try (SeekableInput input = file.open()) {
                input.readFully(ByteBuffer.wrap(bytes));
            }
            return ControlFileCodec.decode(bytes);
        } catch (IllegalArgumentException exception) {
            throw new IllegalArgumentException(
                    "Invalid GraphAr control file " + uri + ": " + exception.getMessage(),
                    exception);
        }
    }
}
