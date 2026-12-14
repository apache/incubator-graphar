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
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.storage.PositionOutput;
import org.apache.graphar.storage.Storage;

/** Writes the fixed-width little-endian INT64 control files prescribed by GraphAr. */
final class ControlFiles {
    private final Storage storage;
    private final URI datasetRoot;
    private final WriteMode mode;

    ControlFiles(Storage storage, URI datasetRoot, WriteMode mode) {
        this.storage = storage;
        this.datasetRoot = datasetRoot;
        this.mode = mode;
    }

    URI resolve(URI uri) {
        return DatasetUris.resolve(datasetRoot, uri);
    }

    boolean exists(URI uri) throws IOException {
        return storage.exists(resolve(uri));
    }

    void writeLong(URI uri, long value) throws IOException {
        byte[] bytes =
                ByteBuffer.allocate(Long.BYTES)
                        .order(ByteOrder.LITTLE_ENDIAN)
                        .putLong(value)
                        .array();
        try (PositionOutput output = open(resolve(uri))) {
            output.write(bytes);
        }
    }

    private PositionOutput open(URI uri) throws IOException {
        return mode == WriteMode.CREATE_NEW
                ? storage.outputFile(uri).create()
                : storage.outputFile(uri).createOrOverwrite();
    }
}
