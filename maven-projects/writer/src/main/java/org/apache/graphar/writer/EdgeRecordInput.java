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

import java.io.BufferedInputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/** Reads the edge records of one spill file in the order they were written. */
final class EdgeRecordInput implements Closeable {
    private final DataInputStream input;
    private final EdgeRecordCodec codec;

    EdgeRecordInput(Path path, EdgeRecordCodec codec) throws IOException {
        this.input = new DataInputStream(new BufferedInputStream(Files.newInputStream(path)));
        this.codec = codec;
    }

    EdgeRecord next() throws IOException {
        try {
            return codec.read(input);
        } catch (EOFException end) {
            return null;
        }
    }

    @Override
    public void close() throws IOException {
        input.close();
    }
}
