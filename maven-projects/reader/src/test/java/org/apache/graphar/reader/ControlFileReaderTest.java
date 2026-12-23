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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ControlFileReaderTest {
    @Rule public final TemporaryFolder temp = new TemporaryFolder();

    @Test
    public void readsOneLittleEndianInt64() throws IOException {
        assertEquals(257L, read(new byte[] {1, 1, 0, 0, 0, 0, 0, 0}));
    }

    @Test
    public void rejectsTrailingBytesAfterAValidInt64() throws IOException {
        // The first eight bytes decode to 257, so only the size check catches the ninth byte.
        Path file = write(new byte[] {1, 1, 0, 0, 0, 0, 0, 0, 0});

        assertThrows(
                IllegalArgumentException.class,
                () -> ControlFileReader.readNonNegativeLong(new LocalStorage(), file.toUri()));
    }

    @Test
    public void rejectsShortFile() throws IOException {
        Path file = write(new byte[] {1, 1, 0, 0, 0, 0, 0});

        assertThrows(
                IllegalArgumentException.class,
                () -> ControlFileReader.readNonNegativeLong(new LocalStorage(), file.toUri()));
    }

    @Test
    public void rejectsNegativeValue() throws IOException {
        Path file = write(new byte[] {-1, -1, -1, -1, -1, -1, -1, -1});

        assertThrows(
                IllegalArgumentException.class,
                () -> ControlFileReader.readNonNegativeLong(new LocalStorage(), file.toUri()));
    }

    private long read(byte[] content) throws IOException {
        return ControlFileReader.readNonNegativeLong(new LocalStorage(), write(content).toUri());
    }

    private Path write(byte[] content) throws IOException {
        Path file = temp.newFile("vertex_count").toPath();
        Files.write(file, content);
        return file;
    }
}
