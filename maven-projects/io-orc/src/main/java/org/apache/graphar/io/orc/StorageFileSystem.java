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

package org.apache.graphar.io.orc;

import java.io.EOFException;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.UUID;
import org.apache.graphar.storage.InputFile;
import org.apache.graphar.storage.PositionOutput;
import org.apache.graphar.storage.SeekableInput;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PositionedReadable;
import org.apache.hadoop.fs.Seekable;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.util.Progressable;

/**
 * A Hadoop file system that exposes exactly one GraphAr storage file, so the ORC library reads and
 * writes through {@link org.apache.graphar.storage.Storage} instead of a Hadoop file system of its
 * own. Every instance has a unique path, because ORC keys its shared memory manager by path.
 *
 * <p>Only the calls ORC makes on one file are supported; directory and rename operations throw.
 */
final class StorageFileSystem extends FileSystem {
    private static final String SCHEME = "graphar-storage";
    private static final URI ROOT = URI.create(SCHEME + ":///");

    private final Path path = new Path(SCHEME, null, "/" + UUID.randomUUID());
    private final InputFile input;
    private final PositionOutput output;
    private boolean opened;

    private StorageFileSystem(Configuration conf, InputFile input, PositionOutput output) {
        this.input = input;
        this.output = output;
        setConf(conf);
    }

    /** Returns a file system whose only file is {@code input}, opened for reading on demand. */
    static StorageFileSystem forInput(Configuration conf, InputFile input) {
        return new StorageFileSystem(conf, input, null);
    }

    /** Returns a file system whose only file is the already created {@code output}. */
    static StorageFileSystem forOutput(Configuration conf, PositionOutput output) {
        return new StorageFileSystem(conf, null, output);
    }

    /** Returns the path of the one file this file system holds. */
    Path path() {
        return path;
    }

    @Override
    public String getScheme() {
        return SCHEME;
    }

    @Override
    public URI getUri() {
        return ROOT;
    }

    @Override
    public FSDataInputStream open(Path file, int bufferSize) throws IOException {
        checkFile(file);
        if (input == null) {
            throw new UnsupportedOperationException("This file is open for writing only.");
        }
        return new FSDataInputStream(new StorageInputStream(input.open(), input.size()));
    }

    @Override
    public FSDataOutputStream create(
            Path file,
            FsPermission permission,
            boolean overwrite,
            int bufferSize,
            short replication,
            long blockSize,
            Progressable progress)
            throws IOException {
        checkFile(file);
        if (output == null) {
            throw new UnsupportedOperationException("This file is open for reading only.");
        }
        if (opened) {
            throw new IOException("The output file is already open: " + file);
        }
        opened = true;
        return new FSDataOutputStream(new PositionOutputStream(output), null);
    }

    @Override
    public FileStatus getFileStatus(Path file) throws IOException {
        checkFile(file);
        long length = input != null ? input.size() : output.position();
        return new FileStatus(length, false, 1, getDefaultBlockSize(file), 0L, path);
    }

    @Override
    public FSDataOutputStream append(Path file, int bufferSize, Progressable progress) {
        throw new UnsupportedOperationException("ORC chunks are written whole.");
    }

    @Override
    public boolean rename(Path source, Path target) {
        throw new UnsupportedOperationException("A storage file cannot be renamed here.");
    }

    @Override
    public boolean delete(Path file, boolean recursive) {
        throw new UnsupportedOperationException("A storage file cannot be deleted here.");
    }

    @Override
    public FileStatus[] listStatus(Path directory) {
        throw new UnsupportedOperationException("A storage file system has no directories.");
    }

    @Override
    public void setWorkingDirectory(Path directory) {
        throw new UnsupportedOperationException("A storage file system has no directories.");
    }

    @Override
    public Path getWorkingDirectory() {
        return new Path(ROOT);
    }

    @Override
    public boolean mkdirs(Path directory, FsPermission permission) {
        throw new UnsupportedOperationException("A storage file system has no directories.");
    }

    private void checkFile(Path file) throws FileNotFoundException {
        if (!path.equals(file)) {
            throw new FileNotFoundException(file + " is not " + path);
        }
    }

    /** A seekable, positioned view of a {@link SeekableInput} of known size. */
    private static final class StorageInputStream extends InputStream
            implements Seekable, PositionedReadable {
        private final SeekableInput input;
        private final long size;
        private long position;

        StorageInputStream(SeekableInput input, long size) {
            this.input = input;
            this.size = size;
        }

        @Override
        public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : one[0] & 0xff;
        }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            if (length == 0) {
                return 0;
            }
            if (position >= size) {
                return -1;
            }
            int wanted = (int) Math.min(length, size - position);
            input.seek(position);
            int count = input.read(ByteBuffer.wrap(buffer, offset, wanted));
            if (count <= 0) {
                throw new EOFException(
                        "Storage input ended at " + position + " of " + size + " bytes.");
            }
            position += count;
            return count;
        }

        @Override
        public int read(long at, byte[] buffer, int offset, int length) throws IOException {
            if (at >= size) {
                return -1;
            }
            int wanted = (int) Math.min(length, size - at);
            readFully(at, buffer, offset, wanted);
            return wanted;
        }

        @Override
        public void readFully(long at, byte[] buffer, int offset, int length) throws IOException {
            if (at < 0 || at + length > size) {
                throw new EOFException(
                        "Cannot read " + length + " bytes at " + at + " of " + size + " bytes.");
            }
            input.seek(at);
            input.readFully(ByteBuffer.wrap(buffer, offset, length));
        }

        @Override
        public void readFully(long at, byte[] buffer) throws IOException {
            readFully(at, buffer, 0, buffer.length);
        }

        @Override
        public void seek(long newPosition) throws IOException {
            if (newPosition < 0 || newPosition > size) {
                throw new EOFException("Cannot seek to " + newPosition + " of " + size + ".");
            }
            position = newPosition;
        }

        @Override
        public long getPos() {
            return position;
        }

        @Override
        public boolean seekToNewSource(long targetPosition) {
            return false;
        }

        @Override
        public void close() throws IOException {
            input.close();
        }
    }

    /** Adapts a {@link PositionOutput} to the stream that Hadoop wraps. */
    private static final class PositionOutputStream extends OutputStream {
        private final PositionOutput output;

        PositionOutputStream(PositionOutput output) {
            this.output = output;
        }

        @Override
        public void write(int value) throws IOException {
            output.write(new byte[] {(byte) value});
        }

        @Override
        public void write(byte[] buffer, int offset, int length) throws IOException {
            output.write(buffer, offset, length);
        }

        @Override
        public void flush() throws IOException {
            output.flush();
        }

        @Override
        public void close() throws IOException {
            output.close();
        }
    }
}
