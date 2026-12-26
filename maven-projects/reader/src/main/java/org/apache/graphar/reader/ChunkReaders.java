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
import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.ColumnRef;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.Projection;
import org.apache.graphar.io.ReadCapability;
import org.apache.graphar.io.ReadReport;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.ReadResult;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.io.Schema;

/**
 * The physical readers of a graph, chosen by the file type that the metadata declares for a chunk.
 *
 * <p>A reader is asked only for the capabilities it offers. When a format has no projection or no
 * row ranges, the chunk is read from its start and {@link ChunkRows} drops the other rows and
 * columns; the report of the read then lists the capability as declined.
 */
final class ChunkReaders {
    private final Map<FileType, PhysicalReader> readers;

    private ChunkReaders(Map<FileType, PhysicalReader> readers) {
        this.readers = readers;
    }

    /** Uses one reader for the chunks of every file type. */
    static ChunkReaders of(PhysicalReader reader) {
        Objects.requireNonNull(reader, "Physical reader cannot be null.");
        Map<FileType, PhysicalReader> readers = new EnumMap<>(FileType.class);
        for (FileType fileType : FileType.values()) {
            readers.put(fileType, reader);
        }
        return new ChunkReaders(readers);
    }

    /** Uses the reader given for each file type; a chunk of any other type cannot be read. */
    static ChunkReaders of(Map<FileType, PhysicalReader> readers) {
        Objects.requireNonNull(readers, "Physical readers cannot be null.");
        Map<FileType, PhysicalReader> copy = new EnumMap<>(FileType.class);
        readers.forEach(
                (fileType, reader) ->
                        copy.put(
                                Objects.requireNonNull(fileType, "File type cannot be null."),
                                Objects.requireNonNull(reader, "Physical reader cannot be null.")));
        if (copy.isEmpty()) {
            throw new IllegalArgumentException("At least one physical reader is needed.");
        }
        return new ChunkReaders(copy);
    }

    /** Opens the rows {@code range} of {@code chunk}. */
    ChunkRows open(Chunk chunk, RowRange range) throws IOException {
        PhysicalReader reader = readers.get(chunk.fileType);
        if (reader == null) {
            throw new IllegalArgumentException(
                    "No physical reader for the "
                            + chunk.fileType
                            + " chunk "
                            + chunk.uri
                            + "; readers are given for "
                            + readers.keySet()
                            + ".");
        }
        Set<ReadCapability> offered = reader.capabilities();
        ReadRequest.Builder request = ReadRequest.builder(chunk.uri);
        if (chunk.schema != null) {
            request.expectedSchema(chunk.schema);
        }
        Set<ReadCapability> notOffered = EnumSet.noneOf(ReadCapability.class);
        if (offered.contains(ReadCapability.PROJECTION)) {
            request.projection(
                    Projection.of(
                            chunk.columns.stream()
                                    .map(ColumnRef::of)
                                    .collect(Collectors.toList())));
        } else {
            notOffered.add(ReadCapability.PROJECTION);
        }
        if (offered.contains(ReadCapability.ROW_RANGE)) {
            request.rowRange(range);
        } else {
            notOffered.add(ReadCapability.ROW_RANGE);
        }
        ReadResult result = reader.read(request.build());
        Set<ReadCapability> declined = EnumSet.copyOf(notOffered);
        declined.addAll(result.report().declined());
        return new ChunkRows(
                result.cursor(),
                new ReadReport(result.report().applied(), Collections.unmodifiableSet(declined)),
                notOffered.contains(ReadCapability.PROJECTION) ? chunk.columns : null,
                notOffered.contains(ReadCapability.ROW_RANGE) ? range : null);
    }

    /** One chunk file: where it is, what the metadata says it holds, and the columns to return. */
    static final class Chunk {
        final URI uri;
        final FileType fileType;
        final Schema schema;
        final List<String> columns;

        /**
         * Describes a chunk.
         *
         * @param schema the columns the chunk stores, or {@code null} if the metadata declares a
         *     type that has no physical column type
         */
        Chunk(URI uri, FileType fileType, Schema schema, List<String> columns) {
            this.uri = uri;
            this.fileType = fileType;
            this.schema = schema;
            this.columns = List.copyOf(columns);
        }
    }
}
