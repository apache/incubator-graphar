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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import org.apache.graphar.io.ColumnRef;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.ReadCapability;
import org.apache.graphar.io.ReadReport;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.ReadResult;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.io.Schema;
import org.apache.graphar.storage.InputFile;
import org.apache.graphar.storage.Storage;
import org.apache.hadoop.conf.Configuration;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.RecordReader;
import org.apache.orc.TypeDescription;

/**
 * A storage-backed reader for GraphAr ORC chunks.
 *
 * <p>A projection is applied: ORC reads only the streams of the requested columns. A limit is
 * applied: reading stops once enough rows are returned. A row range is applied when the file has a
 * row index, because ORC then seeks to the row group that holds the first row and skips the stripes
 * and row groups before it. A file written without a row index is decoded from the start of the
 * stripe and the rows before the range are dropped, so the row range is reported as declined. The
 * rows returned are the same either way. Filters are rejected rather than evaluated in memory.
 *
 * <p>Timestamps are read as UTC, which is how GraphAr C++ and Spark write them.
 */
public final class OrcPhysicalReader implements PhysicalReader {
    static final int BATCH_ROWS = 4096;

    private static final Set<ReadCapability> CAPABILITIES =
            Collections.unmodifiableSet(
                    EnumSet.of(
                            ReadCapability.PROJECTION,
                            ReadCapability.ROW_RANGE,
                            ReadCapability.LIMIT));

    private final Storage storage;
    private final Configuration conf = new Configuration(false);

    /**
     * Creates a reader that resolves each request URI through {@code storage}.
     *
     * @param storage resolves each request URI to a readable file
     */
    public OrcPhysicalReader(Storage storage) {
        this.storage = Objects.requireNonNull(storage, "storage");
    }

    @Override
    public Set<ReadCapability> capabilities() {
        return CAPABILITIES;
    }

    @Override
    public ReadResult read(ReadRequest request) throws IOException {
        Objects.requireNonNull(request, "request");
        if (!request.filters().isEmpty()) {
            throw new UnsupportedOperationException(
                    "ORC filter pushdown is not implemented; refusing semantic fallback.");
        }
        InputFile file = Objects.requireNonNull(storage.inputFile(request.uri()), "inputFile");
        long size = file.size();
        StorageFileSystem fileSystem = StorageFileSystem.forInput(conf, file);
        Reader reader =
                OrcFile.createReader(
                        fileSystem.path(),
                        OrcFile.readerOptions(conf)
                                .filesystem(fileSystem)
                                .maxLength(size)
                                .useUTCTimestamp(true));
        RecordReader rows = null;
        try {
            TypeDescription fileSchema = reader.getSchema();
            if (fileSchema.getCategory() != TypeDescription.Category.STRUCT) {
                throw new IllegalArgumentException(
                        request.uri()
                                + " has a top-level ORC type "
                                + fileSchema
                                + ", not a struct.");
            }
            List<Integer> columns = outputColumns(request, fileSchema);
            List<Field> fields = new ArrayList<>(columns.size());
            boolean[] include = new boolean[fileSchema.getMaximumId() + 1];
            include[0] = true;
            for (int column : columns) {
                TypeDescription type = fileSchema.getChildren().get(column);
                fields.add(OrcTypes.field(fileSchema.getFieldNames().get(column), type));
                for (int id = type.getId(); id <= type.getMaximumId(); id++) {
                    include[id] = true;
                }
            }

            long rowCount = reader.getNumberOfRows();
            long start = 0;
            long end = rowCount;
            if (request.rowRange().isPresent()) {
                RowRange range = request.rowRange().get();
                start = Math.min(range.startInclusive(), rowCount);
                end = Math.min(range.endExclusive(), rowCount);
            }
            if (request.limit().isPresent()) {
                end = Math.min(end, start + Math.min(request.limit().getAsLong(), end - start));
            }

            rows = reader.rows(reader.options().include(include).useSelected(false));
            if (start > 0 && start < end) {
                rows.seekToRow(start);
            }
            OrcBatchCursor cursor =
                    new OrcBatchCursor(
                            request.uri(),
                            rows,
                            fileSchema.createRowBatch(BATCH_ROWS),
                            columns,
                            new Schema(fields),
                            end - start);
            boolean rowRangeApplied = reader.getRowIndexStride() > 0;
            return new ReadResult(
                    request,
                    cursor,
                    new ReadReport(
                            applied(request, rowRangeApplied), declined(request, rowRangeApplied)));
        } catch (IOException | RuntimeException | Error failure) {
            try {
                if (rows != null) {
                    rows.close();
                }
                reader.close();
            } catch (IOException closing) {
                failure.addSuppressed(closing);
            }
            throw failure;
        }
    }

    private static List<Integer> outputColumns(ReadRequest request, TypeDescription fileSchema) {
        List<String> names = fileSchema.getFieldNames();
        List<Integer> columns = new ArrayList<>();
        if (request.projection().isAllColumns()) {
            for (int column = 0; column < names.size(); column++) {
                columns.add(column);
            }
            return columns;
        }
        for (ColumnRef reference : request.projection().columns()) {
            int column = names.indexOf(reference.name());
            if (column < 0) {
                throw new IllegalArgumentException("Unknown projection column: " + reference);
            }
            columns.add(column);
        }
        return columns;
    }

    private static Set<ReadCapability> applied(ReadRequest request, boolean rowRangeApplied) {
        EnumSet<ReadCapability> applied = EnumSet.noneOf(ReadCapability.class);
        if (!request.projection().isAllColumns()) {
            applied.add(ReadCapability.PROJECTION);
        }
        if (request.rowRange().isPresent() && rowRangeApplied) {
            applied.add(ReadCapability.ROW_RANGE);
        }
        if (request.limit().isPresent()) {
            applied.add(ReadCapability.LIMIT);
        }
        return applied;
    }

    private static Set<ReadCapability> declined(ReadRequest request, boolean rowRangeApplied) {
        if (request.rowRange().isPresent() && !rowRangeApplied) {
            return EnumSet.of(ReadCapability.ROW_RANGE);
        }
        return Collections.emptySet();
    }
}
