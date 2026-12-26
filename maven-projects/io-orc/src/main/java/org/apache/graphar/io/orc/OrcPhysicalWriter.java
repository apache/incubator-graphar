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
import java.util.List;
import java.util.Objects;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.PhysicalWriter;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.WriteRequest;
import org.apache.graphar.storage.OutputFile;
import org.apache.graphar.storage.PositionOutput;
import org.apache.graphar.storage.Storage;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;

/**
 * Writes GraphAr chunks as ORC files with ZSTD compression and a row index, so readers can seek to
 * a row range. Timestamps are written as UTC, which is how GraphAr C++ and Spark read them.
 *
 * <p>A finished ORC file is not appended to: {@link org.apache.graphar.io.WriteMode#APPEND} is
 * rejected. If writing fails, the output is closed without an ORC footer, so no reader takes the
 * partial file for a valid chunk.
 */
public final class OrcPhysicalWriter implements PhysicalWriter {
    private final Storage storage;
    private final Configuration conf = new Configuration(false);

    /**
     * Creates a writer that resolves every output URI through {@code storage}.
     *
     * @param storage resolves each output URI to a writable file
     */
    public OrcPhysicalWriter(Storage storage) {
        this.storage = Objects.requireNonNull(storage, "storage");
    }

    @Override
    public void write(WriteRequest request, BatchCursor batches) throws IOException {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(batches, "batches");
        try {
            Schema schema = request.schema();
            List<Field> fields = schema.fields();
            TypeDescription orcSchema = TypeDescription.createStruct();
            for (Field field : fields) {
                orcSchema.addField(field.name(), OrcTypes.orcType(field));
            }
            OutputFile file = storage.outputFile(request.uri());
            PositionOutput output;
            switch (request.mode()) {
                case CREATE_NEW:
                    output = file.create();
                    break;
                case OVERWRITE:
                    output = file.createOrOverwrite();
                    break;
                default:
                    throw new UnsupportedOperationException(
                            "ORC chunks are written whole; write mode " + request.mode());
            }
            try {
                StorageFileSystem fileSystem = StorageFileSystem.forOutput(conf, output);
                Writer writer =
                        OrcFile.createWriter(
                                fileSystem.path(),
                                OrcFile.writerOptions(conf)
                                        .fileSystem(fileSystem)
                                        .setSchema(orcSchema)
                                        .compress(CompressionKind.ZSTD)
                                        .useUTCTimestamp(true));
                VectorizedRowBatch orcBatch = orcSchema.createRowBatch();
                while (batches.next()) {
                    RecordBatch batch =
                            Objects.requireNonNull(batches.batch(), "batch cursor returned null");
                    if (!schema.equals(batch.schema())) {
                        throw new IllegalArgumentException(
                                "A batch schema differs from the write schema.");
                    }
                    for (int row = 0; row < batch.rowCount(); row++) {
                        int target = orcBatch.size;
                        for (int column = 0; column < fields.size(); column++) {
                            OrcTypes.write(
                                    orcBatch.cols[column],
                                    fields.get(column),
                                    target,
                                    batch.column(column).getObject(row));
                        }
                        orcBatch.size++;
                        if (orcBatch.size == orcBatch.getMaxSize()) {
                            writer.addRowBatch(orcBatch);
                            orcBatch.reset();
                        }
                    }
                }
                if (orcBatch.size > 0) {
                    writer.addRowBatch(orcBatch);
                }
                writer.close();
            } catch (IOException | RuntimeException | Error failure) {
                try {
                    output.close();
                } catch (IOException closing) {
                    failure.addSuppressed(closing);
                }
                throw failure;
            }
        } finally {
            batches.close();
        }
    }
}
