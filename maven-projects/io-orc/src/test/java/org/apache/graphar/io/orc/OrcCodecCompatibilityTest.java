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

import static org.junit.Assert.assertEquals;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ReadCapability;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.ReadResult;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.storage.local.LocalStorage;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

/**
 * Reads ORC files written with every ORC codec, with and without a row index, so a file from any
 * ORC writer is readable with the codec library this module ships.
 */
public class OrcCodecCompatibilityTest {
    private static final int ROWS = 12_000;

    @Rule public TemporaryFolder folder = new TemporaryFolder();

    private final LocalStorage storage = new LocalStorage();

    @Test
    public void everyCodecIsReadable() throws IOException {
        for (CompressionKind codec : CompressionKind.values()) {
            for (int stride : new int[] {10_000, 0}) {
                URI uri = folder.getRoot().toPath().resolve(codec + "-" + stride).toUri();
                write(uri, codec, stride);
                List<Object> expected = new ArrayList<>();
                for (long id = 11_990; id < ROWS; id++) {
                    expected.add(List.of(id, "row " + id));
                }
                ReadResult result =
                        new OrcPhysicalReader(storage)
                                .read(
                                        ReadRequest.builder(uri)
                                                .rowRange(new RowRange(11_990, ROWS))
                                                .build());
                Set<ReadCapability> rowRange = EnumSet.of(ReadCapability.ROW_RANGE);
                Set<ReadCapability> none = EnumSet.noneOf(ReadCapability.class);
                String where = codec + " stride " + stride;
                assertEquals(where, stride > 0 ? rowRange : none, result.report().applied());
                assertEquals(where, stride > 0 ? none : rowRange, result.report().declined());
                assertEquals(where, expected, rows(result));
            }
        }
    }

    private void write(URI uri, CompressionKind codec, int stride) throws IOException {
        Configuration conf = new Configuration(false);
        StorageFileSystem fileSystem =
                StorageFileSystem.forOutput(conf, storage.outputFile(uri).create());
        TypeDescription schema = TypeDescription.fromString("struct<id:bigint,name:string>");
        try (Writer writer =
                OrcFile.createWriter(
                        fileSystem.path(),
                        OrcFile.writerOptions(conf)
                                .fileSystem(fileSystem)
                                .setSchema(schema)
                                .compress(codec)
                                .rowIndexStride(stride))) {
            VectorizedRowBatch batch = schema.createRowBatch();
            LongColumnVector ids = (LongColumnVector) batch.cols[0];
            BytesColumnVector names = (BytesColumnVector) batch.cols[1];
            for (long id = 0; id < ROWS; id++) {
                int row = batch.size++;
                ids.vector[row] = id;
                names.setVal(row, ("row " + id).getBytes(StandardCharsets.UTF_8));
                if (batch.size == batch.getMaxSize()) {
                    writer.addRowBatch(batch);
                    batch.reset();
                }
            }
            if (batch.size > 0) {
                writer.addRowBatch(batch);
            }
        }
    }

    private static List<Object> rows(ReadResult result) throws IOException {
        List<Object> rows = new ArrayList<>();
        try (BatchCursor cursor = result.cursor()) {
            while (cursor.next()) {
                RecordBatch batch = cursor.batch();
                for (int row = 0; row < batch.rowCount(); row++) {
                    rows.add(
                            List.of(
                                    batch.column(0).getObject(row),
                                    batch.column(1).getObject(row)));
                }
            }
        }
        return rows;
    }
}
