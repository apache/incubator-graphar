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

package org.apache.graphar.io.parquet;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.net.URI;
import java.net.URL;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.RecordBatches;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.WriteMode;
import org.apache.graphar.io.WriteRequest;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class ParquetPhysicalReaderConfigurationTest {
    private static final Schema SCHEMA =
            new Schema(List.of(new Field("id", ColumnType.of(ColumnType.Kind.INT64), false)));

    @Rule public final TemporaryFolder temporaryFolder = new TemporaryFolder();

    @Test
    public void parsesTheHadoopDefaultsOnceForAllReads() throws Exception {
        LocalStorage storage = new LocalStorage();
        URI uri = temporaryFolder.getRoot().toPath().resolve("ids.parquet").toUri();
        new ParquetPhysicalWriter(storage)
                .write(new WriteRequest(uri, SCHEMA, WriteMode.CREATE_NEW), ids());
        Thread thread = Thread.currentThread();
        ClassLoader original = thread.getContextClassLoader();
        CountingClassLoader counting = new CountingClassLoader(original);
        thread.setContextClassLoader(counting);
        try {
            ParquetPhysicalReader reader = new ParquetPhysicalReader(storage);
            for (long row = 0; row < 5; row++) {
                ReadRequest request =
                        ReadRequest.builder(uri).rowRange(new RowRange(row, row + 1)).build();
                try (BatchCursor cursor = reader.read(request).cursor()) {
                    assertTrue(cursor.next());
                    assertEquals(row, cursor.batch().column(0).getObject(0));
                }
            }
        } finally {
            thread.setContextClassLoader(original);
        }
        assertEquals(1, counting.hadoopDefaults.get());
    }

    private static BatchCursor ids() {
        List<Object[]> rows =
                List.of(
                        new Object[] {0L},
                        new Object[] {1L},
                        new Object[] {2L},
                        new Object[] {3L},
                        new Object[] {4L});
        RecordBatch batch = RecordBatches.ofArrays(SCHEMA, rows);
        return new BatchCursor() {
            private boolean read;

            @Override
            public boolean next() {
                boolean first = !read;
                read = true;
                return first;
            }

            @Override
            public RecordBatch batch() {
                return batch;
            }

            @Override
            public void close() {}
        };
    }

    /** Counts how often Hadoop looks up its default configuration file. */
    private static final class CountingClassLoader extends ClassLoader {
        private final AtomicInteger hadoopDefaults = new AtomicInteger();

        private CountingClassLoader(ClassLoader parent) {
            super(parent);
        }

        @Override
        public URL getResource(String name) {
            if (name.equals("core-default.xml")) {
                hadoopDefaults.incrementAndGet();
            }
            return super.getResource(name);
        }
    }
}
