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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.util.Arrays;
import java.util.List;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.RecordBatches;
import org.apache.graphar.io.Schema;
import org.junit.Test;

public class ChunkRowsTest {
    private static final Schema SCHEMA =
            new Schema(
                    List.of(
                            new Field("long", ColumnType.of(ColumnType.Kind.INT64), true),
                            new Field("int", ColumnType.of(ColumnType.Kind.INT32), true)));

    @Test
    public void returnsOnlyNonNegativeInt64ValuesAsIds() throws Exception {
        RecordBatch batch =
                RecordBatches.ofRows(
                        SCHEMA,
                        List.of(
                                List.of(Long.MAX_VALUE, 1),
                                List.of(0L, 1),
                                List.of(-1L, 1),
                                List.of(Long.MIN_VALUE, 1),
                                Arrays.asList(null, 1)));
        try (ChunkRows rows = new ChunkRows(new OneBatch(batch), null, null, null)) {
            for (long expected : new long[] {Long.MAX_VALUE, 0, -1, -1, -1}) {
                assertTrue(rows.next());
                assertEquals(expected, rows.id(0));
                assertEquals(-1, rows.id(1));
            }
            assertFalse(rows.next());
        }
    }

    private static final class OneBatch implements BatchCursor {
        private final RecordBatch batch;
        private boolean advanced;

        private OneBatch(RecordBatch batch) {
            this.batch = batch;
        }

        @Override
        public boolean next() {
            boolean first = !advanced;
            advanced = true;
            return first;
        }

        @Override
        public RecordBatch batch() {
            return batch;
        }

        @Override
        public void close() {}
    }
}
