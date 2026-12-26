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
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.ObjectValueVector;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.ValueVector;
import org.apache.graphar.io.VectorRecordBatch;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.RecordReader;

/** Turns ORC row batches into GraphAr record batches, stopping after the requested row count. */
final class OrcBatchCursor implements BatchCursor {
    private final URI uri;
    private final RecordReader rows;
    private final VectorizedRowBatch orcBatch;
    private final List<Integer> columns;
    private final Schema schema;
    private long remaining;
    private RecordBatch batch;

    OrcBatchCursor(
            URI uri,
            RecordReader rows,
            VectorizedRowBatch orcBatch,
            List<Integer> columns,
            Schema schema,
            long remaining) {
        this.uri = uri;
        this.rows = rows;
        this.orcBatch = orcBatch;
        this.columns = columns;
        this.schema = schema;
        this.remaining = remaining;
    }

    @Override
    public boolean next() throws IOException {
        batch = null;
        if (remaining <= 0 || !rows.nextBatch(orcBatch)) {
            remaining = 0;
            return false;
        }
        if (orcBatch.selectedInUse) {
            throw new IOException(uri + ": ORC returned a row selection, which is not supported.");
        }
        int count = (int) Math.min(orcBatch.size, remaining);
        List<Field> fields = schema.fields();
        List<ValueVector> vectors = new ArrayList<>(fields.size());
        for (int output = 0; output < fields.size(); output++) {
            Field field = fields.get(output);
            ColumnVector vector = orcBatch.cols[columns.get(output)];
            List<Object> values = new ArrayList<>(count);
            for (int row = 0; row < count; row++) {
                values.add(OrcTypes.read(vector, field.type(), row));
            }
            vectors.add(new ObjectValueVector(field, values));
        }
        remaining -= count;
        batch = new VectorRecordBatch(schema, vectors, count);
        return true;
    }

    @Override
    public RecordBatch batch() {
        if (batch == null) {
            throw new IllegalStateException("No current batch; call next() first.");
        }
        return batch;
    }

    @Override
    public void close() throws IOException {
        rows.close();
    }
}
