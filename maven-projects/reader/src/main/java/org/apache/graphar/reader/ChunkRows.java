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

import java.io.Closeable;
import java.io.IOException;
import java.util.List;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnRef;
import org.apache.graphar.io.LongVector;
import org.apache.graphar.io.ReadReport;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.RowRange;
import org.apache.graphar.io.ValueVector;

/**
 * The requested rows of one chunk, one at a time. Columns and rows that the physical reader could
 * not leave out are dropped here, and reading stops after the last requested row.
 */
final class ChunkRows implements Closeable {
    private final BatchCursor cursor;
    private final ReadReport report;
    private final List<String> columnsToFind;
    private long rowsToSkip;
    private long rowsLeft;
    private RecordBatch batch;
    private int[] positions;
    private int row;

    /**
     * Wraps a cursor.
     *
     * @param columnsToFind the wanted columns if the cursor returns all of them, or {@code null} if
     *     it returns only the wanted ones in order
     * @param rangeToCut the wanted rows if the cursor returns the whole chunk, or {@code null} if
     *     it returns only the wanted ones
     */
    ChunkRows(
            BatchCursor cursor,
            ReadReport report,
            List<String> columnsToFind,
            RowRange rangeToCut) {
        this.cursor = cursor;
        this.report = report;
        this.columnsToFind = columnsToFind;
        this.rowsToSkip = rangeToCut == null ? 0 : rangeToCut.startInclusive();
        this.rowsLeft =
                rangeToCut == null
                        ? Long.MAX_VALUE
                        : rangeToCut.endExclusive() - rangeToCut.startInclusive();
    }

    ReadReport report() {
        return report;
    }

    boolean next() throws IOException {
        if (rowsLeft == 0) {
            batch = null;
            return false;
        }
        row++;
        while (batch == null || row >= batch.rowCount()) {
            if (!cursor.next()) {
                batch = null;
                rowsLeft = 0;
                return false;
            }
            batch = cursor.batch();
            if (columnsToFind != null) {
                positions = positions(batch);
            }
            row = (int) Math.min(rowsToSkip, batch.rowCount());
            rowsToSkip -= row;
        }
        rowsLeft--;
        return true;
    }

    /** Returns a value of the current row; {@code column} counts the requested columns. */
    Object value(int column) {
        return vector(column).getObject(row);
    }

    /** Returns a vertex ID of the current row, or -1 if the value is not a non-negative INT64. */
    long id(int column) {
        ValueVector vector = vector(column);
        if (vector instanceof LongVector) {
            return vector.isNull(row) ? -1 : Math.max(((LongVector) vector).get(row), -1);
        }
        Object value = vector.getObject(row);
        return value instanceof Long ? Math.max((Long) value, -1) : -1;
    }

    private ValueVector vector(int column) {
        return batch.column(positions == null ? column : positions[column]);
    }

    private int[] positions(RecordBatch from) {
        int[] found = new int[columnsToFind.size()];
        for (int index = 0; index < found.length; index++) {
            found[index] = from.schema().resolve(ColumnRef.of(columnsToFind.get(index)));
        }
        return found;
    }

    @Override
    public void close() throws IOException {
        cursor.close();
    }
}
