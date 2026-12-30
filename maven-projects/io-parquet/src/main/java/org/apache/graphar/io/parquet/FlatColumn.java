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

import java.time.Instant;
import java.time.LocalDate;
import java.util.BitSet;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.ValueVector;
import org.apache.parquet.column.ColumnReader;

/**
 * One column of an open row group that holds at most one primitive value per row. Its values are
 * decoded straight into a vector, without a record object per row.
 */
final class FlatColumn {
    private final Field field;
    private final ColumnReader reader;
    private final int definedLevel;

    FlatColumn(Field field, ColumnReader reader) {
        this.field = field;
        this.reader = reader;
        this.definedLevel = reader.getDescriptor().getMaxDefinitionLevel();
    }

    /** Leaves out the next {@code rows} rows. */
    void skip(long rows) {
        for (long row = 0; row < rows; row++) {
            if (defined()) {
                reader.skip();
            }
            reader.consume();
        }
    }

    /** Decodes the next {@code rows} rows. */
    ValueVector read(int rows) {
        return field.type().kind() == ColumnType.Kind.INT64 ? readLongs(rows) : readObjects(rows);
    }

    private ValueVector readLongs(int rows) {
        long[] values = new long[rows];
        BitSet nulls = null;
        for (int row = 0; row < rows; row++) {
            if (defined()) {
                values[row] = reader.getLong();
            } else {
                if (nulls == null) {
                    nulls = new BitSet(rows);
                }
                nulls.set(row);
            }
            reader.consume();
        }
        return new ParquetLongVector(field, values, nulls);
    }

    private ValueVector readObjects(int rows) {
        Object[] values = new Object[rows];
        for (int row = 0; row < rows; row++) {
            if (defined()) {
                values[row] = value();
            }
            reader.consume();
        }
        return new ParquetValueVector(field, values);
    }

    private boolean defined() {
        return reader.getCurrentDefinitionLevel() == definedLevel;
    }

    private Object value() {
        switch (field.type().kind()) {
            case BOOLEAN:
                return reader.getBoolean();
            case INT8:
                return (byte) reader.getInteger();
            case INT16:
                return (short) reader.getInteger();
            case INT32:
                return reader.getInteger();
            case FLOAT32:
                return reader.getFloat();
            case FLOAT64:
                return reader.getDouble();
            case STRING:
                return reader.getBinary().toStringUsingUTF8();
            case BINARY:
                return reader.getBinary().getBytes().clone();
            case DATE:
                return LocalDate.ofEpochDay(reader.getInteger());
            case TIMESTAMP_MILLIS:
                return Instant.ofEpochMilli(reader.getLong());
            default:
                throw new IllegalArgumentException(
                        "Unsupported Parquet column type: " + field.type().kind());
        }
    }
}
