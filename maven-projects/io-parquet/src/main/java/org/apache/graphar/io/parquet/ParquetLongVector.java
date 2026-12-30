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

import java.util.BitSet;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.ValueVector;

/** One INT64 column decoded from a Parquet row group, held without a box per value. */
final class ParquetLongVector implements ValueVector {
    private final Field field;
    private final long[] values;
    private final BitSet nulls;

    /**
     * Wraps decoded values.
     *
     * @param nulls the null rows, or {@code null} if there are none
     */
    ParquetLongVector(Field field, long[] values, BitSet nulls) {
        this.field = field;
        this.values = values;
        this.nulls = nulls;
    }

    @Override
    public Field field() {
        return field;
    }

    @Override
    public int valueCount() {
        return values.length;
    }

    @Override
    public boolean isNull(int index) {
        return nulls != null && nulls.get(index);
    }

    @Override
    public Object getObject(int index) {
        long value = values[index];
        return isNull(index) ? null : value;
    }

    @Override
    public long getLong(int index) {
        long value = values[index];
        if (isNull(index)) {
            throw new IllegalStateException(
                    "Column " + field.name() + " is null at index " + index + ".");
        }
        return value;
    }
}
