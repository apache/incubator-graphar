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
import java.util.Objects;
import org.apache.graphar.io.BooleanVector;
import org.apache.graphar.io.DoubleVector;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.FloatVector;
import org.apache.graphar.io.IntVector;
import org.apache.graphar.io.LongVector;
import org.apache.graphar.io.ValueVector;

/** One column decoded from a Parquet row group, held without a box per value. */
abstract class PrimitiveVector implements ValueVector {
    private final Field field;
    private final int valueCount;
    private final BitSet nulls;

    /**
     * Describes decoded values.
     *
     * @param nulls the null rows, or {@code null} if there are none
     */
    private PrimitiveVector(Field field, int valueCount, BitSet nulls) {
        this.field = field;
        this.valueCount = valueCount;
        this.nulls = nulls;
    }

    @Override
    public final Field field() {
        return field;
    }

    @Override
    public final int valueCount() {
        return valueCount;
    }

    @Override
    public final boolean isNull(int index) {
        Objects.checkIndex(index, valueCount);
        return nulls != null && nulls.get(index);
    }

    final void requireValue(int index) {
        if (isNull(index)) {
            throw new IllegalStateException(
                    "Column " + field.name() + " is null at index " + index + ".");
        }
    }

    /** Holds BOOLEAN values. */
    static final class OfBoolean extends PrimitiveVector implements BooleanVector {
        private final boolean[] values;

        OfBoolean(Field field, boolean[] values, BitSet nulls) {
            super(field, values.length, nulls);
            this.values = values;
        }

        @Override
        public boolean get(int index) {
            boolean value = values[index];
            requireValue(index);
            return value;
        }
    }

    /** Holds INT32 values. */
    static final class OfInt extends PrimitiveVector implements IntVector {
        private final int[] values;

        OfInt(Field field, int[] values, BitSet nulls) {
            super(field, values.length, nulls);
            this.values = values;
        }

        @Override
        public int get(int index) {
            int value = values[index];
            requireValue(index);
            return value;
        }
    }

    /** Holds INT64 values. */
    static final class OfLong extends PrimitiveVector implements LongVector {
        private final long[] values;

        OfLong(Field field, long[] values, BitSet nulls) {
            super(field, values.length, nulls);
            this.values = values;
        }

        @Override
        public long get(int index) {
            long value = values[index];
            requireValue(index);
            return value;
        }
    }

    /** Holds FLOAT32 values. */
    static final class OfFloat extends PrimitiveVector implements FloatVector {
        private final float[] values;

        OfFloat(Field field, float[] values, BitSet nulls) {
            super(field, values.length, nulls);
            this.values = values;
        }

        @Override
        public float get(int index) {
            float value = values[index];
            requireValue(index);
            return value;
        }
    }

    /** Holds FLOAT64 values. */
    static final class OfDouble extends PrimitiveVector implements DoubleVector {
        private final double[] values;

        OfDouble(Field field, double[] values, BitSet nulls) {
            super(field, values.length, nulls);
            this.values = values;
        }

        @Override
        public double get(int index) {
            double value = values[index];
            requireValue(index);
            return value;
        }
    }
}
