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

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.DoubleColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ListColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.orc.TypeDescription;

/**
 * Maps GraphAr column types to ORC types and moves single values between ORC column vectors and the
 * Java values of {@link org.apache.graphar.io.ObjectValueVector}.
 *
 * <p>The supported types are BOOLEAN, INT8, INT16, INT32, INT64, FLOAT32, FLOAT64, STRING, BINARY,
 * DATE, TIMESTAMP_MILLIS, and a LIST of any of them. ORC has no unsigned integers; reading maps ORC
 * {@code char} and {@code varchar} to STRING and both ORC timestamp kinds to TIMESTAMP_MILLIS,
 * dropping any precision finer than a millisecond. Every ORC column may hold nulls, so every field
 * read from ORC is nullable.
 *
 * <p>A timestamp is stored as ORC Java stores it, whole seconds plus a non-negative fraction, which
 * ORC Java, Spark and Arrow all read back. The one exception is an instant in the second before the
 * epoch, such as -1 ms: ORC Java's convention reads it back as +999 ms in every reader, so it is
 * stored with a negative fraction, as Arrow and GraphAr C++ store it. ORC Java and Arrow read that
 * correctly; Spark rejects it, as it rejects the same file written by GraphAr C++. Dates and
 * timestamps are proleptic Gregorian counts written without a calendar flag, as GraphAr C++ and
 * Spark write them.
 */
final class OrcTypes {
    private OrcTypes() {}

    /** Returns the GraphAr field for an ORC column, or throws if the type is not supported. */
    static Field field(String name, TypeDescription type) {
        return new Field(name, columnType(name, type), true);
    }

    private static ColumnType columnType(String name, TypeDescription type) {
        switch (type.getCategory()) {
            case BOOLEAN:
                return ColumnType.of(ColumnType.Kind.BOOLEAN);
            case BYTE:
                return ColumnType.of(ColumnType.Kind.INT8);
            case SHORT:
                return ColumnType.of(ColumnType.Kind.INT16);
            case INT:
                return ColumnType.of(ColumnType.Kind.INT32);
            case LONG:
                return ColumnType.of(ColumnType.Kind.INT64);
            case FLOAT:
                return ColumnType.of(ColumnType.Kind.FLOAT32);
            case DOUBLE:
                return ColumnType.of(ColumnType.Kind.FLOAT64);
            case STRING:
            case CHAR:
            case VARCHAR:
                return ColumnType.of(ColumnType.Kind.STRING);
            case BINARY:
                return ColumnType.of(ColumnType.Kind.BINARY);
            case DATE:
                return ColumnType.of(ColumnType.Kind.DATE);
            case TIMESTAMP:
            case TIMESTAMP_INSTANT:
                return ColumnType.of(ColumnType.Kind.TIMESTAMP_MILLIS);
            case LIST:
                TypeDescription element = type.getChildren().get(0);
                if (element.getCategory() == TypeDescription.Category.LIST) {
                    throw unsupported(name, type);
                }
                return ColumnType.listOf(columnType(name, element));
            default:
                throw unsupported(name, type);
        }
    }

    /** Returns the ORC type for a GraphAr field, or throws if ORC cannot hold it. */
    static TypeDescription orcType(Field field) {
        return orcType(field.name(), field.type(), true);
    }

    private static TypeDescription orcType(String name, ColumnType type, boolean allowList) {
        switch (type.kind()) {
            case BOOLEAN:
                return TypeDescription.createBoolean();
            case INT8:
                return TypeDescription.createByte();
            case INT16:
                return TypeDescription.createShort();
            case INT32:
                return TypeDescription.createInt();
            case INT64:
                return TypeDescription.createLong();
            case FLOAT32:
                return TypeDescription.createFloat();
            case FLOAT64:
                return TypeDescription.createDouble();
            case STRING:
                return TypeDescription.createString();
            case BINARY:
                return TypeDescription.createBinary();
            case DATE:
                return TypeDescription.createDate();
            case TIMESTAMP_MILLIS:
                return TypeDescription.createTimestamp();
            case LIST:
                if (allowList && type.elementType().isPresent()) {
                    return TypeDescription.createList(
                            orcType(name, type.elementType().get(), false));
                }
                break;
            default:
                break;
        }
        throw new IllegalArgumentException(
                "ORC cannot hold column '" + name + "' of type " + describe(type) + ".");
    }

    /** Reads the value at {@code row} of {@code vector}, or null. */
    static Object read(ColumnVector vector, ColumnType type, int row) {
        int index = vector.isRepeating ? 0 : row;
        if (!vector.noNulls && vector.isNull[index]) {
            return null;
        }
        switch (type.kind()) {
            case BOOLEAN:
                return ((LongColumnVector) vector).vector[index] != 0;
            case INT8:
                return (byte) ((LongColumnVector) vector).vector[index];
            case INT16:
                return (short) ((LongColumnVector) vector).vector[index];
            case INT32:
                return (int) ((LongColumnVector) vector).vector[index];
            case INT64:
                return ((LongColumnVector) vector).vector[index];
            case FLOAT32:
                return (float) ((DoubleColumnVector) vector).vector[index];
            case FLOAT64:
                return ((DoubleColumnVector) vector).vector[index];
            case STRING:
                BytesColumnVector text = (BytesColumnVector) vector;
                return new String(
                        text.vector[index],
                        text.start[index],
                        text.length[index],
                        StandardCharsets.UTF_8);
            case BINARY:
                BytesColumnVector bytes = (BytesColumnVector) vector;
                byte[] copy = new byte[bytes.length[index]];
                System.arraycopy(bytes.vector[index], bytes.start[index], copy, 0, copy.length);
                return ByteBuffer.wrap(copy);
            case DATE:
                return LocalDate.ofEpochDay(((LongColumnVector) vector).vector[index]);
            case TIMESTAMP_MILLIS:
                return Instant.ofEpochMilli(((TimestampColumnVector) vector).time[index]);
            case LIST:
                ListColumnVector list = (ListColumnVector) vector;
                ColumnType elementType = type.elementType().get();
                int offset = (int) list.offsets[index];
                int length = (int) list.lengths[index];
                List<Object> values = new ArrayList<>(length);
                for (int element = 0; element < length; element++) {
                    values.add(read(list.child, elementType, offset + element));
                }
                return Collections.unmodifiableList(values);
            default:
                throw new IllegalStateException("Unmapped type " + type.kind());
        }
    }

    /**
     * Writes {@code value} at {@code row} of {@code vector}.
     *
     * @throws IllegalArgumentException if the value is null in a non-nullable field or is not a
     *     Java value accepted for the type
     */
    static void write(ColumnVector vector, Field field, int row, Object value) {
        try {
            write(vector, field.type(), field.nullable(), row, value);
        } catch (ClassCastException | IllegalArgumentException exception) {
            throw new IllegalArgumentException(
                    "Column '" + field.name() + "': " + exception.getMessage(), exception);
        }
    }

    private static void write(
            ColumnVector vector, ColumnType type, boolean nullable, int row, Object value) {
        if (value == null) {
            if (!nullable) {
                throw new IllegalArgumentException("null in a non-nullable field");
            }
            vector.noNulls = false;
            vector.isNull[row] = true;
            return;
        }
        vector.isNull[row] = false;
        switch (type.kind()) {
            case BOOLEAN:
                ((LongColumnVector) vector).vector[row] = ((Boolean) value) ? 1 : 0;
                return;
            case INT8:
                ((LongColumnVector) vector).vector[row] =
                        integral(value, Byte.MIN_VALUE, Byte.MAX_VALUE);
                return;
            case INT16:
                ((LongColumnVector) vector).vector[row] =
                        integral(value, Short.MIN_VALUE, Short.MAX_VALUE);
                return;
            case INT32:
                ((LongColumnVector) vector).vector[row] =
                        integral(value, Integer.MIN_VALUE, Integer.MAX_VALUE);
                return;
            case INT64:
                ((LongColumnVector) vector).vector[row] =
                        integral(value, Long.MIN_VALUE, Long.MAX_VALUE);
                return;
            case FLOAT32:
                ((DoubleColumnVector) vector).vector[row] = (Float) value;
                return;
            case FLOAT64:
                ((DoubleColumnVector) vector).vector[row] = (Double) value;
                return;
            case STRING:
                ((BytesColumnVector) vector)
                        .setVal(row, ((String) value).getBytes(StandardCharsets.UTF_8));
                return;
            case BINARY:
                ByteBuffer buffer = ((ByteBuffer) value).duplicate();
                byte[] bytes = new byte[buffer.remaining()];
                buffer.get(bytes);
                ((BytesColumnVector) vector).setVal(row, bytes);
                return;
            case DATE:
                ((LongColumnVector) vector).vector[row] = ((LocalDate) value).toEpochDay();
                return;
            case TIMESTAMP_MILLIS:
                long millis = ((Instant) value).toEpochMilli();
                TimestampColumnVector timestamps = (TimestampColumnVector) vector;
                timestamps.time[row] = millis;
                timestamps.nanos[row] =
                        (int)
                                        (millis < 0 && millis > -1000L
                                                ? millis
                                                : Math.floorMod(millis, 1000L))
                                * 1_000_000;
                return;
            case LIST:
                List<?> values = (List<?>) value;
                ListColumnVector list = (ListColumnVector) vector;
                int offset = list.childCount;
                list.offsets[row] = offset;
                list.lengths[row] = values.size();
                list.childCount += values.size();
                list.child.ensureSize(list.childCount, true);
                ColumnType elementType = type.elementType().get();
                boolean elementNullable = elementNullable(type);
                for (int element = 0; element < values.size(); element++) {
                    write(
                            list.child,
                            elementType,
                            elementNullable,
                            offset + element,
                            values.get(element));
                }
                return;
            default:
                throw new IllegalStateException("Unmapped type " + type.kind());
        }
    }

    private static boolean elementNullable(ColumnType listType) {
        List<Field> children = listType.children();
        return children.isEmpty() || children.get(0).nullable();
    }

    private static long integral(Object value, long minimum, long maximum) {
        if (!(value instanceof Byte
                || value instanceof Short
                || value instanceof Integer
                || value instanceof Long)) {
            throw new IllegalArgumentException(
                    "expected an integer but got " + value.getClass().getName());
        }
        long number = ((Number) value).longValue();
        if (number < minimum || number > maximum) {
            throw new IllegalArgumentException(number + " does not fit the column type");
        }
        return number;
    }

    private static IllegalArgumentException unsupported(String name, TypeDescription type) {
        return new IllegalArgumentException(
                "Unsupported ORC column '" + name + "' of type " + type + ".");
    }

    private static String describe(ColumnType type) {
        return type.elementType().isPresent()
                ? type.kind() + "<" + describe(type.elementType().get()) + ">"
                : type.kind().toString();
    }
}
