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

package org.apache.graphar.writer;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.type.DataType;

/**
 * Checks property values against their declared types and serializes edge records to spill files.
 */
final class EdgeRecordCodec {
    private final List<Property> properties;
    private final Set<String> propertyNames;

    EdgeRecordCodec(List<Property> properties) {
        this.properties = List.copyOf(properties);
        Set<String> names = new HashSet<>();
        for (Property property : properties) {
            names.add(property.getName());
        }
        this.propertyNames = Set.copyOf(names);
    }

    void validate(EdgeRecord record) {
        validate(record.properties());
    }

    void validate(Map<String, Object> values) {
        if (!values.keySet().equals(propertyNames)) {
            throw new IllegalArgumentException(
                    "Record properties "
                            + values.keySet()
                            + " do not match the declared properties "
                            + propertyNames
                            + ".");
        }
        for (Property property : properties) {
            validate(property, values.get(property.getName()));
        }
    }

    void write(DataOutputStream output, EdgeRecord record) throws IOException {
        output.writeLong(record.source());
        output.writeLong(record.destination());
        for (Property property : properties) {
            Object value = record.properties().get(property.getName());
            output.writeBoolean(value != null);
            if (value == null) {
                continue;
            }
            DataType type = EdgeSchemas.elementType(property);
            if (EdgeSchemas.isList(property)) {
                List<?> values = (List<?>) value;
                output.writeInt(values.size());
                for (Object element : values) {
                    writeScalar(output, type, element);
                }
            } else {
                writeScalar(output, type, value);
            }
        }
    }

    EdgeRecord read(DataInputStream input) throws IOException {
        long source = input.readLong();
        long destination = input.readLong();
        Map<String, Object> values = new LinkedHashMap<>();
        for (Property property : properties) {
            Object value = null;
            if (input.readBoolean()) {
                DataType type = EdgeSchemas.elementType(property);
                if (EdgeSchemas.isList(property)) {
                    int size = input.readInt();
                    if (size < 0) {
                        throw new IOException("Negative list length in an edge spill file.");
                    }
                    List<Object> elements = new ArrayList<>(size);
                    for (int index = 0; index < size; index++) {
                        elements.add(readScalar(input, type));
                    }
                    value = elements;
                } else {
                    value = readScalar(input, type);
                }
            }
            values.put(property.getName(), value);
        }
        return new EdgeRecord(source, destination, values);
    }

    private static void validate(Property property, Object value) {
        if (value == null) {
            if (!property.isNullable()) {
                throw new IllegalArgumentException(
                        "Property '" + property.getName() + "' is null but not nullable.");
            }
            return;
        }
        DataType type = EdgeSchemas.elementType(property);
        if (!EdgeSchemas.isList(property)) {
            requireScalar(property, type, value);
            return;
        }
        if (!(value instanceof List<?>)) {
            throw new IllegalArgumentException(
                    "Property '"
                            + property.getName()
                            + "' declares several values and must be a List.");
        }
        for (Object element : (List<?>) value) {
            if (element == null) {
                throw new IllegalArgumentException(
                        "Property '" + property.getName() + "' has a null list element.");
            }
            requireScalar(property, type, element);
        }
    }

    private static void requireScalar(Property property, DataType type, Object value) {
        boolean accepted;
        if (type.equals(DataType.BOOL)) {
            accepted = value instanceof Boolean;
        } else if (type.equals(DataType.INT32)) {
            accepted = value instanceof Byte || value instanceof Short || value instanceof Integer;
        } else if (type.equals(DataType.INT64)) {
            accepted =
                    value instanceof Byte
                            || value instanceof Short
                            || value instanceof Integer
                            || value instanceof Long;
        } else if (type.equals(DataType.FLOAT)) {
            accepted = value instanceof Float;
        } else if (type.equals(DataType.DOUBLE)) {
            accepted = value instanceof Float || value instanceof Double;
        } else if (type.equals(DataType.STRING)) {
            accepted = value instanceof String;
        } else if (type.equals(DataType.DATE)) {
            accepted = value instanceof LocalDate && fitsInt(((LocalDate) value).toEpochDay());
        } else if (type.equals(DataType.TIMESTAMP)) {
            accepted = value instanceof Instant && hasEpochMilli((Instant) value);
        } else {
            throw new IllegalArgumentException("Unsupported GraphAr property type: " + type);
        }
        if (!accepted) {
            throw new IllegalArgumentException(
                    "Property '"
                            + property.getName()
                            + "' is declared "
                            + type
                            + " but holds "
                            + value.getClass().getSimpleName()
                            + " "
                            + value
                            + ".");
        }
    }

    private static boolean fitsInt(long value) {
        return value >= Integer.MIN_VALUE && value <= Integer.MAX_VALUE;
    }

    private static boolean hasEpochMilli(Instant value) {
        try {
            value.toEpochMilli();
            return true;
        } catch (ArithmeticException overflow) {
            return false;
        }
    }

    private static void writeScalar(DataOutputStream output, DataType type, Object value)
            throws IOException {
        if (type.equals(DataType.BOOL)) {
            output.writeBoolean((Boolean) value);
        } else if (type.equals(DataType.INT32)) {
            output.writeInt(((Number) value).intValue());
        } else if (type.equals(DataType.INT64)) {
            output.writeLong(((Number) value).longValue());
        } else if (type.equals(DataType.FLOAT)) {
            output.writeFloat((Float) value);
        } else if (type.equals(DataType.DOUBLE)) {
            output.writeDouble(((Number) value).doubleValue());
        } else if (type.equals(DataType.STRING)) {
            byte[] bytes = ((String) value).getBytes(StandardCharsets.UTF_8);
            output.writeInt(bytes.length);
            output.write(bytes);
        } else if (type.equals(DataType.DATE)) {
            output.writeInt((int) ((LocalDate) value).toEpochDay());
        } else if (type.equals(DataType.TIMESTAMP)) {
            output.writeLong(((Instant) value).toEpochMilli());
        } else {
            throw new IllegalArgumentException("Unsupported GraphAr property type: " + type);
        }
    }

    private static Object readScalar(DataInputStream input, DataType type) throws IOException {
        if (type.equals(DataType.BOOL)) {
            return input.readBoolean();
        }
        if (type.equals(DataType.INT32)) {
            return input.readInt();
        }
        if (type.equals(DataType.INT64)) {
            return input.readLong();
        }
        if (type.equals(DataType.FLOAT)) {
            return input.readFloat();
        }
        if (type.equals(DataType.DOUBLE)) {
            return input.readDouble();
        }
        if (type.equals(DataType.STRING)) {
            int size = input.readInt();
            if (size < 0) {
                throw new IOException("Negative string length in an edge spill file.");
            }
            byte[] bytes = new byte[size];
            input.readFully(bytes);
            return new String(bytes, StandardCharsets.UTF_8);
        }
        if (type.equals(DataType.DATE)) {
            return LocalDate.ofEpochDay(input.readInt());
        }
        if (type.equals(DataType.TIMESTAMP)) {
            return Instant.ofEpochMilli(input.readLong());
        }
        throw new IOException("Unsupported GraphAr property type: " + type);
    }
}
