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

import java.util.ArrayList;
import java.util.List;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.type.Cardinality;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.Schema;

/** Maps GraphAr edge metadata onto the physical schemas of its chunks. */
final class EdgeSchemas {
    static final Schema TOPOLOGY =
            new Schema(
                    List.of(
                            new Field(
                                    "_graphArSrcIndex",
                                    ColumnType.of(ColumnType.Kind.INT64),
                                    false),
                            new Field(
                                    "_graphArDstIndex",
                                    ColumnType.of(ColumnType.Kind.INT64),
                                    false)));
    static final Schema OFFSETS =
            new Schema(
                    List.of(
                            new Field(
                                    "_graphArOffset",
                                    ColumnType.of(ColumnType.Kind.INT64),
                                    false)));

    private EdgeSchemas() {}

    static Schema propertyGroup(PropertyGroup group) {
        List<Field> fields = new ArrayList<>(group.size());
        for (Property property : group) {
            ColumnType type = scalar(elementType(property));
            if (isList(property)) {
                type = ColumnType.listOf(type);
            }
            fields.add(new Field(property.getName(), type, property.isNullable()));
        }
        return new Schema(fields);
    }

    /** Returns whether a record holds a list: a list type, or a list or set cardinality. */
    static boolean isList(Property property) {
        return property.getDataType().isList() || property.getCardinality() != Cardinality.SINGLE;
    }

    static DataType elementType(Property property) {
        DataType type = property.getDataType();
        return type.isList() ? type.getValueType() : type;
    }

    private static ColumnType scalar(DataType type) {
        if (type.equals(DataType.BOOL)) {
            return ColumnType.of(ColumnType.Kind.BOOLEAN);
        }
        if (type.equals(DataType.INT32)) {
            return ColumnType.of(ColumnType.Kind.INT32);
        }
        if (type.equals(DataType.INT64)) {
            return ColumnType.of(ColumnType.Kind.INT64);
        }
        if (type.equals(DataType.FLOAT)) {
            return ColumnType.of(ColumnType.Kind.FLOAT32);
        }
        if (type.equals(DataType.DOUBLE)) {
            return ColumnType.of(ColumnType.Kind.FLOAT64);
        }
        if (type.equals(DataType.STRING)) {
            return ColumnType.of(ColumnType.Kind.STRING);
        }
        if (type.equals(DataType.DATE)) {
            return ColumnType.of(ColumnType.Kind.DATE);
        }
        if (type.equals(DataType.TIMESTAMP)) {
            return ColumnType.of(ColumnType.Kind.TIMESTAMP_MILLIS);
        }
        throw new IllegalArgumentException("Unsupported GraphAr property type: " + type);
    }
}
