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

import java.util.ArrayList;
import java.util.List;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.type.Cardinality;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.Schema;

/**
 * The columns that GraphAr metadata declares for each kind of chunk. Formats without stored types,
 * such as CSV, need them to decode a chunk.
 */
final class ChunkSchemas {
    static final String OFFSET_COLUMN = "_graphArOffset";

    static final Schema ADJACENCY =
            new Schema(
                    List.of(index(EdgeCursor.SOURCE_COLUMN), index(EdgeCursor.DESTINATION_COLUMN)));
    static final Schema OFFSETS = new Schema(List.of(index(OFFSET_COLUMN)));

    private ChunkSchemas() {}

    /** Returns the columns of an edge property chunk, or {@code null} if a type is not mapped. */
    static Schema edgeProperties(PropertyGroup group) {
        return properties(new ArrayList<>(), group);
    }

    /** Returns the columns of a vertex property chunk, or {@code null} if a type is not mapped. */
    static Schema vertexProperties(PropertyGroup group) {
        List<Field> fields = new ArrayList<>();
        fields.add(index(VertexCursor.INDEX_COLUMN));
        return properties(fields, group);
    }

    /** Returns the columns of a label chunk, which has no vertex index column. */
    static Schema labels(List<String> labels) {
        List<Field> fields = new ArrayList<>();
        for (String label : labels) {
            fields.add(new Field(label, ColumnType.of(ColumnType.Kind.BOOLEAN), true));
        }
        return new Schema(fields);
    }

    private static Schema properties(List<Field> fields, PropertyGroup group) {
        for (Property property : group) {
            DataType dataType = property.getDataType();
            boolean list = dataType.isList();
            ColumnType type = scalar(list ? dataType.getValueType() : dataType);
            if (type == null) {
                return null;
            }
            if (list || property.getCardinality() != Cardinality.SINGLE) {
                type = ColumnType.listOf(type);
            }
            fields.add(new Field(property.getName(), type, property.isNullable()));
        }
        return new Schema(fields);
    }

    private static ColumnType scalar(DataType dataType) {
        if (dataType.equals(DataType.BOOL)) {
            return ColumnType.of(ColumnType.Kind.BOOLEAN);
        }
        if (dataType.equals(DataType.INT32)) {
            return ColumnType.of(ColumnType.Kind.INT32);
        }
        if (dataType.equals(DataType.INT64)) {
            return ColumnType.of(ColumnType.Kind.INT64);
        }
        if (dataType.equals(DataType.FLOAT)) {
            return ColumnType.of(ColumnType.Kind.FLOAT32);
        }
        if (dataType.equals(DataType.DOUBLE)) {
            return ColumnType.of(ColumnType.Kind.FLOAT64);
        }
        if (dataType.equals(DataType.STRING)) {
            return ColumnType.of(ColumnType.Kind.STRING);
        }
        if (dataType.equals(DataType.DATE)) {
            return ColumnType.of(ColumnType.Kind.DATE);
        }
        if (dataType.equals(DataType.TIMESTAMP)) {
            return ColumnType.of(ColumnType.Kind.TIMESTAMP_MILLIS);
        }
        return null;
    }

    private static Field index(String name) {
        return new Field(name, ColumnType.of(ColumnType.Kind.INT64), false);
    }
}
