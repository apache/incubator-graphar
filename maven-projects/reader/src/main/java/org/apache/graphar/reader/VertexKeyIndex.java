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

import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.info.type.Cardinality;
import org.apache.graphar.info.type.DataType;

/**
 * Finds a vertex ID by the value of a unique property, such as the primary key.
 *
 * <p>GraphAr numbers the vertices of a type by their position, and a dataset does not store which
 * position a key has. This index reads the key column once and answers from memory after that. It
 * takes about 16 to 24 bytes per vertex for an integer key, and more for a string key, because the
 * strings are kept too.
 *
 * <p>An index does not change after it is built, and several threads can use it.
 */
public final class VertexKeyIndex {
    /** The result of a lookup for a key that no vertex has. */
    public static final long NOT_FOUND = -1;

    private static final int MAX_VERTICES = (1 << 29) - 1;

    private final String property;
    private final long[] longKeys;
    private final String[] stringKeys;
    private final int[] slots;

    /** Takes filled arrays, so that the index is safe to share without synchronization. */
    private VertexKeyIndex(String property, long[] longKeys, String[] stringKeys, int[] slots) {
        this.property = property;
        this.longKeys = longKeys;
        this.stringKeys = stringKeys;
        this.slots = slots;
    }

    /**
     * Reads the primary key of every vertex and builds an index over it.
     *
     * @param vertices the vertex type
     * @return the index
     * @throws IOException if a chunk cannot be read
     * @throws IllegalArgumentException if the type does not have exactly one primary key, or for
     *     the reasons given in {@link #build(VertexReader, String)}
     */
    public static VertexKeyIndex build(VertexReader vertices) throws IOException {
        VertexInfo info = vertices.vertexInfo();
        String primary = null;
        for (PropertyGroup group : info.getPropertyGroups()) {
            for (Property property : group.getPropertyList()) {
                if (property.isPrimary()) {
                    if (primary != null) {
                        throw new IllegalArgumentException(
                                "Vertex type "
                                        + info.getType()
                                        + " has more than one primary key: "
                                        + primary
                                        + ", "
                                        + property.getName()
                                        + ".");
                    }
                    primary = property.getName();
                }
            }
        }
        if (primary == null) {
            throw new IllegalArgumentException(
                    "Vertex type " + info.getType() + " has no primary key.");
        }
        return build(vertices, primary);
    }

    /**
     * Reads one property of every vertex and builds an index over it.
     *
     * @param vertices the vertex type
     * @param property the name of an int32, int64 or string property with one value per vertex
     * @return the index
     * @throws IOException if a chunk cannot be read
     * @throws IllegalArgumentException if the property is not declared or has another type, if a
     *     vertex has no value for it, if two vertices have the same value, or if the type has 2^29
     *     vertices or more
     */
    public static VertexKeyIndex build(VertexReader vertices, String property) throws IOException {
        Objects.requireNonNull(property, "Property cannot be null.");
        VertexInfo info = vertices.vertexInfo();
        Property declared = declared(info, property);
        DataType type = declared.getDataType();
        if (declared.getCardinality() != Cardinality.SINGLE
                || (type != DataType.INT32 && type != DataType.INT64 && type != DataType.STRING)) {
            throw new IllegalArgumentException(
                    "Property "
                            + property
                            + " of type "
                            + type
                            + " and cardinality "
                            + declared.getCardinality()
                            + " cannot be a key.");
        }
        long count = vertices.vertexCount();
        if (count > MAX_VERTICES) {
            throw new IllegalArgumentException(
                    "Vertex type " + info.getType() + " has too many vertices to index: " + count);
        }
        int size = (int) count;
        int[] slots = new int[Integer.highestOneBit(Math.max(1, size)) << 2];
        Arrays.fill(slots, -1);
        long[] longKeys = type == DataType.STRING ? null : new long[size];
        String[] stringKeys = type == DataType.STRING ? new String[size] : null;
        try (VertexCursor cursor = vertices.scan(0, count, List.of(property))) {
            while (cursor.next()) {
                int vertex = (int) cursor.vertex().id();
                Object key = cursor.vertex().property(property);
                int slot;
                if (stringKeys != null && key instanceof String) {
                    stringKeys[vertex] = (String) key;
                    slot = slotOf(slots, stringKeys, stringKeys[vertex]);
                } else if (longKeys != null && (key instanceof Long || key instanceof Integer)) {
                    longKeys[vertex] = ((Number) key).longValue();
                    slot = slotOf(slots, longKeys, longKeys[vertex]);
                } else {
                    throw new IllegalArgumentException(
                            "Vertex "
                                    + vertex
                                    + (key == null
                                            ? " has no value"
                                            : " has a " + key.getClass().getSimpleName())
                                    + " for "
                                    + type
                                    + " key "
                                    + property
                                    + ".");
                }
                if (slots[slot] >= 0) {
                    throw new IllegalArgumentException(
                            "Vertices "
                                    + slots[slot]
                                    + " and "
                                    + vertex
                                    + " have the same value for key "
                                    + property
                                    + ": "
                                    + key);
                }
                slots[slot] = vertex;
            }
        }
        return new VertexKeyIndex(property, longKeys, stringKeys, slots);
    }

    private static Property declared(VertexInfo info, String name) {
        for (PropertyGroup group : info.getPropertyGroups()) {
            for (Property property : group.getPropertyList()) {
                if (property.getName().equals(name)) {
                    return property;
                }
            }
        }
        throw new IllegalArgumentException(
                "Vertex type " + info.getType() + " has no property " + name + ".");
    }

    /**
     * Returns the name of the indexed property.
     *
     * @return the property name
     */
    public String property() {
        return property;
    }

    /**
     * Returns the number of indexed vertices.
     *
     * @return the vertex count
     */
    public long size() {
        return stringKeys != null ? stringKeys.length : longKeys.length;
    }

    /**
     * Finds the vertex with an integer key.
     *
     * @param key the value of the indexed property
     * @return the vertex ID, or {@link #NOT_FOUND}
     * @throws IllegalStateException if the indexed property is a string
     */
    public long find(long key) {
        if (longKeys == null) {
            throw new IllegalStateException("Key " + property + " is a string.");
        }
        return slots[slotOf(slots, longKeys, key)];
    }

    /**
     * Finds the vertex with a string key.
     *
     * @param key the value of the indexed property
     * @return the vertex ID, or {@link #NOT_FOUND}
     * @throws IllegalStateException if the indexed property is an integer
     */
    public long find(String key) {
        Objects.requireNonNull(key, "Key cannot be null.");
        if (stringKeys == null) {
            throw new IllegalStateException("Key " + property + " is an integer.");
        }
        return slots[slotOf(slots, stringKeys, key)];
    }

    /** Returns the slot that holds the key, or the free one where it belongs. */
    private static int slotOf(int[] slots, long[] keys, long key) {
        int slot = firstSlot(slots, key);
        while (slots[slot] >= 0 && keys[slots[slot]] != key) {
            slot = (slot + 1) & (slots.length - 1);
        }
        return slot;
    }

    private static int slotOf(int[] slots, String[] keys, String key) {
        int slot = firstSlot(slots, key.hashCode());
        while (slots[slot] >= 0 && !keys[slots[slot]].equals(key)) {
            slot = (slot + 1) & (slots.length - 1);
        }
        return slot;
    }

    /**
     * Mixes all 64 bits with the MurmurHash3 finalizer. Keys often differ only in a few high or low
     * bits, and {@link Long#hashCode(long)} would give many of them the same value.
     */
    private static int firstSlot(int[] slots, long key) {
        long mixed = key;
        mixed = (mixed ^ (mixed >>> 33)) * 0xff51afd7ed558ccdL;
        mixed = (mixed ^ (mixed >>> 33)) * 0xc4ceb9fe1a85ec53L;
        return (int) (mixed ^ (mixed >>> 33)) & (slots.length - 1);
    }
}
