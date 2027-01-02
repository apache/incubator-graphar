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

import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * The selected property values of one row as an unmodifiable map in declaration order. The names
 * are shared by all rows of a cursor, so a row holds only its values.
 */
final class PropertyRow extends AbstractMap<String, Object> {
    private final Columns columns;
    private final Object[] values;

    /** Keeps {@code values} without a copy, one value per column. */
    PropertyRow(Columns columns, Object[] values) {
        if (values.length != columns.size()) {
            throw new IllegalArgumentException(
                    "A row of " + columns.size() + " properties has " + values.length + " values.");
        }
        this.columns = columns;
        this.values = values;
    }

    @Override
    public int size() {
        return values.length;
    }

    @Override
    public boolean containsKey(Object name) {
        return columns.positions.containsKey(name);
    }

    @Override
    public Object get(Object name) {
        Integer position = columns.positions.get(name);
        return position == null ? null : values[position];
    }

    @Override
    public Set<Map.Entry<String, Object>> entrySet() {
        return new AbstractSet<>() {
            @Override
            public int size() {
                return values.length;
            }

            @Override
            public Iterator<Map.Entry<String, Object>> iterator() {
                return new Entries();
            }
        };
    }

    private final class Entries implements Iterator<Map.Entry<String, Object>> {
        private int position;

        @Override
        public boolean hasNext() {
            return position < values.length;
        }

        @Override
        public Map.Entry<String, Object> next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            Map.Entry<String, Object> entry =
                    new SimpleImmutableEntry<>(columns.names.get(position), values[position]);
            position++;
            return entry;
        }
    }

    /** The distinct property names of a cursor, in the order of its selections. */
    static final class Columns {
        private final List<String> names = new ArrayList<>();
        private final Map<String, Integer> positions = new HashMap<>();

        Columns(List<PropertySelection> selections) {
            for (PropertySelection selection : selections) {
                for (String name : selection.names) {
                    positions.put(name, names.size());
                    names.add(name);
                }
            }
        }

        int size() {
            return names.size();
        }
    }
}
