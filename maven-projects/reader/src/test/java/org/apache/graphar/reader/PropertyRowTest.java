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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.info.type.FileType;
import org.junit.Test;

/** Checks that a property row behaves like the unmodifiable map it stands for. */
public class PropertyRowTest {
    private static final List<PropertyGroup> GROUPS =
            List.of(group("a/", "first", "second"), group("b/", "third"));
    private static final PropertyRow.Columns COLUMNS =
            new PropertyRow.Columns(
                    PropertySelection.select(GROUPS, List.of("third", "second", "first")));

    private static PropertyGroup group(String prefix, String... names) {
        List<Property> properties = new ArrayList<>();
        for (String name : names) {
            properties.add(new Property(name, DataType.STRING, false, true));
        }
        return new PropertyGroup(properties, FileType.PARQUET, prefix);
    }

    private static PropertyRow row(Object... values) {
        return new PropertyRow(COLUMNS, values);
    }

    private static Map<String, Object> map(Object first, Object second, Object third) {
        Map<String, Object> map = new LinkedHashMap<>();
        map.put("first", first);
        map.put("second", second);
        map.put("third", third);
        return map;
    }

    @Test
    public void equalsAMapWithTheSameEntries() {
        Map<String, Object> expected = map("x", null, 3);
        PropertyRow row = row("x", null, 3);

        assertEquals(expected, row);
        assertEquals(row, expected);
        assertEquals(expected.hashCode(), row.hashCode());
        assertEquals(expected.toString(), row.toString());
        assertNotEquals(map("x", null, 4), row);
    }

    @Test
    public void listsPropertiesInDeclarationOrder() {
        PropertyRow row = row(1, 2, 3);

        assertEquals(List.of("first", "second", "third"), new ArrayList<>(row.keySet()));
        assertEquals(Arrays.asList(1, 2, 3), new ArrayList<>(row.values()));
        assertEquals(3, row.size());
    }

    @Test
    public void tellsANullValueFromAMissingProperty() {
        PropertyRow row = row(1, null, 3);

        assertNull(row.get("second"));
        assertTrue(row.containsKey("second"));
        assertNull(row.get("fourth"));
        assertFalse(row.containsKey("fourth"));
        assertFalse(row.containsKey(null));
        assertEquals("none", row.getOrDefault("fourth", "none"));
        assertNull(row.getOrDefault("second", "none"));
    }

    @Test
    public void rejectsChanges() {
        PropertyRow row = row(1, 2, 3);
        Iterator<Map.Entry<String, Object>> entries = row.entrySet().iterator();
        Map.Entry<String, Object> entry = entries.next();

        assertThrows(UnsupportedOperationException.class, () -> row.put("first", 5));
        assertThrows(UnsupportedOperationException.class, () -> row.remove("first"));
        assertThrows(UnsupportedOperationException.class, row::clear);
        assertThrows(UnsupportedOperationException.class, entries::remove);
        assertThrows(UnsupportedOperationException.class, () -> entry.setValue(5));
        assertThrows(UnsupportedOperationException.class, () -> row.replaceAll((name, value) -> 5));
        assertEquals(map(1, 2, 3), row);
    }

    @Test
    public void endsAfterTheLastEntry() {
        Iterator<Map.Entry<String, Object>> entries = row(1, 2, 3).entrySet().iterator();
        entries.next();
        entries.next();
        entries.next();

        assertFalse(entries.hasNext());
        assertThrows(NoSuchElementException.class, entries::next);
    }

    @Test
    public void rejectsARowOfAnotherWidth() {
        assertThrows(IllegalArgumentException.class, () -> row(1, 2));
    }
}
