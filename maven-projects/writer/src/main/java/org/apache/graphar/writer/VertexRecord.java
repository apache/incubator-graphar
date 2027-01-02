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
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** One vertex: its property values and the labels it carries. */
public final class VertexRecord {
    private final Map<String, Object> properties;
    private final Set<String> labels;

    /**
     * Creates a vertex.
     *
     * <p>The property map, its list values and the labels are copied, so the caller may reuse them.
     * The map may hold null values, which are accepted only for properties that the vertex metadata
     * declares nullable.
     *
     * @param properties the value of every vertex property, keyed by GraphAr property name
     * @param labels the labels that the vertex carries; may be empty, and a repeated label counts
     *     once
     */
    public VertexRecord(Map<String, Object> properties, Collection<String> labels) {
        Map<String, Object> copy =
                new LinkedHashMap<>(
                        Objects.requireNonNull(properties, "Properties cannot be null."));
        copy.replaceAll(
                (name, value) ->
                        value instanceof List<?>
                                ? Collections.unmodifiableList(new ArrayList<>((List<?>) value))
                                : value);
        this.properties = Collections.unmodifiableMap(copy);
        this.labels =
                Collections.unmodifiableSet(
                        new LinkedHashSet<>(
                                Objects.requireNonNull(labels, "Labels cannot be null.")));
    }

    /**
     * Returns the property values, including null values.
     *
     * @return the unmodifiable property values by name
     */
    public Map<String, Object> properties() {
        return properties;
    }

    /**
     * Returns the labels that the vertex carries.
     *
     * @return the unmodifiable labels
     */
    public Set<String> labels() {
        return labels;
    }
}
