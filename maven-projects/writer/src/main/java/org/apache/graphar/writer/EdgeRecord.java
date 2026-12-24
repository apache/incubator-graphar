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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** One edge and its property values, aligned by the physical row it is written to. */
public final class EdgeRecord {
    private final long source;
    private final long destination;
    private final Map<String, Object> properties;

    /**
     * Creates an edge.
     *
     * <p>The property map and its list values are copied, so the caller may reuse them. The map may
     * hold null values, which are accepted only for properties that the edge metadata declares
     * nullable.
     *
     * @param source the source vertex ID
     * @param destination the destination vertex ID
     * @param properties the value of every edge property, keyed by GraphAr property name
     */
    public EdgeRecord(long source, long destination, Map<String, Object> properties) {
        this.source = source;
        this.destination = destination;
        Map<String, Object> copy =
                new LinkedHashMap<>(
                        Objects.requireNonNull(properties, "Properties cannot be null."));
        copy.replaceAll(
                (name, value) ->
                        value instanceof List<?>
                                ? Collections.unmodifiableList(new ArrayList<>((List<?>) value))
                                : value);
        this.properties = Collections.unmodifiableMap(copy);
    }

    /**
     * Returns the source vertex ID.
     *
     * @return the source vertex ID
     */
    public long source() {
        return source;
    }

    /**
     * Returns the destination vertex ID.
     *
     * @return the destination vertex ID
     */
    public long destination() {
        return destination;
    }

    /**
     * Returns the property values, including null values.
     *
     * @return the unmodifiable property values by name
     */
    public Map<String, Object> properties() {
        return properties;
    }
}
