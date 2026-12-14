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

package org.apache.graphar.info;

import java.net.URI;

final class UriUtils {
    private UriUtils() {}

    /**
     * Treat a GraphAr prefix as a directory so URI.resolve keeps its last path segment. An empty
     * relative prefix must stay relative.
     */
    static URI asDirectoryUri(URI baseUri) {
        String path = baseUri.getRawPath();
        if (path == null) {
            throw new IllegalArgumentException("baseUri must be hierarchical, but was " + baseUri);
        }
        if (path.endsWith("/") || (path.isEmpty() && baseUri.getRawAuthority() == null)) {
            return baseUri;
        }

        // Insert the slash before any query or fragment without re-encoding escaped path bytes.
        String value = baseUri.toString();
        int end = value.length();
        if (baseUri.getRawQuery() != null) {
            end = value.indexOf('?');
        } else if (baseUri.getRawFragment() != null) {
            end = value.indexOf('#');
        }
        return URI.create(value.substring(0, end) + "/" + value.substring(end));
    }
}
