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

import java.net.URI;
import java.util.Objects;

/** Resolves relative GraphAr metadata URIs at the graph-writer boundary. */
final class DatasetUris {
    private DatasetUris() {}

    static URI directory(URI datasetRoot) {
        Objects.requireNonNull(datasetRoot, "Dataset root cannot be null.");
        String value = datasetRoot.toString();
        if (value.isEmpty()) {
            throw new IllegalArgumentException("Dataset root cannot be empty.");
        }
        return value.endsWith("/") ? datasetRoot : URI.create(value + "/");
    }

    static URI resolve(URI datasetRoot, URI uri) {
        return uri.isAbsolute() ? uri : datasetRoot.resolve(uri);
    }

    /**
     * Returns {@code target} as seen from {@code base}, both directories, with {@code ..} where
     * needed: empty for the same directory, and {@code target} itself if they are on different
     * storages.
     */
    static URI relativeDirectory(URI base, URI target) {
        URI from = base.normalize();
        URI to = target.normalize();
        if (from.isOpaque()
                || to.isOpaque()
                || !Objects.equals(from.getScheme(), to.getScheme())
                || !Objects.equals(from.getRawAuthority(), to.getRawAuthority())) {
            return to;
        }
        String[] fromParts = from.getRawPath().split("/");
        String[] toParts = to.getRawPath().split("/");
        int common = 0;
        while (common < Math.min(fromParts.length, toParts.length)
                && fromParts[common].equals(toParts[common])) {
            common++;
        }
        StringBuilder path = new StringBuilder();
        for (int index = common; index < fromParts.length; index++) {
            path.append("../");
        }
        for (int index = common; index < toParts.length; index++) {
            path.append(toParts[index]).append('/');
        }
        return URI.create(path.toString());
    }
}
