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

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.io.WriteMode;

/**
 * The YAML files that describe one graph, keyed by location. The graph file is always last, so a
 * reader that finds it also finds every file it refers to.
 */
final class MetadataFiles {
    private final Map<URI, byte[]> contents = new LinkedHashMap<>();

    MetadataFiles(GraphInfo graphInfo, URI graphUri) {
        String graphYaml = graphInfo.dump(graphUri);
        for (VertexInfo vertexInfo : graphInfo.getVertexInfos()) {
            add(graphUri.resolve(graphInfo.getStoreUri(vertexInfo)), vertexInfo.dump());
        }
        for (EdgeInfo edgeInfo : graphInfo.getEdgeInfos()) {
            add(graphUri.resolve(graphInfo.getStoreUri(edgeInfo)), edgeInfo.dump());
        }
        add(graphUri, graphYaml);
    }

    void writeTo(ControlFiles files, WriteMode mode) throws IOException {
        if (mode == WriteMode.CREATE_NEW) {
            for (URI uri : contents.keySet()) {
                if (files.exists(uri)) {
                    throw new FileAlreadyExistsException(uri.toString());
                }
            }
        }
        for (Map.Entry<URI, byte[]> file : contents.entrySet()) {
            files.write(file.getKey(), file.getValue());
        }
    }

    private void add(URI uri, String yaml) {
        if (contents.put(uri.normalize(), yaml.getBytes(StandardCharsets.UTF_8)) != null) {
            throw new IllegalArgumentException(
                    "Two metadata files of the graph share the location " + uri + ".");
        }
    }
}
