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
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileAlreadyExistsException;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.VersionInfo;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.io.WriteMode;

/**
 * The YAML files that describe one graph, keyed by location. The graph file is always last, so a
 * reader that finds it also finds every file it refers to.
 *
 * <p>The files describe the dataset being written, not the one the metadata was loaded from: the
 * graph prefix is the way from the graph file to the dataset root, and an absolute location of a
 * vertex or edge file, which belongs to the loaded dataset, is replaced by the default file name
 * next to the graph file.
 */
final class MetadataFiles {
    private final Map<URI, byte[]> contents = new LinkedHashMap<>();

    MetadataFiles(GraphInfo graphInfo, URI datasetRoot, URI graphUri) {
        if (!graphInfo.isValidated()) {
            throw new IllegalStateException("Graph info must be valid before writing metadata.");
        }
        Map<URI, VertexInfo> vertices = new LinkedHashMap<>();
        for (VertexInfo vertexInfo : graphInfo.getVertexInfos()) {
            URI location =
                    location(graphInfo.getStoreUri(vertexInfo), vertexInfo.getType() + ".vertex");
            add(graphUri.resolve(location), vertexInfo.dump());
            vertices.put(location, vertexInfo);
        }
        Map<URI, EdgeInfo> edges = new LinkedHashMap<>();
        for (EdgeInfo edgeInfo : graphInfo.getEdgeInfos()) {
            URI location =
                    location(graphInfo.getStoreUri(edgeInfo), edgeInfo.getConcat() + ".edge");
            add(graphUri.resolve(location), edgeInfo.dump());
            edges.put(location, edgeInfo);
        }
        VersionInfo version = graphInfo.getVersion();
        GraphInfo written =
                new GraphInfo(
                        graphInfo.getName(),
                        vertices,
                        edges,
                        DatasetUris.relativeDirectory(graphUri.resolve("."), datasetRoot),
                        version == null ? null : version.toString(),
                        graphInfo.getLabels(),
                        graphInfo.getExtraInfo());
        add(graphUri, written.dump(graphUri));
    }

    /**
     * Keeps a location relative to the graph file. An absolute one, with a scheme or as a file
     * system path without one, becomes the default file name.
     */
    private static URI location(URI declared, String defaultName) {
        boolean relative =
                !declared.isAbsolute()
                        && declared.getRawAuthority() == null
                        && !declared.getRawPath().startsWith("/");
        if (relative) {
            return declared;
        }
        try {
            return new URI(null, null, defaultName + ".yml", null);
        } catch (URISyntaxException exception) {
            throw new IllegalArgumentException(
                    "No file name for metadata of '" + defaultName + "'.", exception);
        }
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
