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

package org.apache.graphar.info.loader;

import java.io.IOException;
import java.net.URI;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.info.yaml.AdjacentListYaml;
import org.apache.graphar.info.yaml.EdgeYaml;
import org.apache.graphar.info.yaml.GraphYaml;
import org.apache.graphar.info.yaml.PropertyGroupYaml;
import org.apache.graphar.info.yaml.VertexYaml;

public abstract class BaseGraphInfoLoader implements GraphInfoLoader {

    public abstract GraphInfo loadGraphInfo(URI graphYamlUri) throws IOException;

    public abstract VertexInfo loadVertexInfo(URI vertexYamlUri) throws IOException;

    public abstract EdgeInfo loadEdgeInfo(URI edgeYamlUri) throws IOException;

    protected GraphInfo buildGraphInfoFromGraphYaml(URI baseUri, GraphYaml graphYaml)
            throws IOException {

        URI defaultBaseUri = baseUri.resolve(".");
        if (graphYaml.getPrefix() != null && !graphYaml.getPrefix().isEmpty()) {
            defaultBaseUri = baseUri.resolve(graphYaml.getPrefix());
        }

        // load vertices
        Map<URI, VertexInfo> vertexInfos = new TreeMap<>();
        for (String vertexYamlPath : graphYaml.getVertices()) {
            URI vertexInfoUri = baseUri.resolve(vertexYamlPath);
            vertexInfos.put(vertexInfoUri, loadVertexInfo(vertexInfoUri));
        }
        // load edges
        Map<URI, EdgeInfo> edgeInfos = new TreeMap<>();
        for (String edgeYamlPath : graphYaml.getEdges()) {
            URI edgeInfoUri = baseUri.resolve(edgeYamlPath);
            edgeInfos.put(edgeInfoUri, loadEdgeInfo(edgeInfoUri));
        }
        return new GraphInfo(
                graphYaml.getName(),
                vertexInfos,
                edgeInfos,
                defaultBaseUri,
                graphYaml.getVersion(),
                graphYaml.getLabels() == null ? java.util.List.of() : graphYaml.getLabels(),
                graphYaml.getExtra_info() == null
                        ? Map.of()
                        : graphYaml.getExtra_info().stream()
                                .collect(
                                        Collectors.toMap(
                                                extraInfo -> extraInfo.getKey(),
                                                extraInfo -> extraInfo.getValue(),
                                                (left, right) -> right,
                                                java.util.LinkedHashMap::new)));
    }

    protected VertexInfo buildVertexInfoFromVertexYaml(VertexYaml vertexYaml) {
        requireField(vertexYaml.getType(), "type", "Vertex");
        return new VertexInfo(
                vertexYaml.getType(),
                vertexYaml.getChunk_size(),
                vertexYaml.getProperty_groups().stream()
                        .map(PropertyGroupYaml::toPropertyGroup)
                        .collect(Collectors.toList()),
                vertexYaml.getLabels(),
                vertexYaml.getPrefix(),
                vertexYaml.getVersion());
    }

    protected EdgeInfo buildEdgeInfoFromEdgeYaml(EdgeYaml edgeYaml) {
        requireField(edgeYaml.getSrc_type(), "src_type", "Edge");
        requireField(edgeYaml.getEdge_type(), "edge_type", "Edge");
        requireField(edgeYaml.getDst_type(), "dst_type", "Edge");
        return new EdgeInfo(
                edgeYaml.getSrc_type(),
                edgeYaml.getEdge_type(),
                edgeYaml.getDst_type(),
                edgeYaml.getChunk_size(),
                edgeYaml.getSrc_chunk_size(),
                edgeYaml.getDst_chunk_size(),
                edgeYaml.isDirected(),
                edgeYaml.getPrefix(),
                edgeYaml.getVersion(),
                edgeYaml.getAdj_lists().stream()
                        .map(AdjacentListYaml::toAdjacentList)
                        .collect(Collectors.toUnmodifiableList()),
                edgeYaml.getProperty_groups().stream()
                        .map(PropertyGroupYaml::toPropertyGroup)
                        .collect(Collectors.toList()));
    }

    private static void requireField(String value, String field, String kind) {
        if (value == null || value.isEmpty()) {
            throw new IllegalArgumentException(
                    kind + " metadata must have a non-empty field '" + field + "'.");
        }
    }
}
