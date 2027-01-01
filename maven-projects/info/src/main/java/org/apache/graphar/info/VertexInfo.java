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

import java.io.Writer;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import org.apache.graphar.info.type.Cardinality;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.info.yaml.GraphYaml;
import org.apache.graphar.info.yaml.VertexYaml;
import org.yaml.snakeyaml.Yaml;

public class VertexInfo {
    private final String type;
    private final long chunkSize;
    private final PropertyGroups propertyGroups;
    private final List<String> labels;
    private final URI baseUri;
    private final VersionInfo version;

    public static VertexInfoBuilder builder() {
        return new VertexInfoBuilder();
    }

    public static class VertexInfoBuilder {
        private String type;
        private long chunkSize;
        private PropertyGroups propertyGroups;
        private URI baseUri;
        private VersionInfo version;
        private List<String> labels;
        private List<PropertyGroup> propertyGroupsAsListTemp;

        private VertexInfoBuilder() {}

        public VertexInfoBuilder type(String type) {
            this.type = type;
            return this;
        }

        public VertexInfoBuilder chunkSize(long chunkSize) {
            this.chunkSize = chunkSize;
            return this;
        }

        public VertexInfoBuilder baseUri(URI baseUri) {
            this.baseUri = baseUri;

            return this;
        }

        public VertexInfoBuilder baseUri(String baseUri) {
            this.baseUri = URI.create(baseUri);

            return this;
        }

        public VertexInfoBuilder version(VersionInfo version) {
            this.version = version;

            return this;
        }

        public VertexInfoBuilder version(String version) {
            this.version = VersionParser.getVersion(version);

            return this;
        }

        public VertexInfoBuilder labels(List<String> labels) {
            this.labels = labels == null ? null : new ArrayList<>(labels);
            return this;
        }

        public VertexInfoBuilder addLabel(String label) {
            if (labels == null) {
                labels = new ArrayList<>();
            }
            labels.add(label);
            return this;
        }

        public VertexInfoBuilder addPropertyGroup(PropertyGroup propertyGroup) {
            if (propertyGroupsAsListTemp == null) {
                propertyGroupsAsListTemp = new ArrayList<>();
            }
            propertyGroupsAsListTemp.add(propertyGroup);
            return this;
        }

        public VertexInfoBuilder addPropertyGroups(List<PropertyGroup> propertyGroups) {
            if (propertyGroupsAsListTemp == null) {
                propertyGroupsAsListTemp = new ArrayList<>();
            }
            propertyGroupsAsListTemp.addAll(propertyGroups);
            return this;
        }

        public VertexInfoBuilder propertyGroups(PropertyGroups propertyGroups) {
            this.propertyGroups = propertyGroups;
            return this;
        }

        private PropertyGroups buildPropertyGroups() {
            if (propertyGroupsAsListTemp == null) {
                return propertyGroups == null ? new PropertyGroups(List.of()) : propertyGroups;
            }
            if (propertyGroups == null) {
                return new PropertyGroups(propertyGroupsAsListTemp);
            }

            PropertyGroups result = propertyGroups;
            for (PropertyGroup group : propertyGroupsAsListTemp) {
                result = result.addPropertyGroupAsNew(group).orElse(result);
            }
            return result;
        }

        /**
         * Builds a new VertexInfo from the current configuration. This builder can be reused. Later
         * changes to the builder do not affect previously built instances.
         */
        public VertexInfo build() {
            if (type == null || type.isEmpty()) {
                throw new IllegalArgumentException("Type cannot be null or empty");
            }

            if (chunkSize < 0) {
                throw new IllegalArgumentException("Chunk size cannot be negative: " + chunkSize);
            }
            if (baseUri == null) {
                throw new IllegalArgumentException("Base URI cannot be null");
            }

            return new VertexInfo(this);
        }
    }

    private VertexInfo(VertexInfoBuilder builder) {
        this.type = builder.type;
        this.chunkSize = builder.chunkSize;
        this.labels =
                builder.labels == null ? Collections.emptyList() : List.copyOf(builder.labels);
        this.propertyGroups = builder.buildPropertyGroups();
        this.baseUri = builder.baseUri;
        this.version = builder.version;
    }

    public VertexInfo(
            String type,
            long chunkSize,
            List<PropertyGroup> propertyGroups,
            String prefix,
            String version) {
        this(type, chunkSize, propertyGroups, Collections.emptyList(), URI.create(prefix), version);
    }

    public VertexInfo(
            String type,
            long chunkSize,
            List<PropertyGroup> propertyGroups,
            List<String> labels,
            String prefix,
            String version) {
        this(type, chunkSize, propertyGroups, labels, URI.create(prefix), version);
    }

    public VertexInfo(
            String type,
            long chunkSize,
            List<PropertyGroup> propertyGroups,
            URI baseUri,
            String version) {
        this(type, chunkSize, propertyGroups, Collections.emptyList(), baseUri, version);
    }

    public VertexInfo(
            String type,
            long chunkSize,
            List<PropertyGroup> propertyGroups,
            List<String> labels,
            URI baseUri,
            String version) {
        this(type, chunkSize, propertyGroups, labels, baseUri, VersionParser.getVersion(version));
    }

    public VertexInfo(
            String type,
            long chunkSize,
            List<PropertyGroup> propertyGroups,
            List<String> labels,
            URI baseUri,
            VersionInfo version) {
        if (chunkSize < 0) {
            throw new IllegalArgumentException("Chunk size cannot be negative: " + chunkSize);
        }
        this.type = type;
        this.chunkSize = chunkSize;
        this.propertyGroups = new PropertyGroups(propertyGroups);
        this.labels = labels == null ? Collections.emptyList() : List.copyOf(labels);
        this.baseUri = baseUri;
        this.version = version;
    }

    public Optional<VertexInfo> addPropertyGroupAsNew(PropertyGroup propertyGroup) {
        return propertyGroups
                .addPropertyGroupAsNew(propertyGroup)
                .map(PropertyGroups::getPropertyGroupList)
                .map(
                        newPropertyGroups ->
                                new VertexInfo(
                                        type,
                                        chunkSize,
                                        newPropertyGroups,
                                        labels,
                                        baseUri,
                                        version));
    }

    public Optional<VertexInfo> removePropertyGroupAsNew(PropertyGroup propertyGroup) {
        return propertyGroups
                .removePropertyGroupAsNew(propertyGroup)
                .map(PropertyGroups::getPropertyGroupList)
                .map(
                        newPropertyGroups ->
                                new VertexInfo(
                                        type,
                                        chunkSize,
                                        newPropertyGroups,
                                        labels,
                                        baseUri,
                                        version));
    }

    public int getPropertyGroupNum() {
        return propertyGroups.getPropertyGroupNum();
    }

    public Cardinality getCardinality(String propertyName) {
        return propertyGroups.getCardinality(propertyName);
    }

    public DataType getPropertyType(String propertyName) {
        return propertyGroups.getPropertyType(propertyName);
    }

    public boolean hasProperty(String propertyName) {
        return propertyGroups.hasProperty(propertyName);
    }

    public boolean isPrimaryKey(String propertyName) {
        return propertyGroups.isPrimaryKey(propertyName);
    }

    public boolean isNullableKey(String propertyName) {
        return propertyGroups.isNullableKey(propertyName);
    }

    public boolean hasPropertyGroup(PropertyGroup propertyGroup) {
        return propertyGroups.hasPropertyGroup(propertyGroup);
    }

    public PropertyGroup getPropertyGroup(String property) {
        return propertyGroups.getPropertyGroup(property);
    }

    public PropertyGroup getPropertyGroupByIndex(int index) {
        return propertyGroups.getPropertyGroupByIndex(index);
    }

    public URI getPropertyGroupUri(PropertyGroup propertyGroup) {
        checkPropertyGroupExist(propertyGroup);
        return UriUtils.asDirectoryUri(getBaseUri()).resolve(propertyGroup.getBaseUri());
    }

    public URI getPropertyGroupChunkUri(PropertyGroup propertyGroup, long chunkIndex) {
        return UriUtils.asDirectoryUri(getPropertyGroupUri(propertyGroup))
                .resolve("chunk" + chunkIndex);
    }

    /**
     * Returns the chunk that holds one boolean column per label for a vertex chunk. Label chunks
     * are always Parquet files.
     *
     * @param chunkIndex the vertex chunk index
     * @return the label chunk URI
     * @throws IllegalStateException if this vertex type has no labels
     */
    public URI getLabelChunkUri(long chunkIndex) {
        if (labels.isEmpty()) {
            throw new IllegalStateException("Vertex type " + type + " has no labels.");
        }
        return UriUtils.asDirectoryUri(getBaseUri()).resolve("labels/chunk" + chunkIndex);
    }

    public URI getVerticesNumFileUri() {
        return UriUtils.asDirectoryUri(getBaseUri()).resolve("vertex_count");
    }

    public void dump(Writer output) {
        if (!isValidated()) {
            throw new IllegalStateException("VertexInfo is not valid and cannot be dumped.");
        }
        Yaml yaml = new Yaml(GraphYaml.getRepresenter(), GraphYaml.getDumperOptions());
        VertexYaml vertexYaml = new VertexYaml(this);
        yaml.dump(vertexYaml, output);
    }

    public String dump() {
        if (!isValidated()) {
            throw new IllegalStateException("VertexInfo is not valid and cannot be dumped.");
        }
        Yaml yaml = new Yaml(GraphYaml.getRepresenter(), GraphYaml.getDumperOptions());
        VertexYaml vertexYaml = new VertexYaml(this);
        return yaml.dump(vertexYaml);
    }

    public String getType() {
        return type;
    }

    public long getChunkSize() {
        return chunkSize;
    }

    public List<String> getLabels() {
        return labels;
    }

    public List<PropertyGroup> getPropertyGroups() {
        return propertyGroups.getPropertyGroupList();
    }

    public String getPrefix() {
        return baseUri == null ? null : baseUri.toString();
    }

    public URI getBaseUri() {
        return baseUri;
    }

    public VersionInfo getVersion() {
        return version;
    }

    private void checkPropertyGroupExist(PropertyGroup propertyGroup) {
        if (propertyGroup == null) {
            throw new IllegalArgumentException("Property group is null");
        }
        if (!hasPropertyGroup(propertyGroup)) {
            throw new IllegalArgumentException(
                    "Property group "
                            + propertyGroup
                            + " does not exist in the vertex "
                            + getType());
        }
    }

    public boolean isValidated() {
        // Check if type and baseUri is not empty and chunkSize is positive
        if (type == null || type.isEmpty() || chunkSize <= 0 || baseUri == null) {
            return false;
        }
        // Check if property groups are valid
        Set<String> propertyNameSet = new HashSet<>();
        for (PropertyGroup pg : propertyGroups.getPropertyGroupList()) {
            // Check if property group is not null and not empty
            if (pg == null || !pg.isValidated()) {
                return false;
            }
            for (Property p : pg.getPropertyList()) {
                if (propertyNameSet.contains(p.getName())) {
                    return false;
                }
                propertyNameSet.add(p.getName());
            }
        }

        return true;
    }
}
