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

/** Degree statistics of a range of vertices, computed from offset chunks only. */
public final class DegreeStats {
    private final long vertexCount;
    private final long edgeCount;
    private final long verticesWithEdges;
    private final long max;

    DegreeStats(long vertexCount, long edgeCount, long verticesWithEdges, long max) {
        this.vertexCount = vertexCount;
        this.edgeCount = edgeCount;
        this.verticesWithEdges = verticesWithEdges;
        this.max = max;
    }

    /**
     * Returns the number of vertices in the range.
     *
     * @return the vertex count
     */
    public long vertexCount() {
        return vertexCount;
    }

    /**
     * Returns the number of edges of these vertices.
     *
     * @return the sum of the degrees
     */
    public long edgeCount() {
        return edgeCount;
    }

    /**
     * Returns the number of vertices with at least one edge.
     *
     * @return the count of degrees above 0
     */
    public long verticesWithEdges() {
        return verticesWithEdges;
    }

    /**
     * Returns the largest degree.
     *
     * @return the largest degree, 0 for an empty range
     */
    public long maxDegree() {
        return max;
    }

    /**
     * Returns the average degree over all vertices of the range, also those without edges.
     *
     * @return the average degree, 0 for an empty range
     */
    public double average() {
        return vertexCount == 0 ? 0 : (double) edgeCount / vertexCount;
    }
}
