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

package org.apache.graphar.validator;

import java.net.URI;
import java.util.Objects;

/** One located finding of a dataset validation run. */
public final class ValidationIssue {
    /** The rule a finding violates. */
    public enum Kind {
        /** The graph YAML or one of its referenced metadata files could not be loaded. */
        METADATA_UNREADABLE,
        /** Storage could not be asked whether a file exists. */
        STORAGE_FAILURE,
        /** A file that the metadata addresses does not exist on storage. */
        MISSING_FILE,
        /** A file exists beyond the number of chunks the declared counts imply. */
        EXTRA_CHUNK,
        /** A control file is not exactly one non-negative little-endian INT64. */
        CONTROL_FILE_INVALID,
        /** Two control files that must agree on a vertex count do not. */
        VERTEX_COUNT_MISMATCH,
        /** The metadata declares a file type the validator was not configured to read. */
        UNSUPPORTED_FILE_TYPE,
        /** The metadata declares a property type that has no physical column mapping. */
        UNSUPPORTED_PROPERTY_TYPE,
        /** A chunk exists but the physical reader failed to read it completely. */
        UNREADABLE_CHUNK,
        /** The physical columns of a chunk differ from the columns the metadata implies. */
        SCHEMA_MISMATCH,
        /** A chunk holds a different number of rows than its control file implies. */
        ROW_COUNT_MISMATCH,
        /** A vertex chunk numbers its rows differently from their global vertex index. */
        VERTEX_INDEX_MISMATCH,
        /** An offset chunk starts above zero or decreases. */
        OFFSET_NOT_MONOTONIC,
        /** The last offset of an offset chunk differs from the edge count of its partition. */
        OFFSET_EDGE_COUNT_MISMATCH,
        /** The offsets of a vertex do not span the adjacency rows that hold its edges. */
        OFFSET_ADJACENCY_MISMATCH,
        /** A warning: offsets are stored as INT32, as older versions of the Spark library do. */
        LEGACY_INT32_OFFSETS,
        /** A warning: the last offset chunk is padded to the vertex chunk size plus one. */
        LEGACY_PADDED_OFFSETS,
        /** An unordered adjacency list publishes an offset chunk. */
        UNEXPECTED_OFFSET_FILE,
        /** An adjacency row references a vertex outside the declared vertex count. */
        VERTEX_ID_OUT_OF_RANGE,
        /** An adjacency row is stored in a partition its aligned vertex does not belong to. */
        ADJACENCY_MISPLACED,
        /** An ordered adjacency list is not sorted by its aligned endpoint. */
        ADJACENCY_NOT_ORDERED;

        /**
         * Tells whether the finding describes an older layout that readers still have to accept.
         *
         * @return {@code true} for a warning, {@code false} for a defect of the dataset
         */
        public boolean isWarning() {
            return this == LEGACY_INT32_OFFSETS || this == LEGACY_PADDED_OFFSETS;
        }
    }

    private final Kind kind;
    private final URI location;
    private final String message;

    ValidationIssue(Kind kind, URI location, String message) {
        this.kind = Objects.requireNonNull(kind, "Kind cannot be null.");
        this.location = Objects.requireNonNull(location, "Location cannot be null.");
        this.message = Objects.requireNonNull(message, "Message cannot be null.");
    }

    /**
     * Returns the violated rule.
     *
     * @return the kind of this finding
     */
    public Kind kind() {
        return kind;
    }

    /**
     * Returns the file that exhibits the violation.
     *
     * @return the absolute URI of the offending file
     */
    public URI location() {
        return location;
    }

    /**
     * Returns a human-readable explanation.
     *
     * @return the message
     */
    public String message() {
        return message;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof ValidationIssue)) {
            return false;
        }
        ValidationIssue that = (ValidationIssue) other;
        return kind == that.kind && location.equals(that.location) && message.equals(that.message);
    }

    @Override
    public int hashCode() {
        return Objects.hash(kind, location, message);
    }

    @Override
    public String toString() {
        return kind + " " + location + ": " + message;
    }
}
