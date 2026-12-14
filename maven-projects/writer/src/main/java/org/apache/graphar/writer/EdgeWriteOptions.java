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

import java.nio.file.Path;
import java.util.Optional;

/** Bounded-memory tuning for {@link GraphWriter#writeEdges}. */
public final class EdgeWriteOptions {
    private static final int DEFAULT_MAX_RECORDS_IN_MEMORY = 65_536;

    private final int maxRecordsInMemory;
    private final Path workDirectory;

    /**
     * Creates an option set that spills in the system temporary directory.
     *
     * @param maxRecordsInMemory the maximum number of edge records held by one sorted run
     * @throws IllegalArgumentException if {@code maxRecordsInMemory} is not positive
     */
    public EdgeWriteOptions(int maxRecordsInMemory) {
        this(maxRecordsInMemory, null);
    }

    private EdgeWriteOptions(int maxRecordsInMemory, Path workDirectory) {
        if (maxRecordsInMemory <= 0) {
            throw new IllegalArgumentException("Maximum records in memory must be positive.");
        }
        this.maxRecordsInMemory = maxRecordsInMemory;
        this.workDirectory = workDirectory;
    }

    /**
     * Returns the production defaults, which bound each sorted run to 65,536 records.
     *
     * @return the default options
     */
    public static EdgeWriteOptions defaults() {
        return new EdgeWriteOptions(DEFAULT_MAX_RECORDS_IN_MEMORY);
    }

    /**
     * Returns options that create the temporary spill directory inside {@code directory}. The spill
     * directory is deleted when the write ends; {@code directory} itself is left in place.
     *
     * @param directory an existing local directory with room for the spilled edges
     * @return a copy of these options that spills under {@code directory}
     */
    public EdgeWriteOptions withWorkDirectory(Path directory) {
        if (directory == null) {
            throw new NullPointerException("Work directory cannot be null.");
        }
        return new EdgeWriteOptions(maxRecordsInMemory, directory);
    }

    /**
     * Returns the maximum number of edge records buffered while creating one sorted run.
     *
     * @return the record bound of a sorted run
     */
    public int maxRecordsInMemory() {
        return maxRecordsInMemory;
    }

    /**
     * Returns the directory under which the temporary spill directory is created.
     *
     * @return the configured directory, or empty for the system temporary directory
     */
    public Optional<Path> workDirectory() {
        return Optional.ofNullable(workDirectory);
    }
}
