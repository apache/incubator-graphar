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
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

/** Immutable outcome of validating one GraphAr dataset. */
public final class ValidationReport {
    private final List<ValidationIssue> issues;
    private final long filesChecked;
    private final long rowsChecked;

    ValidationReport(List<ValidationIssue> issues, long filesChecked, long rowsChecked) {
        this.issues = List.copyOf(issues);
        this.filesChecked = filesChecked;
        this.rowsChecked = rowsChecked;
    }

    /**
     * Tells whether the dataset is free of defects. Warnings about an older layout, see {@link
     * ValidationIssue.Kind#isWarning()}, do not make a dataset invalid.
     *
     * @return {@code true} when the report holds no issue other than warnings
     */
    public boolean isValid() {
        return issues.stream().allMatch(issue -> issue.kind().isWarning());
    }

    /**
     * Returns every finding in discovery order.
     *
     * @return the immutable list of issues
     */
    public List<ValidationIssue> issues() {
        return issues;
    }

    /**
     * Returns the findings of one kind.
     *
     * @param kind the violated rule
     * @return the issues of that kind in discovery order
     */
    public List<ValidationIssue> issues(ValidationIssue.Kind kind) {
        return issues.stream().filter(issue -> issue.kind() == kind).collect(Collectors.toList());
    }

    /**
     * Returns how many files were read completely.
     *
     * @return the number of control and data files that were read without failure
     */
    public long filesChecked() {
        return filesChecked;
    }

    /**
     * Returns how many data rows were scanned.
     *
     * @return the number of rows of all data chunks that were read without failure
     */
    public long rowsChecked() {
        return rowsChecked;
    }

    @Override
    public String toString() {
        return "ValidationReport{issues=" + issues + "}";
    }

    static final class Collector {
        private final List<ValidationIssue> issues = new ArrayList<>();
        private final Set<String> reported = new HashSet<>();
        private long filesChecked;
        private long rowsChecked;

        void add(ValidationIssue.Kind kind, URI location, String message) {
            if (reported.add(kind + " " + location)) {
                issues.add(new ValidationIssue(kind, location, message));
            }
        }

        void fileChecked() {
            filesChecked++;
        }

        void rowsChecked(long count) {
            rowsChecked = Math.addExact(rowsChecked, count);
        }

        ValidationReport build() {
            return new ValidationReport(issues, filesChecked, rowsChecked);
        }
    }
}
