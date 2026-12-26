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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.nio.file.Path;
import java.util.Map;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.json.JsonPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Test;

/**
 * Validates the JSON copy of {@code testing/ldbc_sample}, read through the JSON reader. That copy
 * was written by an older Spark that padded the last offset chunk of each adjacency list to the
 * chunk size plus one rows (#1040); those two chunks are the only issues the validator may report.
 */
public class DatasetValidatorJsonTest {
    private static final Path FIXTURE =
            Path.of("..", "..", "testing", "ldbc_sample", "json").toAbsolutePath().normalize();

    @Test
    public void acceptsTheJsonCopyOfTheCanonicalDataset() {
        LocalStorage storage = new LocalStorage();

        ValidationReport report =
                new DatasetValidator(
                                storage, Map.of(FileType.JSON, new JsonPhysicalReader(storage)))
                        .validate(
                                FIXTURE.resolve("LdbcSample.graph.yml").toUri(),
                                new LocalFileSystemStringGraphInfoLoader());

        assertTrue(report.toString(), report.isValid());
        assertEquals(report.toString(), 2, report.issues().size());
        for (ValidationIssue issue : report.issues()) {
            assertEquals(
                    report.toString(), ValidationIssue.Kind.LEGACY_PADDED_OFFSETS, issue.kind());
            assertTrue(report.toString(), issue.location().getPath().endsWith("/offset/chunk9"));
        }
        assertTrue(report.toString(), report.filesChecked() >= 72);
        assertTrue(report.toString(), report.rowsChecked() > 6626);
    }
}
