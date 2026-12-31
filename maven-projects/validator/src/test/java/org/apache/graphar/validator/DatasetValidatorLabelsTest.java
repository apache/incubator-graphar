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

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Checks the label chunks of the {@code organisation} vertices in {@code testing/ldbc/parquet},
 * which the C++ implementation wrote: 7955 vertices in two chunks of 4096.
 */
public class DatasetValidatorLabelsTest {
    private static final Path FIXTURE = Path.of("..", "..", "testing", "ldbc", "parquet");
    private static final String LABELS = "vertex/organisation/labels/";
    private static final String VERTEX_YAML = "organisation.vertex.yml";

    private Path copy;

    @Before
    public void copyOrganisations() throws IOException {
        copy = Files.createTempDirectory("graphar-validator-labels");
        Path vertices = FIXTURE.resolve("vertex/organisation");
        try (Stream<Path> files = Files.walk(vertices)) {
            for (Path source : files.collect(Collectors.toList())) {
                Path target = copy.resolve(FIXTURE.relativize(source).toString());
                if (Files.isDirectory(source)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(source, target);
                }
            }
        }
        Files.copy(FIXTURE.resolve(VERTEX_YAML), copy.resolve(VERTEX_YAML));
        Files.writeString(
                copy.resolve("graph.yml"),
                "name: organisations\nvertices:\n  - " + VERTEX_YAML + "\nversion: gar/v1\n");
    }

    @After
    public void deleteCopy() throws IOException {
        try (Stream<Path> files = Files.walk(copy)) {
            for (Path path : files.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
                Files.delete(path);
            }
        }
    }

    @Test
    public void acceptsTheCanonicalLabels() {
        ValidationReport report = validate();

        assertEquals(report.toString(), 0, report.issues().size());
        assertEquals(2 * 7955, report.rowsChecked());
    }

    @Test
    public void reportsMissingLabelChunk() throws IOException {
        Files.delete(copy.resolve(LABELS + "chunk1"));

        assertOnlyIssue(ValidationIssue.Kind.MISSING_FILE, "chunk1");
    }

    @Test
    public void reportsLabelChunkBeyondTheDeclaredCount() throws IOException {
        Files.copy(copy.resolve(LABELS + "chunk1"), copy.resolve(LABELS + "chunk2"));

        assertOnlyIssue(ValidationIssue.Kind.EXTRA_CHUNK, "chunk2");
    }

    @Test
    public void reportsLabelChunkWithTheWrongRowCount() throws IOException {
        Files.copy(
                copy.resolve(LABELS + "chunk1"),
                copy.resolve(LABELS + "chunk0"),
                StandardCopyOption.REPLACE_EXISTING);

        assertOnlyIssue(ValidationIssue.Kind.ROW_COUNT_MISMATCH, "chunk0");
    }

    /** The C++ reader finds a label by its position, so the order of the columns matters. */
    @Test
    public void reportsLabelsInAnotherOrderThanTheMetadata() throws IOException {
        String yaml = Files.readString(copy.resolve(VERTEX_YAML));
        String swapped =
                yaml.replace("  - university\n  - company\n", "  - company\n  - university\n");
        assertTrue(!swapped.equals(yaml));
        Files.writeString(copy.resolve(VERTEX_YAML), swapped);

        ValidationReport report = validate();

        assertEquals(
                report.toString(),
                List.of(uri("chunk0"), uri("chunk1")),
                report.issues(ValidationIssue.Kind.SCHEMA_MISMATCH).stream()
                        .map(ValidationIssue::location)
                        .collect(Collectors.toList()));
        assertEquals(report.toString(), 2, report.issues().size());
    }

    private void assertOnlyIssue(ValidationIssue.Kind kind, String chunk) {
        ValidationReport report = validate();

        assertEquals(report.toString(), 1, report.issues().size());
        assertEquals(kind, report.issues().get(0).kind());
        assertEquals(uri(chunk), report.issues().get(0).location());
    }

    private URI uri(String chunk) {
        return copy.resolve(LABELS + chunk).toUri();
    }

    private ValidationReport validate() {
        LocalStorage storage = new LocalStorage();
        return new DatasetValidator(storage, new ParquetPhysicalReader(storage))
                .validate(
                        copy.resolve("graph.yml").toUri(),
                        new LocalFileSystemStringGraphInfoLoader());
    }
}
