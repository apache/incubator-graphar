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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.csv.CsvPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Changes single offsets in a copy of the CSV dataset {@code testing/ldbc_sample/csv}. Each changed
 * chunk still starts at zero, never decreases and ends at the edge count, so only a comparison with
 * the adjacency rows can find the damage.
 */
public class DatasetValidatorOffsetsTest {
    private static final Path FIXTURE =
            Path.of("..", "..", "testing", "ldbc_sample", "csv").toAbsolutePath().normalize();
    private static final String BY_SOURCE = "edge/person_knows_person/ordered_by_source/";
    private static final String BY_DEST = "edge/person_knows_person/ordered_by_dest/";
    private static final long EDGE_CHUNK_SIZE = 1024;

    private Path copy;

    @Before
    public void copyFixture() throws IOException {
        copy = Files.createTempDirectory("graphar-validator-offsets-");
        try (Stream<Path> files = Files.walk(FIXTURE)) {
            for (Path file : files.filter(Files::isRegularFile).collect(Collectors.toList())) {
                Path target = copy.resolve(FIXTURE.relativize(file).toString());
                Files.createDirectories(target.getParent());
                Files.copy(file, target);
            }
        }
    }

    @After
    public void deleteCopy() throws IOException {
        try (Stream<Path> files = Files.walk(copy)) {
            for (Path file : files.sorted(Comparator.reverseOrder()).collect(Collectors.toList())) {
                Files.delete(file);
            }
        }
    }

    @Test
    public void reportsAnOffsetThatGivesAnEdgeToTheNextVertex() throws IOException {
        String chunk = BY_SOURCE + "offset/chunk0";
        assertEquals(List.of(0L, 3L, 8L), readOffsets(chunk).subList(0, 3));
        moveBoundaryBack(chunk, 1);

        ValidationIssue issue = onlyIssue();

        assertEquals(ValidationIssue.Kind.OFFSET_ADJACENCY_MISMATCH, issue.kind());
        assertFalse(issue.kind().isWarning());
        assertEquals(uri(chunk), issue.location());
        assertTrue(issue.message(), issue.message().contains("vertex 0 the rows [0, 2)"));
        assertTrue(issue.message(), issue.message().contains("row 2 "));
    }

    @Test
    public void reportsAWrongOffsetWhoseRowIsInTheSecondEdgeChunk() throws IOException {
        assertReportsMovedBoundary(BY_SOURCE, EDGE_CHUNK_SIZE);
    }

    @Test
    public void reportsAWrongOffsetOfTheDestinationLayout() throws IOException {
        assertReportsMovedBoundary(BY_DEST, 0);
    }

    private void assertReportsMovedBoundary(String layout, long afterRow) throws IOException {
        String chunk = null;
        int boundary = -1;
        for (int part = 0; part < 10 && boundary < 0; part++) {
            chunk = layout + "offset/chunk" + part;
            boundary = firstBoundaryAfter(afterRow, readOffsets(chunk));
        }
        assertTrue(layout + " has no boundary after row " + afterRow, boundary > 0);
        moveBoundaryBack(chunk, boundary);

        ValidationIssue issue = onlyIssue();

        assertEquals(ValidationIssue.Kind.OFFSET_ADJACENCY_MISMATCH, issue.kind());
        assertEquals(uri(chunk), issue.location());
    }

    @Test
    public void doesNotCompareOffsetsThatAreAlreadyReported() throws IOException {
        String chunk = BY_SOURCE + "offset/chunk0";
        List<Long> offsets = readOffsets(chunk);
        offsets.set(1, offsets.get(2) + 1);
        writeOffsets(chunk, offsets);

        ValidationIssue issue = onlyIssue();

        assertEquals(ValidationIssue.Kind.OFFSET_NOT_MONOTONIC, issue.kind());
    }

    @Test
    public void aMissingEdgeChunkDoesNotShiftTheRowsOfTheNextOne() throws IOException {
        Path parts = copy.resolve(BY_SOURCE + "adj_list");
        String missing = null;
        for (int part = 0; part < 10 && missing == null; part++) {
            if (Files.exists(parts.resolve("part" + part + "/chunk1"))) {
                missing = BY_SOURCE + "adj_list/part" + part + "/chunk0";
            }
        }
        Files.delete(copy.resolve(missing));

        ValidationIssue issue = onlyIssue();

        assertEquals(ValidationIssue.Kind.MISSING_FILE, issue.kind());
        assertEquals(uri(missing), issue.location());
    }

    private static int firstBoundaryAfter(long row, List<Long> offsets) {
        for (int index = 1; index < offsets.size() - 1; index++) {
            if (offsets.get(index) > row + 1 && offsets.get(index) > offsets.get(index - 1)) {
                return index;
            }
        }
        return -1;
    }

    private void moveBoundaryBack(String chunk, int index) throws IOException {
        List<Long> offsets = readOffsets(chunk);
        offsets.set(index, offsets.get(index) - 1);
        writeOffsets(chunk, offsets);
    }

    private List<Long> readOffsets(String chunk) throws IOException {
        List<String> lines = Files.readAllLines(copy.resolve(chunk));
        assertEquals("_graphArOffset", lines.get(0));
        return lines.stream()
                .skip(1)
                .map(Long::valueOf)
                .collect(Collectors.toCollection(ArrayList::new));
    }

    private void writeOffsets(String chunk, List<Long> offsets) throws IOException {
        List<String> lines = new ArrayList<>(List.of("_graphArOffset"));
        offsets.forEach(offset -> lines.add(offset.toString()));
        Files.write(copy.resolve(chunk), lines);
    }

    private ValidationIssue onlyIssue() {
        ValidationReport report = validate();
        assertFalse(report.isValid());
        assertEquals(report.toString(), 1, report.issues().size());
        return report.issues().get(0);
    }

    private ValidationReport validate() {
        LocalStorage storage = new LocalStorage();
        return new DatasetValidator(storage, Map.of(FileType.CSV, new CsvPhysicalReader(storage)))
                .validate(uri("ldbc_sample.graph.yml"), new LocalFileSystemStringGraphInfoLoader());
    }

    private URI uri(String path) {
        return copy.resolve(path).toUri();
    }
}
