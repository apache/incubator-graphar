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
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.storage.InputFile;
import org.apache.graphar.storage.OutputFile;
import org.apache.graphar.storage.Storage;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Validates the canonical {@code testing/ldbc_sample/parquet} dataset, then validates one corrupted
 * temporary copy of it per violated rule. Every copy is deleted after its test.
 */
public class DatasetValidatorTest {
    private static final Path FIXTURE =
            Path.of("..", "..", "testing", "ldbc_sample", "parquet").toAbsolutePath().normalize();
    private static final Path MOVIE_GRAPH =
            Path.of("..", "..", "testing", "neo4j", "MovieGraph.graph.yml")
                    .toAbsolutePath()
                    .normalize();
    private static final String ORDERED_SOURCE = "edge/person_knows_person/ordered_by_source/";
    private static final String UNORDERED_SOURCE = "edge/person_knows_person/unordered_by_source/";

    private final LocalStorage storage = new LocalStorage();
    private final PhysicalReader reader = new ParquetPhysicalReader(storage);
    private Path copy;

    @Before
    public void copyFixture() throws IOException {
        copy = Files.createTempDirectory("graphar-validator");
        try (Stream<Path> files = Files.walk(FIXTURE)) {
            for (Path source : files.collect(Collectors.toList())) {
                Path target = copy.resolve(FIXTURE.relativize(source).toString());
                if (Files.isDirectory(source)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(source, target);
                }
            }
        }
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
    public void acceptsTheCanonicalDataset() {
        ValidationReport report = validate();

        assertTrue(report.toString(), report.isValid());
        assertTrue(report.filesChecked() > 100);
        assertTrue(report.rowsChecked() > 6626);
    }

    @Test
    public void reportsMetadataThatCannotBeLoaded() {
        URI missing = copy.resolve("absent.graph.yml").toUri();

        ValidationReport report =
                new DatasetValidator(storage, reader)
                        .validate(missing, new LocalFileSystemStringGraphInfoLoader());

        assertKinds(report, ValidationIssue.Kind.METADATA_UNREADABLE);
        assertEquals(missing, report.issues().get(0).location());
    }

    @Test
    public void reportsDeclaredFileTypeThatIsNotReadable() {
        ValidationReport report =
                new DatasetValidator(storage, reader, Set.of(FileType.CSV))
                        .validate(graphYaml(), new LocalFileSystemStringGraphInfoLoader());

        assertTrue(has(report, ValidationIssue.Kind.UNSUPPORTED_FILE_TYPE));
        assertEquals(0, report.rowsChecked());
    }

    @Test
    public void reportsMissingChunk() throws IOException {
        Files.delete(copy.resolve("vertex/person/id/chunk3"));

        ValidationReport report = validate();

        assertKinds(report, ValidationIssue.Kind.MISSING_FILE);
        assertLocation(report, "vertex/person/id/chunk3");
    }

    @Test
    public void reportsChunkBeyondTheDeclaredCount() throws IOException {
        Files.copy(
                copy.resolve("vertex/person/id/chunk0"), copy.resolve("vertex/person/id/chunk10"));

        ValidationReport report = validate();

        assertKinds(report, ValidationIssue.Kind.EXTRA_CHUNK);
        assertLocation(report, "vertex/person/id/chunk10");
    }

    @Test
    public void reportsControlFileThatIsNotOneInt64() throws IOException {
        Files.write(copy.resolve("vertex/person/vertex_count"), new byte[] {1, 2, 3});

        assertTrue(has(validate(), ValidationIssue.Kind.CONTROL_FILE_INVALID));
    }

    @Test
    public void reportsNegativeControlValue() throws IOException {
        write(copy.resolve("vertex/person/vertex_count"), -1);

        assertTrue(has(validate(), ValidationIssue.Kind.CONTROL_FILE_INVALID));
    }

    @Test
    public void reportsLayoutVertexCountThatDisagreesWithItsVertexType() throws IOException {
        write(copy.resolve(ORDERED_SOURCE + "vertex_count"), 903 + 1);

        ValidationReport report = validate();

        assertTrue(has(report, ValidationIssue.Kind.VERTEX_COUNT_MISMATCH));
        assertLocation(report, ORDERED_SOURCE + "vertex_count");
    }

    @Test
    public void reportsChunkThatIsNotParquet() throws IOException {
        Files.write(copy.resolve("vertex/person/id/chunk1"), new byte[] {1, 2, 3, 4});

        ValidationReport report = validate();

        assertTrue(has(report, ValidationIssue.Kind.UNREADABLE_CHUNK));
        assertLocation(report, "vertex/person/id/chunk1");
    }

    @Test
    public void reportsChunkWithTheColumnsOfAnotherGroup() throws IOException {
        Files.copy(
                copy.resolve("vertex/person/id/chunk0"),
                copy.resolve("vertex/person/firstName_lastName_gender/chunk0"),
                StandardCopyOption.REPLACE_EXISTING);

        ValidationReport report = validate();

        assertTrue(has(report, ValidationIssue.Kind.SCHEMA_MISMATCH));
        assertLocation(report, "vertex/person/firstName_lastName_gender/chunk0");
    }

    @Test
    public void reportsChunkWithTheWrongRowCountAndVertexIndexes() throws IOException {
        Files.copy(
                copy.resolve("vertex/person/id/chunk9"),
                copy.resolve("vertex/person/id/chunk1"),
                StandardCopyOption.REPLACE_EXISTING);

        ValidationReport report = validate();

        assertTrue(has(report, ValidationIssue.Kind.ROW_COUNT_MISMATCH));
        assertTrue(has(report, ValidationIssue.Kind.VERTEX_INDEX_MISMATCH));
    }

    @Test
    public void reportsOffsetsThatDisagreeWithTheEdgeCount() throws IOException {
        write(copy.resolve(ORDERED_SOURCE + "edge_count0"), 1);

        ValidationReport report = validate();

        assertTrue(has(report, ValidationIssue.Kind.OFFSET_EDGE_COUNT_MISMATCH));
        assertLocation(report, ORDERED_SOURCE + "offset/chunk0");
    }

    @Test
    public void reportsOffsetChunkWithTheWrongRowCount() throws IOException {
        Files.copy(
                copy.resolve(ORDERED_SOURCE + "offset/chunk9"),
                copy.resolve(ORDERED_SOURCE + "offset/chunk0"),
                StandardCopyOption.REPLACE_EXISTING);

        ValidationReport report = validate();

        assertTrue(has(report, ValidationIssue.Kind.ROW_COUNT_MISMATCH));
        assertLocation(report, ORDERED_SOURCE + "offset/chunk0");
    }

    @Test
    public void warnsAboutOffsetsWrittenByTheSparkLibrary() {
        ValidationReport report =
                new DatasetValidator(storage, reader)
                        .validate(MOVIE_GRAPH.toUri(), new LocalFileSystemStringGraphInfoLoader());

        assertTrue(report.toString(), report.isValid());
        assertTrue(has(report, ValidationIssue.Kind.LEGACY_INT32_OFFSETS));
        assertTrue(has(report, ValidationIssue.Kind.LEGACY_PADDED_OFFSETS));
        assertTrue(report.issues().stream().allMatch(issue -> issue.kind().isWarning()));
        for (ValidationIssue issue : report.issues()) {
            assertTrue(issue.toString(), issue.location().getPath().contains("/offset/chunk"));
        }
    }

    @Test
    public void reportsLongOffsetChunkThatAssignsEdgesToMissingVertices() throws IOException {
        Files.copy(
                copy.resolve(ORDERED_SOURCE + "offset/chunk0"),
                copy.resolve(ORDERED_SOURCE + "offset/chunk9"),
                StandardCopyOption.REPLACE_EXISTING);

        ValidationReport report = validate();

        assertFalse(report.isValid());
        assertTrue(has(report, ValidationIssue.Kind.ROW_COUNT_MISMATCH));
        assertFalse(has(report, ValidationIssue.Kind.LEGACY_PADDED_OFFSETS));
        assertLocation(report, ORDERED_SOURCE + "offset/chunk9");
    }

    @Test
    public void reportsOffsetFileOfAnUnorderedLayout() throws IOException {
        Files.createDirectories(copy.resolve(UNORDERED_SOURCE + "offset"));
        Files.copy(
                copy.resolve(ORDERED_SOURCE + "offset/chunk0"),
                copy.resolve(UNORDERED_SOURCE + "offset/chunk0"));

        ValidationReport report = validate();

        assertKinds(report, ValidationIssue.Kind.UNEXPECTED_OFFSET_FILE);
        assertLocation(report, UNORDERED_SOURCE + "offset/chunk0");
    }

    @Test
    public void reportsVerticesOutsideTheDeclaredCount() throws IOException {
        write(copy.resolve("vertex/person/vertex_count"), 50);

        assertTrue(has(validate(), ValidationIssue.Kind.VERTEX_ID_OUT_OF_RANGE));
    }

    @Test
    public void reportsRowsStoredInTheWrongPartition() throws IOException {
        Files.copy(
                copy.resolve(ORDERED_SOURCE + "adj_list/part1/chunk0"),
                copy.resolve(ORDERED_SOURCE + "adj_list/part0/chunk0"),
                StandardCopyOption.REPLACE_EXISTING);

        ValidationReport report = validate();

        assertTrue(has(report, ValidationIssue.Kind.ADJACENCY_MISPLACED));
        assertLocation(report, ORDERED_SOURCE + "adj_list/part0/chunk0");
    }

    @Test
    public void reportsOrderedLayoutThatIsNotSorted() throws IOException {
        Files.copy(
                copy.resolve("edge/person_knows_person/ordered_by_dest/adj_list/part0/chunk0"),
                copy.resolve(ORDERED_SOURCE + "adj_list/part0/chunk0"),
                StandardCopyOption.REPLACE_EXISTING);

        ValidationReport report = validate();

        assertTrue(report.toString(), has(report, ValidationIssue.Kind.ADJACENCY_NOT_ORDERED));
    }

    @Test
    public void reportsStorageThatCannotAnswerExists() {
        Storage failing =
                new Storage() {
                    @Override
                    public InputFile inputFile(URI uri) {
                        return storage.inputFile(uri);
                    }

                    @Override
                    public OutputFile outputFile(URI uri) {
                        return storage.outputFile(uri);
                    }

                    @Override
                    public boolean exists(URI uri) throws IOException {
                        if (uri.getPath().endsWith("vertex/person/id/chunk2")) {
                            throw new IOException("denied");
                        }
                        return storage.exists(uri);
                    }
                };

        ValidationReport report =
                new DatasetValidator(failing, reader)
                        .validate(graphYaml(), new LocalFileSystemStringGraphInfoLoader());

        assertTrue(has(report, ValidationIssue.Kind.STORAGE_FAILURE));
        assertLocation(report, "vertex/person/id/chunk2");
    }

    private ValidationReport validate() {
        return new DatasetValidator(storage, reader)
                .validate(graphYaml(), new LocalFileSystemStringGraphInfoLoader());
    }

    private URI graphYaml() {
        return copy.resolve("ldbc_sample.graph.yml").toUri();
    }

    private static void write(Path path, long value) throws IOException {
        Files.write(
                path,
                ByteBuffer.allocate(Long.BYTES)
                        .order(ByteOrder.LITTLE_ENDIAN)
                        .putLong(value)
                        .array());
    }

    private static boolean has(ValidationReport report, ValidationIssue.Kind kind) {
        return !report.issues(kind).isEmpty();
    }

    private static void assertKinds(ValidationReport report, ValidationIssue.Kind kind) {
        assertFalse(report.toString(), report.isValid());
        List<ValidationIssue.Kind> kinds =
                report.issues().stream()
                        .map(ValidationIssue::kind)
                        .distinct()
                        .collect(Collectors.toList());
        assertEquals(report.toString(), List.of(kind), kinds);
    }

    private void assertLocation(ValidationReport report, String relativePath) {
        URI expected = copy.resolve(relativePath).toUri();
        assertTrue(
                report.toString(),
                report.issues().stream().anyMatch(issue -> issue.location().equals(expected)));
    }
}
