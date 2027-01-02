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

import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.LongFunction;
import org.apache.graphar.core.ChunkMath;
import org.apache.graphar.core.ControlFileCodec;
import org.apache.graphar.info.EdgeInfo;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.Property;
import org.apache.graphar.info.PropertyGroup;
import org.apache.graphar.info.VertexInfo;
import org.apache.graphar.info.loader.GraphInfoLoader;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.info.type.Cardinality;
import org.apache.graphar.info.type.DataType;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.PhysicalReader;
import org.apache.graphar.io.ReadRequest;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.Schema;
import org.apache.graphar.storage.InputFile;
import org.apache.graphar.storage.SeekableInput;
import org.apache.graphar.storage.Storage;

/**
 * Checks a GraphAr dataset on storage against its own metadata.
 *
 * <p>Every file the metadata addresses is looked up, every control file is decoded, and every data
 * chunk is streamed once through the {@link PhysicalReader}. The validator never throws for a
 * defective dataset: each violation becomes a located {@link ValidationIssue} in the returned
 * {@link ValidationReport}.
 */
public final class DatasetValidator {
    private static final String VERTEX_INDEX_COLUMN = "_graphArVertexIndex";
    private static final String OFFSET_COLUMN = "_graphArOffset";
    private static final String SOURCE_COLUMN = "_graphArSrcIndex";
    private static final String DESTINATION_COLUMN = "_graphArDstIndex";
    private static final String MISSING = "Metadata-addressable GraphAr file is missing.";

    private final Storage storage;
    private final Map<FileType, PhysicalReader> readers;

    /**
     * Creates a validator that reads Parquet files.
     *
     * @param storage the storage that holds the dataset
     * @param physicalReader the reader that decodes the data chunks
     */
    public DatasetValidator(Storage storage, PhysicalReader physicalReader) {
        this(storage, physicalReader, Set.of(FileType.PARQUET));
    }

    /**
     * Creates a validator that decodes each file type with its own reader.
     *
     * @param storage the storage that holds the dataset
     * @param readers the reader for each file type; metadata that declares a type without a reader
     *     is reported instead of read
     */
    public DatasetValidator(Storage storage, Map<FileType, PhysicalReader> readers) {
        this.storage = Objects.requireNonNull(storage, "Storage cannot be null.");
        Objects.requireNonNull(readers, "Readers cannot be null.");
        EnumMap<FileType, PhysicalReader> copy = new EnumMap<>(FileType.class);
        readers.forEach(
                (type, reader) ->
                        copy.put(
                                Objects.requireNonNull(type, "A file type cannot be null."),
                                Objects.requireNonNull(
                                        reader, "The reader for " + type + " cannot be null.")));
        this.readers = Collections.unmodifiableMap(copy);
    }

    /**
     * Creates a validator for the given file types.
     *
     * @param storage the storage that holds the dataset
     * @param physicalReader the reader that decodes the data chunks
     * @param readableFileTypes the file types {@code physicalReader} can decode; metadata that
     *     declares any other type is reported instead of read
     */
    public DatasetValidator(
            Storage storage, PhysicalReader physicalReader, Set<FileType> readableFileTypes) {
        this(storage, sameReader(physicalReader, readableFileTypes));
    }

    private static Map<FileType, PhysicalReader> sameReader(
            PhysicalReader physicalReader, Set<FileType> readableFileTypes) {
        Objects.requireNonNull(physicalReader, "Physical reader cannot be null.");
        Objects.requireNonNull(readableFileTypes, "Readable file types cannot be null.");
        EnumMap<FileType, PhysicalReader> readers = new EnumMap<>(FileType.class);
        for (FileType type : readableFileTypes) {
            readers.put(type, physicalReader);
        }
        return readers;
    }

    /**
     * Loads the graph metadata and validates the dataset that sits next to it.
     *
     * @param graphYamlUri the absolute URI of the graph YAML; the dataset root is its directory
     * @param loader the loader that reads the metadata files
     * @return the report; metadata that cannot be loaded is reported as {@link
     *     ValidationIssue.Kind#METADATA_UNREADABLE}
     */
    public ValidationReport validate(URI graphYamlUri, GraphInfoLoader loader) {
        Objects.requireNonNull(graphYamlUri, "Graph YAML URI cannot be null.");
        Objects.requireNonNull(loader, "Loader cannot be null.");
        GraphInfo graphInfo;
        try {
            graphInfo = loader.loadGraphInfo(graphYamlUri);
        } catch (IOException | RuntimeException exception) {
            ValidationReport.Collector report = new ValidationReport.Collector();
            report.add(ValidationIssue.Kind.METADATA_UNREADABLE, graphYamlUri, describe(exception));
            return report.build();
        }
        return validate(graphInfo, graphYamlUri.resolve("."));
    }

    /**
     * Validates a dataset whose metadata is already loaded.
     *
     * @param graphInfo the metadata the dataset must satisfy
     * @param datasetRoot the absolute URI that the metadata paths are relative to
     * @return the report of all findings
     */
    public ValidationReport validate(GraphInfo graphInfo, URI datasetRoot) {
        Objects.requireNonNull(graphInfo, "Graph info cannot be null.");
        Objects.requireNonNull(datasetRoot, "Dataset root cannot be null.");
        ValidationReport.Collector report = new ValidationReport.Collector();
        URI root = directory(datasetRoot);
        Map<String, Long> vertexCounts = new HashMap<>();
        for (VertexInfo vertex : graphInfo.getVertexInfos()) {
            Long count = validateVertex(vertex, root, report);
            if (count != null) {
                vertexCounts.put(vertex.getType(), count);
            }
        }
        for (EdgeInfo edge : graphInfo.getEdgeInfos()) {
            validateEdge(edge, root, vertexCounts, report);
        }
        return report.build();
    }

    private Long validateVertex(VertexInfo vertex, URI root, ValidationReport.Collector report) {
        Long count = readControl(absolute(root, vertex.getVerticesNumFileUri()), report);
        for (PropertyGroup group : vertex.getPropertyGroups()) {
            URI groupUri = absolute(root, vertex.getPropertyGroupUri(group));
            Schema schema = propertySchema(group, groupUri, report);
            if (count == null
                    || schema == null
                    || !readable(group.getFileType(), groupUri, report)) {
                continue;
            }
            List<Field> fields = new ArrayList<>();
            fields.add(new Field(VERTEX_INDEX_COLUMN, ColumnType.of(ColumnType.Kind.INT64), false));
            fields.addAll(schema.fields());
            validateChunks(
                    count,
                    vertex.getChunkSize(),
                    index -> absolute(root, vertex.getPropertyGroupChunkUri(group, index)),
                    group.getFileType(),
                    new Schema(fields),
                    new VertexIndexCheck(vertex.getChunkSize(), report),
                    report);
        }
        if (count != null && !vertex.getLabels().isEmpty()) {
            validateLabels(vertex, count, root, report);
        }
        return count;
    }

    /** Checks the label chunks, which are Parquet files with one boolean column per label. */
    private void validateLabels(
            VertexInfo vertex, long count, URI root, ValidationReport.Collector report) {
        URI firstChunk = absolute(root, vertex.getLabelChunkUri(0));
        if (!readable(FileType.PARQUET, firstChunk, report)) {
            return;
        }
        List<Field> fields = new ArrayList<>();
        for (String label : vertex.getLabels()) {
            fields.add(new Field(label, ColumnType.of(ColumnType.Kind.BOOLEAN), true));
        }
        validateChunks(
                count,
                vertex.getChunkSize(),
                index -> absolute(root, vertex.getLabelChunkUri(index)),
                FileType.PARQUET,
                new Schema(fields),
                null,
                report);
    }

    private void validateEdge(
            EdgeInfo edge,
            URI root,
            Map<String, Long> vertexCounts,
            ValidationReport.Collector report) {
        for (AdjListType layout : edge.getAdjacentLists().keySet()) {
            boolean alignedBySource = layout.getAlignedBy().equals("src");
            long chunkSize = alignedBySource ? edge.getSrcChunkSize() : edge.getDstChunkSize();
            Long typeCount =
                    vertexCounts.get(alignedBySource ? edge.getSrcType() : edge.getDstType());
            URI vertexControl = absolute(root, edge.getVerticesNumFileUri(layout));
            Long layoutCount = readControl(vertexControl, report);
            if (typeCount != null && layoutCount != null && !typeCount.equals(layoutCount)) {
                report.add(
                        ValidationIssue.Kind.VERTEX_COUNT_MISMATCH,
                        vertexControl,
                        "Layout vertex_count "
                                + layoutCount
                                + " differs from the vertex_count "
                                + typeCount
                                + " of its aligned vertex type.");
            }
            Long alignedCount = layoutCount != null ? layoutCount : typeCount;
            if (alignedCount == null) {
                continue;
            }
            long partitions = ChunkMath.chunkCount(alignedCount, chunkSize);
            for (long part = 0; part < partitions; part++) {
                validatePartition(
                        edge,
                        layout,
                        part,
                        chunkSize,
                        alignedCount,
                        vertexCounts.get(edge.getSrcType()),
                        vertexCounts.get(edge.getDstType()),
                        root,
                        report);
            }
            probeExtra(
                    absolute(root, edge.getEdgesNumFileUri(layout, partitions)),
                    "edge_count" + partitions,
                    report);
        }
    }

    private void validatePartition(
            EdgeInfo edge,
            AdjListType layout,
            long part,
            long chunkSize,
            long alignedCount,
            Long sourceCount,
            Long destinationCount,
            URI root,
            ValidationReport.Collector report) {
        Long edgeCount = readControl(absolute(root, edge.getEdgesNumFileUri(layout, part)), report);
        if (edgeCount == null) {
            return;
        }
        URI adjacencyUri = absolute(root, edge.getAdjacentListUri(layout));
        FileType adjacencyType = edge.getAdjacentLists().get(layout).getFileType();
        boolean adjacencyReadable = readable(adjacencyType, adjacencyUri, report);
        if (adjacencyReadable) {
            URI offsetUri = absolute(root, edge.getOffsetChunkUri(layout, part));
            long[] offsets =
                    validateOffsets(
                            offsetUri,
                            adjacencyType,
                            layout,
                            Math.min(chunkSize, alignedCount - part * chunkSize),
                            chunkSize,
                            edgeCount,
                            report);
            validateChunks(
                    edgeCount,
                    edge.getChunkSize(),
                    index -> absolute(root, edge.getAdjacentListChunkUri(layout, part, index)),
                    adjacencyType,
                    new Schema(
                            List.of(
                                    new Field(
                                            SOURCE_COLUMN,
                                            ColumnType.of(ColumnType.Kind.INT64),
                                            false),
                                    new Field(
                                            DESTINATION_COLUMN,
                                            ColumnType.of(ColumnType.Kind.INT64),
                                            false))),
                    new TopologyCheck(
                            layout,
                            part,
                            chunkSize,
                            sourceCount,
                            destinationCount,
                            edge.getChunkSize(),
                            offsets,
                            offsetUri,
                            report),
                    report);
        }
        for (PropertyGroup group : edge.getPropertyGroups()) {
            URI groupUri = absolute(root, edge.getPropertyGroupUri(group, layout));
            Schema schema = propertySchema(group, groupUri, report);
            if (schema != null && readable(group.getFileType(), groupUri, report)) {
                validateChunks(
                        edgeCount,
                        edge.getChunkSize(),
                        index ->
                                absolute(
                                        root,
                                        edge.getPropertyGroupChunkUri(group, layout, part, index)),
                        group.getFileType(),
                        schema,
                        null,
                        report);
            }
        }
    }

    /**
     * Checks the offset chunk of one partition on its own.
     *
     * @return the offsets of the partition's vertices plus the end offset, to compare with the
     *     adjacency rows, or {@code null} if they do not rise from zero to the edge count
     */
    private long[] validateOffsets(
            URI uri,
            FileType fileType,
            AdjListType layout,
            long partitionVertices,
            long chunkSize,
            long edgeCount,
            ValidationReport.Collector report) {
        boolean present = exists(uri, report);
        if (!layout.isOrdered()) {
            if (present) {
                report.add(
                        ValidationIssue.Kind.UNEXPECTED_OFFSET_FILE,
                        uri,
                        "An unordered adjacency list must not publish offsets.");
            }
            return null;
        }
        if (!present) {
            report.add(ValidationIssue.Kind.MISSING_FILE, uri, MISSING);
            return null;
        }
        OffsetCheck check = new OffsetCheck(partitionVertices, edgeCount, report);
        long rows =
                scan(
                        uri,
                        fileType,
                        offsetSchema(ColumnType.Kind.INT64),
                        offsetSchema(ColumnType.Kind.INT32),
                        check,
                        report);
        if (rows == chunkSize + 1 && rows > partitionVertices + 1 && check.isPadded()) {
            report.add(
                    ValidationIssue.Kind.LEGACY_PADDED_OFFSETS,
                    uri,
                    "Offsets are padded to "
                            + rows
                            + " rows, writers should store the partition vertex count plus one: "
                            + (partitionVertices + 1));
        } else if (rows >= 0 && rows != partitionVertices + 1) {
            report.add(
                    ValidationIssue.Kind.ROW_COUNT_MISMATCH,
                    uri,
                    "Offsets hold "
                            + rows
                            + " rows, expected the partition vertex count plus one: "
                            + (partitionVertices + 1));
        }
        if (rows < 0) {
            return null;
        }
        check.finish(uri);
        return check.usableOffsets();
    }

    private void validateChunks(
            long totalRows,
            long chunkSize,
            LongFunction<URI> chunkUri,
            FileType fileType,
            Schema expected,
            RowCheck rowCheck,
            ValidationReport.Collector report) {
        long chunks = ChunkMath.chunkCount(totalRows, chunkSize);
        for (long chunk = 0; chunk < chunks; chunk++) {
            URI uri = chunkUri.apply(chunk);
            if (!exists(uri, report)) {
                report.add(ValidationIssue.Kind.MISSING_FILE, uri, MISSING);
                continue;
            }
            long expectedRows = Math.min(chunkSize, totalRows - chunk * chunkSize);
            if (rowCheck != null) {
                rowCheck.startChunk(chunk);
            }
            long rows = scan(uri, fileType, expected, rowCheck, report);
            if (rows >= 0 && rows != expectedRows) {
                report.add(
                        ValidationIssue.Kind.ROW_COUNT_MISMATCH,
                        uri,
                        "Chunk holds " + rows + " rows, expected " + expectedRows + ".");
            }
        }
        probeExtra(chunkUri.apply(chunks), "chunk" + chunks, report);
    }

    private void probeExtra(URI uri, String name, ValidationReport.Collector report) {
        if (exists(uri, report)) {
            report.add(
                    ValidationIssue.Kind.EXTRA_CHUNK,
                    uri,
                    name + " exists beyond the chunks the declared counts imply.");
        }
    }

    private static Schema offsetSchema(ColumnType.Kind kind) {
        return new Schema(List.of(new Field(OFFSET_COLUMN, ColumnType.of(kind), false)));
    }

    private long scan(
            URI uri,
            FileType fileType,
            Schema expected,
            RowCheck rowCheck,
            ValidationReport.Collector report) {
        return scan(uri, fileType, expected, null, rowCheck, report);
    }

    private long scan(
            URI uri,
            FileType fileType,
            Schema expected,
            Schema legacyOffsets,
            RowCheck rowCheck,
            ValidationReport.Collector report) {
        long rows = 0;
        try (BatchCursor cursor =
                readers.get(fileType)
                        .read(ReadRequest.builder(uri).expectedSchema(expected).build())
                        .cursor()) {
            boolean schemaMatches = true;
            boolean first = true;
            while (cursor.next()) {
                RecordBatch batch = cursor.batch();
                if (first && legacyOffsets != null && sameSchema(legacyOffsets, batch.schema())) {
                    report.add(
                            ValidationIssue.Kind.LEGACY_INT32_OFFSETS,
                            uri,
                            "Offsets are stored as INT32, writers should use INT64.");
                } else if (first && !sameSchema(expected, batch.schema())) {
                    schemaMatches = false;
                    report.add(
                            ValidationIssue.Kind.SCHEMA_MISMATCH,
                            uri,
                            "Physical columns "
                                    + describe(batch.schema())
                                    + " differ from the metadata columns "
                                    + describe(expected)
                                    + ".");
                }
                first = false;
                if (rowCheck != null && schemaMatches) {
                    for (int row = 0; row < batch.rowCount(); row++) {
                        rowCheck.check(batch, row, uri);
                    }
                }
                rows = Math.addExact(rows, batch.rowCount());
            }
        } catch (IOException | RuntimeException exception) {
            report.add(ValidationIssue.Kind.UNREADABLE_CHUNK, uri, describe(exception));
            return -1;
        }
        report.fileChecked();
        report.rowsChecked(rows);
        return rows;
    }

    private Long readControl(URI uri, ValidationReport.Collector report) {
        if (!exists(uri, report)) {
            report.add(ValidationIssue.Kind.MISSING_FILE, uri, MISSING);
            return null;
        }
        try {
            InputFile file = storage.inputFile(uri);
            ControlFileCodec.checkSize(file.size());
            byte[] bytes = new byte[ControlFileCodec.SIZE];
            try (SeekableInput input = file.open()) {
                input.readFully(ByteBuffer.wrap(bytes));
            }
            long value = ControlFileCodec.decode(bytes);
            report.fileChecked();
            return value;
        } catch (IOException | RuntimeException exception) {
            report.add(ValidationIssue.Kind.CONTROL_FILE_INVALID, uri, describe(exception));
            return null;
        }
    }

    private boolean exists(URI uri, ValidationReport.Collector report) {
        try {
            return storage.exists(uri);
        } catch (IOException | RuntimeException exception) {
            report.add(ValidationIssue.Kind.STORAGE_FAILURE, uri, describe(exception));
            return false;
        }
    }

    private boolean readable(FileType fileType, URI location, ValidationReport.Collector report) {
        if (readers.containsKey(fileType)) {
            return true;
        }
        report.add(
                ValidationIssue.Kind.UNSUPPORTED_FILE_TYPE,
                location,
                "File type " + fileType + " is not among the readable types " + readers.keySet());
        return false;
    }

    private static Schema propertySchema(
            PropertyGroup group, URI location, ValidationReport.Collector report) {
        List<Field> fields = new ArrayList<>();
        for (Property property : group) {
            ColumnType type = columnType(property.getDataType());
            if (type == null) {
                report.add(
                        ValidationIssue.Kind.UNSUPPORTED_PROPERTY_TYPE,
                        location,
                        "Property " + property.getName() + " has type " + property.getDataType());
                return null;
            }
            if (property.getCardinality() != Cardinality.SINGLE
                    && type.kind() != ColumnType.Kind.LIST) {
                type = ColumnType.listOf(type);
            }
            fields.add(new Field(property.getName(), type, property.isNullable()));
        }
        return new Schema(fields);
    }

    private static ColumnType columnType(DataType dataType) {
        if (dataType.isList()) {
            ColumnType element = columnType(dataType.getValueType());
            return element == null ? null : ColumnType.listOf(element);
        }
        if (dataType.equals(DataType.BOOL)) return ColumnType.of(ColumnType.Kind.BOOLEAN);
        if (dataType.equals(DataType.INT32)) return ColumnType.of(ColumnType.Kind.INT32);
        if (dataType.equals(DataType.INT64)) return ColumnType.of(ColumnType.Kind.INT64);
        if (dataType.equals(DataType.FLOAT)) return ColumnType.of(ColumnType.Kind.FLOAT32);
        if (dataType.equals(DataType.DOUBLE)) return ColumnType.of(ColumnType.Kind.FLOAT64);
        if (dataType.equals(DataType.STRING)) return ColumnType.of(ColumnType.Kind.STRING);
        if (dataType.equals(DataType.DATE)) return ColumnType.of(ColumnType.Kind.DATE);
        if (dataType.equals(DataType.TIMESTAMP)) {
            return ColumnType.of(ColumnType.Kind.TIMESTAMP_MILLIS);
        }
        return null;
    }

    private static boolean sameSchema(Schema expected, Schema actual) {
        List<Field> left = expected.fields();
        List<Field> right = actual.fields();
        if (left.size() != right.size()) {
            return false;
        }
        for (int index = 0; index < left.size(); index++) {
            if (!left.get(index).name().equals(right.get(index).name())
                    || !sameType(left.get(index).type(), right.get(index).type())) {
                return false;
            }
        }
        return true;
    }

    private static boolean sameType(ColumnType expected, ColumnType actual) {
        if (expected.kind() != actual.kind()) {
            return false;
        }
        if (expected.elementType().isPresent() && actual.elementType().isPresent()) {
            return sameType(expected.elementType().get(), actual.elementType().get());
        }
        return expected.equals(actual);
    }

    private static String describe(Schema schema) {
        List<String> columns = new ArrayList<>();
        for (Field field : schema.fields()) {
            columns.add(field.name() + ":" + field.type().kind());
        }
        return columns.toString();
    }

    private static String describe(Exception exception) {
        return exception.getMessage() == null
                ? exception.getClass().getSimpleName()
                : exception.getMessage();
    }

    private static URI directory(URI uri) {
        return URI.create(uri.toString().endsWith("/") ? uri.toString() : uri + "/");
    }

    private static URI absolute(URI root, URI uri) {
        return uri.isAbsolute() ? uri : root.resolve(uri);
    }

    private abstract static class RowCheck {
        void startChunk(long chunk) {}

        abstract void check(RecordBatch batch, int row, URI uri);
    }

    private static final class VertexIndexCheck extends RowCheck {
        private final long chunkSize;
        private final ValidationReport.Collector report;
        private long next;

        private VertexIndexCheck(long chunkSize, ValidationReport.Collector report) {
            this.chunkSize = chunkSize;
            this.report = report;
        }

        @Override
        void startChunk(long chunk) {
            next = chunk * chunkSize;
        }

        @Override
        void check(RecordBatch batch, int row, URI uri) {
            Object value = batch.column(0).getObject(row);
            if (!Long.valueOf(next).equals(value)) {
                report.add(
                        ValidationIssue.Kind.VERTEX_INDEX_MISMATCH,
                        uri,
                        VERTEX_INDEX_COLUMN + " is " + value + ", expected " + next + ".");
            }
            next++;
        }
    }

    private static final class TopologyCheck extends RowCheck {
        private final AdjListType layout;
        private final long part;
        private final long partitionSize;
        private final Long sourceCount;
        private final Long destinationCount;
        private final long edgeChunkSize;
        private final long[] offsets;
        private final URI offsetUri;
        private final ValidationReport.Collector report;
        private long previousAligned = -1;
        private long edgeRow;

        private TopologyCheck(
                AdjListType layout,
                long part,
                long partitionSize,
                Long sourceCount,
                Long destinationCount,
                long edgeChunkSize,
                long[] offsets,
                URI offsetUri,
                ValidationReport.Collector report) {
            this.layout = layout;
            this.part = part;
            this.partitionSize = partitionSize;
            this.sourceCount = sourceCount;
            this.destinationCount = destinationCount;
            this.edgeChunkSize = edgeChunkSize;
            this.offsets = offsets;
            this.offsetUri = offsetUri;
            this.report = report;
        }

        @Override
        void startChunk(long chunk) {
            edgeRow = Math.multiplyExact(chunk, edgeChunkSize);
        }

        @Override
        void check(RecordBatch batch, int row, URI uri) {
            long position = edgeRow++;
            Object source = batch.column(0).getObject(row);
            Object destination = batch.column(1).getObject(row);
            if (!(source instanceof Long) || !(destination instanceof Long)) {
                report.add(
                        ValidationIssue.Kind.VERTEX_ID_OUT_OF_RANGE,
                        uri,
                        "Adjacency rows must hold non-null INT64 vertex ids.");
                return;
            }
            long src = (Long) source;
            long dst = (Long) destination;
            if (outOfRange(src, sourceCount) || outOfRange(dst, destinationCount)) {
                report.add(
                        ValidationIssue.Kind.VERTEX_ID_OUT_OF_RANGE,
                        uri,
                        "Edge " + src + " -> " + dst + " references a vertex outside its type.");
                return;
            }
            long aligned = layout.getAlignedBy().equals("src") ? src : dst;
            if (ChunkMath.chunkIndex(aligned, partitionSize) != part) {
                report.add(
                        ValidationIssue.Kind.ADJACENCY_MISPLACED,
                        uri,
                        "Vertex " + aligned + " does not belong to partition " + part + ".");
            } else if (offsets != null) {
                checkOffsets(aligned, position);
            }
            if (layout.isOrdered() && aligned < previousAligned) {
                report.add(
                        ValidationIssue.Kind.ADJACENCY_NOT_ORDERED,
                        uri,
                        "Vertex " + aligned + " follows " + previousAligned + ".");
            }
            previousAligned = aligned;
        }

        private void checkOffsets(long aligned, long position) {
            long index = ChunkMath.offsetInChunk(aligned, partitionSize);
            if (index >= offsets.length - 1) {
                return;
            }
            long begin = offsets[(int) index];
            long end = offsets[(int) index + 1];
            if (position < begin || position >= end) {
                report.add(
                        ValidationIssue.Kind.OFFSET_ADJACENCY_MISMATCH,
                        offsetUri,
                        "Offsets give vertex "
                                + aligned
                                + " the rows ["
                                + begin
                                + ", "
                                + end
                                + "), but row "
                                + position
                                + " of the adjacency list holds one of its edges;"
                                + " either file may be wrong.");
            }
        }

        private static boolean outOfRange(long id, Long count) {
            return id < 0 || (count != null && id >= count);
        }
    }

    private static final class OffsetCheck extends RowCheck {
        private final long partitionVertices;
        private final long edgeCount;
        private final ValidationReport.Collector report;
        private long rows;
        private long previous;
        private long end = -1;
        private long[] offsets = new long[16];
        private boolean broken;

        private OffsetCheck(
                long partitionVertices, long edgeCount, ValidationReport.Collector report) {
            this.partitionVertices = partitionVertices;
            this.edgeCount = edgeCount;
            this.report = report;
        }

        @Override
        void check(RecordBatch batch, int row, URI uri) {
            Object value = batch.column(0).getObject(row);
            if (!(value instanceof Long) && !(value instanceof Integer)) {
                report.add(
                        ValidationIssue.Kind.OFFSET_NOT_MONOTONIC,
                        uri,
                        "Offsets must be non-null integers.");
                broken = true;
                return;
            }
            long offset = ((Number) value).longValue();
            if (rows == partitionVertices) {
                end = offset;
            }
            if (rows == 0 ? offset != 0 : offset < previous) {
                report.add(
                        ValidationIssue.Kind.OFFSET_NOT_MONOTONIC,
                        uri,
                        "Offset " + offset + " must start at zero and never decrease.");
                broken = true;
            }
            if (rows <= partitionVertices) {
                if (rows == offsets.length) {
                    offsets = Arrays.copyOf(offsets, Math.multiplyExact(offsets.length, 2));
                }
                offsets[(int) rows] = offset;
            }
            previous = offset;
            rows++;
        }

        private boolean isPadded() {
            return end == previous;
        }

        private long[] usableOffsets() {
            return broken || end != edgeCount
                    ? null
                    : Arrays.copyOf(offsets, Math.toIntExact(partitionVertices + 1));
        }

        private void finish(URI uri) {
            if (rows > 0 && previous != edgeCount) {
                report.add(
                        ValidationIssue.Kind.OFFSET_EDGE_COUNT_MISMATCH,
                        uri,
                        "Last offset " + previous + " differs from the edge count " + edgeCount);
            }
        }
    }
}
