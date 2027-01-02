---
id: getting-started
title: Getting Started with the Java SDK
sidebar_position: 1
---

# Getting Started with the Java SDK

The pure-Java GraphAr SDK reads and writes GraphAr datasets without JNI or a native GraphAr library. It is split into small modules, so an application depends only on what it uses:

| Module | Purpose |
|---|---|
| `graphar-info` | Graph, vertex and edge metadata (YAML) |
| `graphar-storage-api` | URI-backed byte storage contract |
| `graphar-storage-local` | `file:` storage |
| `graphar-storage-s3` | S3 storage (optional) |
| `graphar-io-api` | Format-neutral physical read/write contract |
| `graphar-io-parquet` | Parquet backend for `graphar-io-api` |
| `graphar-io-csv` | CSV backend for `graphar-io-api` |
| `graphar-io-json` | JSON backend for `graphar-io-api` |
| `graphar-io-orc` | ORC backend for `graphar-io-api` |
| `graphar-core` | Chunk and edge-range arithmetic |
| `graphar-reader` | Vertex, edge and neighbor reads |
| `graphar-writer` | Vertex, label and edge chunk writes |
| `graphar-validator` | Checks a dataset against its metadata |

All modules require Java 11 or later.

## Get the SDK

Released artifacts are not on Maven Central yet. Snapshots of `main` are published to the ASF snapshot repository:

```xml
<repositories>
  <repository>
    <id>apache-snapshots</id>
    <url>https://repository.apache.org/content/repositories/snapshots</url>
    <releases><enabled>false</enabled></releases>
    <snapshots><enabled>true</enabled></snapshots>
  </repository>
</repositories>

<dependencies>
  <dependency>
    <groupId>org.apache.graphar</groupId>
    <artifactId>graphar-reader</artifactId>
    <version>0.13.0-SNAPSHOT</version>
  </dependency>
  <dependency>
    <groupId>org.apache.graphar</groupId>
    <artifactId>graphar-io-parquet</artifactId>
    <version>0.13.0-SNAPSHOT</version>
  </dependency>
  <dependency>
    <groupId>org.apache.graphar</groupId>
    <artifactId>graphar-storage-local</artifactId>
    <version>0.13.0-SNAPSHOT</version>
  </dependency>
</dependencies>
```

Add `graphar-writer` to write datasets and `graphar-validator` to check them. To build from source instead, run `mvn install -pl reader,writer,validator,io-parquet,storage-local -am` in `maven-projects`.

## Open a graph

A `GraphReader` combines the metadata loader, a `Storage` for control files and a `PhysicalReader` for data chunks:

```java
LocalStorage storage = new LocalStorage();
GraphReader graph =
        GraphReader.open(
                Path.of("testing/ldbc_sample/parquet/ldbc_sample.graph.yml").toUri(),
                new LocalFileSystemStringGraphInfoLoader(),
                storage,
                new ParquetPhysicalReader(storage));
```

A graph can also store its chunks in another format, or mix formats. Then give a reader for each file type, and every chunk is read by the one for the type that the metadata declares:

```java
GraphReader graph =
        GraphReader.open(
                Path.of("testing/ldbc_sample/csv/ldbc_sample.graph.yml").toUri(),
                new LocalFileSystemStringGraphInfoLoader(),
                storage,
                Map.of(
                        FileType.PARQUET, new ParquetPhysicalReader(storage),
                        FileType.ORC, new OrcPhysicalReader(storage),
                        FileType.CSV, new CsvPhysicalReader(storage),
                        FileType.JSON, new JsonPhysicalReader(storage)));
```

CSV and JSON have no index, so such a chunk is read from its start up to the last requested row, and columns that were not requested are parsed and dropped. `cursor.reports()` lists `ROW_RANGE` and `PROJECTION` as declined for these chunks.

## Read vertices

```java
VertexReader persons = graph.vertex("person");
long count = persons.vertexCount();
Map<String, Object> person = persons.properties(297, List.of("firstName", "lastName"));

try (VertexCursor cursor = persons.scan(0, 3, List.of("firstName"))) {
    while (cursor.next()) {
        GraphVertex vertex = cursor.vertex();
        System.out.println(vertex.id() + " " + vertex.property("firstName"));
    }
}
```

A one-vertex read requests a one-row range of the vertex's chunk. A range scan requests only the chunks the range touches. Only the property groups of the selected properties are read.

Vertex types can also carry labels. Select them next to the properties, or read them for one vertex. `ldbc_sample` has no labels, so this example opens another graph of the testing data:

```java
GraphReader ldbc =
        GraphReader.open(
                Path.of("testing/ldbc/parquet/ldbc.graph.yml").toUri(),
                new LocalFileSystemStringGraphInfoLoader(),
                storage,
                new ParquetPhysicalReader(storage));
VertexReader organisations = ldbc.vertex("organisation");
List<String> labels = organisations.vertexInfo().getLabels();

try (VertexCursor cursor = organisations.scan(0, 3, List.of("name"), labels)) {
    while (cursor.next()) {
        System.out.println(cursor.vertex().property("name") + " " + cursor.vertex().labels());
    }
}

Set<String> carried = organisations.labels(0);
```

`labels()` returns only the labels that the vertex carries. Label chunks are always Parquet files, so a reader for Parquet is needed even if the properties are stored in another format.

The reader addresses a vertex by its internal ID, which is its position in the vertex type. To find that ID by a key, build an index over the primary key, or over another unique `int32`, `int64` or `string` property:

```java
VertexKeyIndex byId = VertexKeyIndex.build(persons);
long vertex = byId.find(13194139533574L); // 297, or VertexKeyIndex.NOT_FOUND
```

A dataset does not store this mapping, so `build` reads the key of every vertex once and keeps the index in memory. Keep the index and use it for all lookups.

## Read edges and neighbors

Edges are read through an `ordered_by_source` adjacency list:

```java
OrderedSourceEdgeReader knows = graph.edge("person", "knows", "person");
long edges = knows.edgeCount();
long degree = knows.degree(297);
DegreeStats stats = knows.degreeStats(); // maxDegree(), average(), verticesWithEdges()

try (EdgeCursor cursor = knows.neighbors(297)) {
    while (cursor.next()) {
        long destination = cursor.edge().destination();
    }
}

try (EdgeCursor cursor = knows.scanEdges(List.of("creationDate"))) {
    while (cursor.next()) {
        GraphEdge edge = cursor.edge();
        Object creationDate = edge.properties().get("creationDate");
    }
}
```

The read paths request only what they need:
- `neighbors` reads the two offsets that bound the vertex, then only that row range of the adjacency chunks.
- `degree`, `degrees` and `degreeStats` read offset chunks only.
- `scanEdges` streams the chunks one at a time.

An unordered adjacency list has no offsets, so it can be scanned but not searched by vertex. Scan the whole list, or one partition per worker:

```java
UnorderedEdgeReader knows =
        graph.unorderedEdges("person", "knows", "person", AdjListType.unordered_by_source);

long partitions = knows.partitionCount();
for (long partition = 0; partition < partitions; partition++) {
    try (EdgeCursor cursor = knows.scanPartition(partition, List.of("creationDate"))) {
        while (cursor.next()) {
            GraphEdge edge = cursor.edge();
        }
    }
}
```

## Write vertices

`GraphWriter` writes one whole vertex type in one call: the property chunks, the label chunks and, last, the `vertex_count` file. The first vertex gets the internal ID 0, the next one 1, and so on. At most one vertex chunk is held in memory.

```java
GraphWriter writer =
        new GraphWriter(ldbc.graphInfo(), output.toUri(), storage, new ParquetPhysicalWriter(storage));
List<VertexRecord> records =
        List.of(
                new VertexRecord(
                        Map.of("id", 1L, "name", "MIT", "url", "https://www.mit.edu"),
                        List.of("university")));

long written = writer.writeVertexRecords("organisation", records.iterator());
```

A `VertexRecord` must have a value for every declared property and may carry only declared labels. If the vertex type declares no labels, `writeVertices` accepts plain property maps instead.

## Write edges

`GraphWriter` writes one edge type for one ordered layout. It writes:
- the adjacency chunks;
- the edge property chunks;
- the offset chunks;
- the `edge_count` files;
- `vertex_count`.

Input does not need to be sorted. Memory is bounded by `EdgeWriteOptions`: records are sorted in runs on local disk and merged. Edges are ordered by `(source, destination)` for `ordered_by_source`.

```java
GraphWriter writer =
        new GraphWriter(graph.graphInfo(), output.toUri(), storage, new ParquetPhysicalWriter(storage));
EdgeWriteStats stats =
        writer.writeEdges(
                "person",
                "knows",
                "person",
                AdjListType.ordered_by_source,
                persons.vertexCount(),
                records.iterator(),
                EdgeWriteOptions.defaults());
```

Each record is an `EdgeRecord(source, destination, properties)`. The writer refuses an existing dataset unless it is created with `WriteMode.OVERWRITE`.

## Validate a dataset

`DatasetValidator` checks a dataset against its own metadata. It looks up every file the metadata names and reads every data chunk once:

```java
DatasetValidator validator = new DatasetValidator(storage, new ParquetPhysicalReader(storage));
ValidationReport report =
        validator.validate(
                Path.of("testing/ldbc_sample/parquet/ldbc_sample.graph.yml").toUri(),
                new LocalFileSystemStringGraphInfoLoader());

if (!report.isValid()) {
    for (ValidationIssue issue : report.issues()) {
        System.out.println(issue.kind() + " " + issue.location() + ": " + issue.message());
    }
}
```

A defective dataset does not cause an exception. Each problem, such as a missing chunk, a wrong row count, an adjacency list out of order or offsets that point to the wrong rows, becomes a `ValidationIssue` with its location. Offsets in an older layout, stored as INT32 or padded to the vertex chunk size, are reported as warnings: `issue.kind().isWarning()` is `true`, and the dataset stays valid.

## Coming from the FastFFI library

| FastFFI (`maven-projects/java`) | Pure-Java SDK |
|---|---|
| `GraphInfo.load(...)` | `GraphReader.open(...)` or `graphar-info` loaders |
| `VertexPropertyArrowChunkReader` | `GraphReader.vertex(type).scan(...)` / `properties(...)` |
| `AdjListArrowChunkReader`, `AdjListOffsetArrowChunkReader` | `OrderedSourceEdgeReader.scanEdges()`, `neighbors(...)`, `degrees(...)` |
| `AdjListPropertyArrowChunkReader` | `OrderedSourceEdgeReader.scanEdges(properties)`, `edges(id, properties)` |
| `EdgeChunkWriter` | `GraphWriter.writeEdges(...)` |

The SDK returns plain Java values (`Long`, `String`, `List`, ...) rather than Arrow tables, and has no native dependency.
