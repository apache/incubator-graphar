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

import java.io.IOException;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.graphar.info.GraphInfo;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.AdjListType;
import org.apache.graphar.io.parquet.ParquetPhysicalReader;
import org.apache.graphar.io.parquet.ParquetPhysicalWriter;
import org.apache.graphar.reader.EdgeCursor;
import org.apache.graphar.reader.GraphEdge;
import org.apache.graphar.reader.GraphReader;
import org.apache.graphar.reader.GraphVertex;
import org.apache.graphar.reader.OrderedSourceEdgeReader;
import org.apache.graphar.reader.VertexCursor;
import org.apache.graphar.storage.Storage;
import org.apache.graphar.storage.local.LocalStorage;
import org.apache.graphar.storage.s3.S3Storage;
import org.apache.graphar.writer.EdgeRecord;
import org.apache.graphar.writer.EdgeWriteOptions;
import org.apache.graphar.writer.GraphWriter;
import software.amazon.awssdk.services.s3.S3Client;

/** The benchmark of the pure-Java SDK, see ../../../../README.md. */
public final class Bench {
    private static final long MUL = 1_000_003;
    /** The vertices the operation {@code neighbors} takes from, and how many at a time. */
    private static final int POOL = 1000;

    private static final int BATCH = 100;

    // ------------------------------------------------------------- the graph

    private static long mix(long x) {
        x += 0x9E3779B97F4A7C15L;
        x = (x ^ (x >>> 30)) * 0xBF58476D1CE4E5B9L;
        x = (x ^ (x >>> 27)) * 0x94D049BB133111EBL;
        return x ^ (x >>> 31);
    }

    /** A vertex by its rank: rank 0 has the most edges. */
    private static long rank(long h, long vertices) {
        long range = Math.max(1, vertices >> (2 * Long.numberOfTrailingZeros(h | 1 << 20)));
        return ((h >>> 32) * range) >>> 32;
    }

    private static long scatter(long rank, long vertices) {
        return rank * 2654435761L % vertices;
    }

    private static int age(long v) {
        return (int) Long.remainderUnsigned(mix(v), 100);
    }

    // Sums wrap around, as in the other languages.
    private static long edgeTerm(long src, long dst, long since) {
        return (src * MUL + dst) * (since + 1);
    }

    private static long csrTerm(long src, long dst) {
        return (src * MUL + dst) * (dst + 1);
    }

    private static long vertexTerm(long v, long id, int age, String name) {
        return (v + 1) * (id + age * MUL + name.hashCode());
    }

    // -------------------------------------------------------- the operations

    /** The timed part of an operation returns its check, which is not timed. */
    private interface Operation {
        Check run() throws Exception;
    }

    private interface Check {
        boolean right() throws Exception;
    }

    private final long vertices;
    private final long edges;
    private final GraphInfo info;
    private final Storage storage;
    private final String data;
    private final String out;
    private final AtomicLong next = new AtomicLong();
    private long edgeSum;
    private long csrSum;
    private long vertexSum;
    private final long[][] pool = new long[POOL][2];
    private final long[] src;
    private final long[] dst;

    private Bench(long vertices, boolean withTable) throws Exception {
        this.vertices = vertices;
        this.edges = 10 * vertices;
        this.data = setting("DATA", "/data/reference/");
        this.out = setting("OUT", "/data/java/");
        URI yml = Path.of(setting("GRAPH", "/graph"), "bench.graph.yml").toUri();
        this.info = new LocalFileSystemStringGraphInfoLoader().loadGraphInfo(yml);
        this.storage =
                out.startsWith("s3:")
                        ? new S3Storage(
                                S3Client.builder().forcePathStyle(true).build(),
                                Files.createTempDirectory("s3"))
                        : new LocalStorage();
        this.src = new long[withTable ? Math.toIntExact(edges) : 0];
        this.dst = new long[src.length];
        long step = vertices / POOL;
        for (long e = 0; e < edges; e++) {
            long srcRank = rank(mix(2 * e), vertices);
            long s = scatter(srcRank, vertices);
            long d = scatter(rank(mix(2 * e + 1), vertices), vertices);
            edgeSum += edgeTerm(s, d, e);
            csrSum += csrTerm(s, d);
            if (srcRank % step == 0 && srcRank / step < POOL) {
                pool[(int) (srcRank / step)][0]++;
                pool[(int) (srcRank / step)][1] += d;
            }
            if (withTable) {
                src[(int) e] = s;
                dst[(int) e] = d;
            }
        }
        for (long v = 0; v < vertices; v++) {
            vertexSum += vertexTerm(v, v, age(v), "person_" + v);
        }
    }

    private static URI uri(String base) {
        return base.contains("://") ? URI.create(base) : Path.of(base).toUri();
    }

    private GraphReader graph(String base) {
        return new GraphReader(info, uri(base), storage, new ParquetPhysicalReader(storage));
    }

    private OrderedSourceEdgeReader edgeReader(String base) {
        return graph(base).edge("person", "knows", "person");
    }

    private void writeEdges(String base) throws IOException {
        Iterator<EdgeRecord> records =
                new Iterator<>() {
                    private int e = 0;

                    @Override
                    public boolean hasNext() {
                        return e < src.length;
                    }

                    @Override
                    public EdgeRecord next() {
                        EdgeRecord record =
                                new EdgeRecord(src[e], dst[e], Map.of("since", (long) e));
                        e++;
                        return record;
                    }
                };
        new GraphWriter(info, uri(base), storage, new ParquetPhysicalWriter(storage))
                .writeEdges(
                        "person",
                        "knows",
                        "person",
                        AdjListType.ordered_by_source,
                        vertices,
                        records,
                        EdgeWriteOptions.defaults());
    }

    private boolean edgesRight(String base) throws IOException {
        long count = 0;
        long sum = 0;
        try (EdgeCursor cursor = edgeReader(base).scanEdges(List.of("since"))) {
            while (cursor.next()) {
                GraphEdge edge = cursor.edge();
                long since = (Long) edge.properties().get("since");
                sum += edgeTerm(edge.source(), edge.destination(), since);
                count++;
            }
        }
        return count == edges && sum == edgeSum;
    }

    private boolean verticesRight(String base) throws IOException {
        long count = 0;
        long sum = 0;
        List<String> all = List.of("id", "age", "name");
        try (VertexCursor cursor = graph(base).vertex("person").scan(all)) {
            while (cursor.next()) {
                GraphVertex v = cursor.vertex();
                sum +=
                        vertexTerm(
                                v.id(),
                                (Long) v.property("id"),
                                (Integer) v.property("age"),
                                (String) v.property("name"));
                count++;
            }
        }
        return count == vertices && sum == vertexSum;
    }

    /** The offsets from the degrees, and the destination of every edge of the scan. */
    private Check csr() throws IOException {
        OrderedSourceEdgeReader reader = edgeReader(data);
        long[] degrees = reader.degrees(0, vertices);
        long[] offsets = new long[degrees.length + 1];
        for (int v = 0; v < degrees.length; v++) {
            offsets[v + 1] = offsets[v] + degrees[v];
        }
        long[] indices = new long[Math.toIntExact(offsets[degrees.length])];
        int[] found = {0};
        try (EdgeCursor cursor = reader.scanEdges()) {
            while (cursor.next()) {
                indices[found[0]++] = cursor.edge().destination();
            }
        }
        return () -> {
            long sum = 0;
            for (int v = 0; v < degrees.length; v++) {
                for (long i = offsets[v]; i < offsets[v + 1]; i++) {
                    sum += csrTerm(v, indices[(int) i]);
                }
            }
            return degrees.length == vertices && found[0] == edges && sum == csrSum;
        };
    }

    private Check neighbors() throws IOException {
        int first = (int) (next.getAndIncrement() * BATCH % POOL);
        Long[] wanted = new Long[BATCH];
        for (int i = 0; i < BATCH; i++) {
            wanted[i] = scatter((first + i) * (vertices / POOL), vertices);
        }
        Map<Long, List<Long>> found = edgeReader(data).neighbors(Arrays.asList(wanted));
        return () -> {
            for (int i = 0; i < BATCH; i++) {
                List<Long> of = found.getOrDefault(wanted[i], Collections.emptyList());
                long sum = of.stream().mapToLong(Long::longValue).sum();
                if (of.size() != pool[first + i][0] || sum != pool[first + i][1]) {
                    return false;
                }
            }
            return true;
        };
    }

    /** One count is too short for the clock, so a run is 100 of them. */
    private Check count() throws IOException {
        long v = 0;
        long e = 0;
        for (int i = 0; i < BATCH; i++) {
            GraphReader graph = graph(data);
            v += graph.vertex("person").vertexCount();
            e += graph.edge("person", "knows", "person").edgeCount();
        }
        boolean right = v == BATCH * vertices && e == BATCH * edges;
        return () -> right;
    }

    private Check write() throws Exception {
        String place = out + "run" + next.getAndIncrement() + "/";
        boolean folder = !place.contains("://");
        writeEdges(place);
        if (folder) {
            sync(Path.of(place));
        }
        return () -> {
            boolean right = edgesRight(place);
            if (folder) {
                delete(Path.of(place));
            }
            return right;
        };
    }

    /**
     * On a folder a write is done when the files are on the disk: 32 at the same time, as the disk
     * is quicker then.
     */
    private static void sync(Path folder) throws Exception {
        ExecutorService threads = Executors.newFixedThreadPool(32);
        try {
            List<Callable<Void>> all = new ArrayList<>();
            for (Path path : walk(folder)) {
                all.add(
                        () -> {
                            try (FileChannel file =
                                    FileChannel.open(path, StandardOpenOption.READ)) {
                                file.force(true);
                            }
                            return null;
                        });
            }
            for (Future<Void> file : threads.invokeAll(all)) {
                file.get();
            }
        } finally {
            threads.shutdown();
        }
    }

    private static void delete(Path folder) throws IOException {
        for (Path path : walk(folder)) {
            Files.delete(path);
        }
    }

    private static List<Path> walk(Path folder) throws IOException {
        try (Stream<Path> all = Files.walk(folder)) {
            return all.sorted(Comparator.reverseOrder()).collect(Collectors.toList());
        }
    }

    // --------------------------------------------------------- the measuring

    /** Runs {@code op} for the warm-up and the measured time, the checks not counted. */
    private static boolean measure(long items, int reader, long time, Operation op) {
        long busy = 0;
        long runs = 0;
        boolean right = true;
        StringBuilder lines = new StringBuilder();
        while (right && (busy < time || runs < 2)) {
            long start = System.nanoTime();
            long took = 0;
            try {
                Check check = op.run();
                took = System.nanoTime() - start;
                right = check.right();
            } catch (Exception | OutOfMemoryError e) {
                took = took == 0 ? System.nanoTime() - start : took;
                right = false;
                lines.append("error,").append(oneLine(e)).append('\n');
            }
            took = Math.max(took / 1000, 1);
            busy += took;
            runs++;
            lines.append("run,").append(reader).append(',').append(took).append(',');
            lines.append(items).append(right ? ",1\n" : ",0\n");
        }
        synchronized (System.out) {
            System.out.print(lines);
            System.out.flush();
        }
        return right;
    }

    private static String oneLine(Throwable e) {
        return e.toString().replace('\n', ' ');
    }

    private static String setting(String name, String otherwise) {
        return System.getenv().getOrDefault(name, otherwise);
    }

    private static void report(String what, Check check) {
        String answer;
        try {
            answer = check.right() ? "right" : "WRONG";
        } catch (Exception e) {
            answer = "FAILED: " + oneLine(e);
        }
        System.out.println("check," + what + "," + answer);
    }

    public static void main(String[] args) throws Exception {
        String name = args[0];
        boolean writes = name.equals("write_edges") || name.equals("generate");
        String missing =
                setting("OUT", "").startsWith("hdfs:")
                        ? "HDFS"
                        : name.equals("write_vertices") ? "a writer for vertices" : null;
        if (missing != null) {
            System.out.println("unsupported,the Java SDK does not have " + missing);
            return;
        }
        double started = Double.parseDouble(setting("STARTED", "0"));
        System.out.println("startup," + (long) (Instant.now().toEpochMilli() - started * 1000));
        Bench bench = new Bench(Long.parseLong(setting("VERTICES", "10000")), writes);
        Operation op;
        long items = bench.edges;
        switch (name) {
            case "generate":
                bench.writeEdges(bench.out);
                return;
            case "check":
                report("vertices", () -> bench.verticesRight(bench.data));
                report("edges", () -> bench.edgesRight(bench.data));
                return;
            case "write_edges":
                op = bench::write;
                break;
            case "read_edges":
                op =
                        () -> {
                            boolean right = bench.edgesRight(bench.data);
                            return () -> right;
                        };
                break;
            case "csr":
                op = bench::csr;
                break;
            case "neighbors":
                op = bench::neighbors;
                items = BATCH;
                break;
            case "count":
                op = bench::count;
                items = BATCH;
                break;
            default:
                throw new IllegalArgumentException("no operation " + name);
        }
        long time = Long.parseLong(setting("SECONDS_TOTAL", "12")) * 1_000_000;
        long each = items;
        AtomicBoolean right = new AtomicBoolean(true);
        Thread[] readers = new Thread[Integer.parseInt(setting("READERS", "1"))];
        for (int r = 0; r < readers.length; r++) {
            int reader = r;
            readers[r] =
                    new Thread(
                            () -> {
                                if (!measure(each, reader, time, op)) {
                                    right.set(false);
                                }
                            });
            readers[r].start();
        }
        for (Thread reader : readers) {
            reader.join();
        }
        // only on Linux
        Path status = Path.of("/proc/self/status");
        for (String line : Files.exists(status) ? Files.readAllLines(status) : List.<String>of()) {
            if (line.startsWith("VmHWM:")) {
                System.out.println("peak_kb," + line.replaceAll("\\D", ""));
            }
        }
        System.exit(right.get() ? 0 : 1);
    }
}
