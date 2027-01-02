<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Benchmark of the GraphAr libraries

One graph, the same operations and the same rules for every language: C++, the
Java SDK, Spark and Rust. Every language is built and run in its own container,
so the machine needs only Docker, bash and Python 3.

```bash
./run.sh                                  # scale factor 0.01, on the local disk
./run.sh --store all --sf 1 --repeats 3   # disk, local S3 and local HDFS
```

The tables are in `results/table.md`, what each language measured is in
`results/<store>-sf<sf>/<language>.csv`.

| setting | default | |
|---|---|---|
| `--store` | `disk` | `disk`, `local-s3`, `local-hdfs` or `all` |
| `--sf` | `0.01` | scale factor |
| `--seconds`, `--warmup` | `10`, `3` | measured time and the time before it |
| `--repeats` | `3` | every repeat is a new container |
| `--readers` | `1` | threads that run the operation at the same time |
| `--memory` | `8192` | MiB for a language; with too little the table says "out of memory". Spark needs more than 4096 for the edges of SF 1 |
| `--cpus`, `--store-cpus` | half each | cores of the language, cores of the store |
| `--languages`, `--operations` | all | `--languages "cpp rust"` |
| `--build` | `yes` | `no` takes the images that are there |

`CONTAINER=podman ./run.sh` takes another program than `docker`.

The Rust library needs `io_uring`, which Docker blocks by default. So `run.sh` runs every
language with Docker's default seccomp profile plus one rule, `seccomp-io-uring.json`.

## The graph

One number sets the size, the scale factor (SF). It is linear.

| SF | vertices | edges | raw size |
|---:|---:|---:|---:|
| 0.01 | 10000 | 100000 | 3 MB |
| 0.1 | 100000 | 1000000 | 26 MB |
| 1 | 1000000 | 10000000 | 265 MB |
| 10 | 10000000 | 100000000 | 2.7 GB |
| 100 | 100000000 | 1000000000 | 27 GB |

Raw size: 24 bytes for an edge (source, destination, `since`), and for a vertex
12 bytes (`id`, `age`) and its name.

The graph comes from a formula, nothing is downloaded. So the right answers are
known for every size, and every language makes the same graph. A few vertices have
very many edges and most have few. `graph/` has the GraphAr files: Parquet,
65536 vertices and 524288 edges in a chunk, edges ordered by source.

## The operations

| | |
|---|---|
| write vertices | `id`, `age` and `name` of all vertices, from memory |
| write edges | all edges with `since` and the offsets, from memory, not sorted |
| read all edges | source, destination and `since` of every edge |
| build CSR | the offsets and the destinations of the whole graph, in memory |
| neighbors | the neighbors of 100 chosen vertices, from few edges to very many |
| count | the number of vertices and edges, 100 times in one run |

All read the same files, written by the C++ library. When a library does not have
an operation the table says "not supported".

## The rules

- An operation runs again and again for the measured time. The first seconds are
  not counted. The number is the median of the repeats; the slowest second and
  the spread are in the table too.
- **Every run checks its answer**, outside the measured time. A wrong answer is
  shown as WRONG, without a speed, and `run.sh` ends with an error. It does that too
  when something fails, if it is not a known issue with its number in the table.
- On the disk a write is done after `fsync` of all files: the Rust library does that itself
  while it writes, for the others the benchmark does it after the write, 32 at the same
  time. On S3 and HDFS a write is done when the store has said yes to all files.
- Every operation and repeat has its own container, so the peak memory is of that
  operation. The start (container, and JVM and Spark session) is shown apart.
- Before that every language writes the graph, and every language reads what all
  the others wrote.

## The stores

> Local S3 and local HDFS run on the same machine as the benchmark. They show the
> highest throughput a library can reach, without a network in between. Real S3 or
> HDFS over a network is slower, and there the number of requests matters more.

Local S3 is [RustFS](https://github.com/rustfs/rustfs), local HDFS is the image of
Apache Hadoop with one namenode and one datanode. The store has its own cores,
by default half of the machine, and the language never runs on them. The cores of
the language are the same for all stores. `rclone` puts the files there.

## Good to know when you compare

- Compression: the files that all read are ZSTD. C++, Rust and Spark write ZSTD.
  The Java SDK has no setting for it and writes without compression.
- C++ wants the edges of one vertex chunk at a time. The benchmark splits them, and
  that is part of the time. The other libraries do it themselves.
- Rust has one call for the CSR; the destinations stay in the tables it has read. For C++
  and Java the benchmark puts it together from what the readers give.
- Java and Rust have one call for the neighbors of many vertices. C++ is asked for one
  vertex after the other.
- Some libraries use more cores by themselves: Spark all it gets, Rust all of them for
  whole tables and for the neighbors of many vertices. `--cpus 0` gives every language
  one core and shows the difference.
- The input of a write is in memory in the form the library takes: Arrow for C++
  and Rust, an iterator of records for Java, a cached RDD for Spark.
- Spark is made for many machines. On one machine and a small graph most of the time
  is the start of its jobs.
- MB/s is the size of the files. A library that writes smaller files for the same
  graph gets a lower MB/s, so compare writes by vertices and edges.
- A small graph is many small files with few rows. There the time of a write is mostly
  `fsync`, or the store.
- HDFS is slow right after its start. So every repeat begins with another language: take
  three repeats or more.
- A JVM gets 3/4 of the memory as heap. It is still getting faster in the first seconds, so
  give it a longer `--warmup` for numbers you want to show.
