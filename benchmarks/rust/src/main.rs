// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The benchmark of the native Rust crate, see ../../README.md.

use std::error::Error;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use graphar::{
    AdjListType, EdgeInfo, EdgeReader, EdgeWriter, Location, VertexInfo, VertexReader, VertexWriter,
};

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

const LIST: AdjListType = AdjListType::OrderedBySource;
const K: i64 = 1_000_003;
/// The vertices the operation `neighbors` takes from, and how many at a time.
const POOL: i64 = 1000;
const BATCH: i64 = 100;

// ------------------------------------------------------------------- the graph

fn mix(x: u64) -> u64 {
    let x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    let x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    let x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// A vertex by its rank: rank 0 has the most edges.
fn rank(h: u64, vertices: u64) -> u64 {
    let range = (vertices >> (2 * (h | 1 << 20).trailing_zeros())).max(1);
    ((h >> 32) * range) >> 32
}

fn scatter(rank: u64, vertices: u64) -> i64 {
    (rank * 2_654_435_761 % vertices) as i64
}

fn age(v: i64) -> i32 {
    (mix(v as u64) % 100) as i32
}

/// What the right answers are, from the formula alone.
struct Expected {
    edges: i64,
    edge_sum: i64,
    csr_sum: i64,
    vertex_sum: i64,
    pool: Vec<(i64, i64)>,
}

fn edge_term(src: i64, dst: i64, since: i64) -> i64 {
    src.wrapping_mul(K)
        .wrapping_add(dst)
        .wrapping_mul(since + 1)
}

fn csr_term(src: i64, dst: i64) -> i64 {
    src.wrapping_mul(K).wrapping_add(dst).wrapping_mul(dst + 1)
}

fn vertex_term(v: i64, id: i64, age: i32, name: &str) -> i64 {
    let hash = name
        .bytes()
        .fold(0i32, |h, b| h.wrapping_mul(31).wrapping_add(b as i32));
    (v + 1).wrapping_mul(id.wrapping_add(age as i64 * K).wrapping_add(hash as i64))
}

struct Graph {
    vertices: i64,
    edges: i64,
}

impl Graph {
    /// The ranks of the source and the destination of edge `e`.
    fn ranks(&self, e: i64) -> (u64, u64) {
        let (v, e) = (self.vertices as u64, e as u64);
        (rank(mix(2 * e), v), rank(mix(2 * e + 1), v))
    }

    fn expected(&self) -> Expected {
        let (v, step) = (self.vertices as u64, self.vertices as u64 / POOL as u64);
        let mut out = Expected {
            edges: self.edges,
            edge_sum: 0,
            csr_sum: 0,
            vertex_sum: 0,
            pool: vec![(0, 0); POOL as usize],
        };
        for e in 0..self.edges {
            let (s, d) = self.ranks(e);
            let (src, dst) = (scatter(s, v), scatter(d, v));
            out.edge_sum = out.edge_sum.wrapping_add(edge_term(src, dst, e));
            out.csr_sum = out.csr_sum.wrapping_add(csr_term(src, dst));
            if s % step == 0 && s / step < POOL as u64 {
                let of = &mut out.pool[(s / step) as usize];
                *of = (of.0 + 1, of.1 + dst);
            }
        }
        for v in 0..self.vertices {
            let term = vertex_term(v, v, age(v), &format!("person_{v}"));
            out.vertex_sum = out.vertex_sum.wrapping_add(term);
        }
        out
    }

    fn people(&self) -> Result<RecordBatch> {
        let ids = 0..self.vertices;
        Ok(RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from_iter_values(ids.clone())) as ArrayRef,
            ),
            (
                "age",
                Arc::new(Int32Array::from_iter_values(ids.clone().map(age))),
            ),
            (
                "name",
                Arc::new(StringArray::from_iter_values(
                    ids.map(|v| format!("person_{v}")),
                )),
            ),
        ])?)
    }

    fn knows(&self) -> Result<RecordBatch> {
        let ends = (0..self.edges).map(|e| {
            let (s, d) = self.ranks(e);
            let v = self.vertices as u64;
            (scatter(s, v), scatter(d, v))
        });
        let (src, dst): (Vec<i64>, Vec<i64>) = ends.unzip();
        Ok(RecordBatch::try_from_iter([
            (
                "_graphArSrcIndex",
                Arc::new(Int64Array::from(src)) as ArrayRef,
            ),
            ("_graphArDstIndex", Arc::new(Int64Array::from(dst))),
            (
                "since",
                Arc::new(Int64Array::from_iter_values(0..self.edges)),
            ),
        ])?)
    }
}

// -------------------------------------------------------------- the operations

struct Bench {
    graph: Graph,
    expected: Expected,
    vertex_info: VertexInfo,
    edge_info: EdgeInfo,
    /// One location for a graph: its clones share their threads.
    data: Location,
    out: Location,
    next: AtomicU64,
}

/// What a timed part gives to the check after it: `true` is the right answer.
type Check<'a> = Box<dyn FnOnce() -> Result<bool> + 'a>;

impl Bench {
    fn edges(&self, base: &Location) -> Result<EdgeReader> {
        Ok(EdgeReader::open(
            self.edge_info.clone(),
            base.clone(),
            &LIST,
        )?)
    }

    fn read_edges(&self, base: &Location) -> Result<(i64, i64)> {
        let (count, sum) = (AtomicI64::new(0), AtomicI64::new(0));
        self.edges(base)?
            .for_each_batch(&LIST, &["since"], None, |_, edges| {
                let [src, dst, since] =
                    [0, 1, 2].map(|c| edges.column(c).as_primitive::<Int64Type>().values());
                let terms = src.iter().zip(dst).zip(since);
                let terms = terms.map(|((&s, &d), &e)| edge_term(s, d, e));
                sum.fetch_add(terms.fold(0, i64::wrapping_add), Relaxed);
                count.fetch_add(edges.num_rows() as i64, Relaxed);
                Ok(())
            })?;
        Ok((count.into_inner(), sum.into_inner()))
    }

    fn vertex_sum(&self, base: &Location) -> Result<(i64, i64)> {
        let reader = VertexReader::open(self.vertex_info.clone(), base.clone())?;
        let (mut count, mut sum) = (0, 0i64);
        for batch in reader.select(&["id", "age", "name"], None)? {
            let index = batch.column(0).as_primitive::<Int64Type>();
            let id = batch.column(1).as_primitive::<Int64Type>();
            let age = batch.column(2).as_primitive::<Int32Type>();
            let name = batch.column(3).as_string_view();
            for i in 0..batch.num_rows() {
                let term = vertex_term(index.value(i), id.value(i), age.value(i), name.value(i));
                sum = sum.wrapping_add(term);
            }
            count += batch.num_rows() as i64;
        }
        Ok((count, sum))
    }

    fn vertices_right(&self, base: &Location) -> Result<bool> {
        Ok(self.vertex_sum(base)? == (self.graph.vertices, self.expected.vertex_sum))
    }

    fn edges_right(&self, base: &Location) -> Result<bool> {
        Ok(self.read_edges(base)? == (self.expected.edges, self.expected.edge_sum))
    }

    fn write_vertices(&self, base: &Location, people: &RecordBatch) -> Result<()> {
        VertexWriter::new(self.vertex_info.clone(), base.clone()).write_table(people)?;
        Ok(())
    }

    fn write_edges(&self, base: &Location, knows: &RecordBatch) -> Result<()> {
        EdgeWriter::new(self.edge_info.clone(), base.clone(), LIST)
            .write_table(knows, self.graph.vertices as u64)?;
        Ok(())
    }

    fn csr(&self) -> Result<Check<'_>> {
        let csr = self.edges(&self.data)?.read_csr_tables(&LIST)?;
        Ok(Box::new(move || {
            let mut sum = 0i64;
            for v in 0..self.graph.vertices {
                for &dst in csr.neighbors(v as u64).flatten() {
                    sum = sum.wrapping_add(csr_term(v, dst));
                }
            }
            let offsets = csr.offsets();
            let edges: usize = csr.tables().iter().map(RecordBatch::num_rows).sum();
            let whole = offsets.len() as i64 == self.graph.vertices + 1
                && offsets[0] == 0
                && offsets.last() == Some(&self.expected.edges)
                && edges as i64 == self.expected.edges;
            Ok(whole && sum == self.expected.csr_sum)
        }))
    }

    fn neighbors(&self) -> Result<Check<'_>> {
        let first = (self.next.fetch_add(1, Relaxed) as i64 * BATCH % POOL) as usize;
        let pool = first..first + BATCH as usize;
        let v = self.graph.vertices as u64;
        let wanted = pool.clone();
        let wanted = wanted.map(|i| scatter(i as u64 * (v / POOL as u64), v) as u64);
        let wanted: Vec<u64> = wanted.collect();
        let (offsets, found) = self.edges(&self.data)?.neighbors_of(&LIST, &wanted)?;
        Ok(Box::new(move || {
            let lists = offsets.windows(2);
            let lists = lists.map(|at| &found[at[0] as usize..at[1] as usize]);
            let lists = lists.map(|n| (n.len() as i64, n.iter().sum::<i64>()));
            Ok(lists.eq(self.expected.pool[pool].iter().copied()))
        }))
    }

    /// One count is too short for the clock, so a run is 100 of them.
    fn count(&self) -> Result<Check<'_>> {
        let mut right = true;
        for _ in 0..BATCH {
            right &= self.count_once()?;
        }
        Ok(Box::new(move || Ok(right)))
    }

    fn count_once(&self) -> Result<bool> {
        let vertices = VertexReader::open(self.vertex_info.clone(), self.data.clone())?;
        let edges = self.edges(&self.data)?.ask_edge_counts(&LIST)?;
        let mut total = 0;
        for part in 0..edges.vertex_chunk_count(&LIST) {
            total += edges.edge_count(&LIST, part)?.unwrap_or(0);
        }
        Ok((vertices.vertex_count() as i64, total as i64)
            == (self.graph.vertices, self.expected.edges))
    }

    /// A new place for one written dataset.
    fn place(&self) -> Result<Location> {
        let run = self.next.fetch_add(1, Relaxed);
        Ok(self.out.join(&format!("run{run}"))?)
    }
}

// --------------------------------------------------------------- the measuring

/// Runs `op` again and again for the warm-up and the measured time, the checks not counted.
fn measure<'a>(items: i64, reader: usize, time: u128, op: &dyn Fn() -> Result<Check<'a>>) -> bool {
    let (mut busy, mut runs, mut all_right) = (0, Vec::new(), true);
    while busy < time || runs.len() < 2 {
        let start = Instant::now();
        let check = op();
        let took = start.elapsed().as_micros().max(1);
        busy += took;
        let right = match check.and_then(|check| check()) {
            Ok(right) => right,
            Err(e) => {
                println!("error,{}", e.to_string().replace('\n', " "));
                false
            }
        };
        runs.push((took, right));
        if !right {
            all_right = false;
            break;
        }
    }
    let lines = runs
        .iter()
        .map(|(t, ok)| format!("run,{reader},{t},{items},{}\n", *ok as u8));
    print!("{}", lines.collect::<String>());
    all_right
}

fn setting<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

fn main() -> Result<()> {
    let op = std::env::args().nth(1).ok_or("which operation?")?;
    let started: f64 = setting("STARTED", 0.0);
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?;
    println!("startup,{}", ((now.as_secs_f64() - started) * 1e3).round());
    let vertices = setting("VERTICES", 10_000i64);
    let graph = Graph {
        vertices,
        edges: 10 * vertices,
    };
    let yml = setting("GRAPH", "/graph".to_string());
    let data = setting("DATA", "/data/reference/".to_string());
    let out = setting("OUT", "/data/rust/".to_string());
    let on_disk = !out.contains("://");
    // on a folder a write is done when the files are on the disk, in a store when
    // the store has said yes to all files
    let out = Location::from_path_or_url(&out)?;
    let out = if on_disk { out.durable() } else { out };
    let bench = Bench {
        expected: graph.expected(),
        graph,
        vertex_info: VertexInfo::load(format!("{yml}/person.vertex.yml"))?,
        edge_info: EdgeInfo::load(format!("{yml}/person_knows_person.edge.yml"))?,
        data: Location::from_path_or_url(data.split(',').next().unwrap_or(&data))?,
        out,
        next: AtomicU64::new(0),
    };
    if op == "generate" {
        bench.write_vertices(&bench.out, &bench.graph.people()?)?;
        bench.write_edges(&bench.out, &bench.graph.knows()?)?;
        return Ok(());
    }
    if op == "check" {
        // one dataset, or more with a comma between them
        for data in data.split(',') {
            let data = &Location::from_path_or_url(data)?;
            for (what, right) in [
                ("vertices", bench.vertices_right(data)),
                ("edges", bench.edges_right(data)),
            ] {
                match right {
                    Ok(right) => println!("check,{what},{}", if right { "right" } else { "WRONG" }),
                    Err(e) => println!("check,{what},FAILED: {}", e.to_string().replace('\n', " ")),
                }
            }
        }
        return Ok(());
    }

    let (items, table) = match op.as_str() {
        "write_vertices" => (bench.graph.vertices, Some(bench.graph.people()?)),
        "write_edges" => (bench.graph.edges, Some(bench.graph.knows()?)),
        "read_edges" | "csr" => (bench.graph.edges, None),
        "neighbors" => (BATCH, None),
        "count" => (BATCH, None),
        _ => return Err(format!("no operation {op}").into()),
    };
    let run = || -> Result<Check> {
        match (op.as_str(), &table) {
            ("read_edges", _) => {
                let got = bench.read_edges(&bench.data)?;
                let right = got == (bench.expected.edges, bench.expected.edge_sum);
                Ok(Box::new(move || Ok(right)))
            }
            ("csr", _) => bench.csr(),
            ("neighbors", _) => bench.neighbors(),
            ("count", _) => bench.count(),
            (_, Some(table)) => {
                let (place, vertices) = (bench.place()?, op == "write_vertices");
                if vertices {
                    bench.write_vertices(&place, table)?;
                } else {
                    bench.write_edges(&place, table)?;
                }
                let folder = on_disk.then(|| PathBuf::from(place.name("")));
                let bench = &bench;
                Ok(Box::new(move || {
                    let right = match vertices {
                        true => bench.vertices_right(&place)?,
                        false => bench.edges_right(&place)?,
                    };
                    if let Some(folder) = &folder {
                        fs::remove_dir_all(folder)?;
                    }
                    Ok(right)
                }))
            }
            _ => unreachable!(),
        }
    };
    let time = setting("SECONDS_TOTAL", 12) as u128 * 1_000_000;
    let readers = setting("READERS", 1usize);
    // a check is not Sync, the operation is: each reader has its own loop
    let right = std::thread::scope(|s| {
        let all: Vec<_> = (0..readers)
            .map(|r| {
                let run = &run;
                s.spawn(move || measure(items, r, time, run))
            })
            .collect();
        all.into_iter().all(|t| t.join().unwrap_or(false))
    });
    let status = fs::read_to_string("/proc/self/status")?;
    let peak = status
        .lines()
        .find_map(|l| l.strip_prefix("VmHWM:"))
        .unwrap_or("0 kB");
    println!("peak_kb,{}", peak.trim().trim_end_matches(" kB"));
    std::process::exit(if right { 0 } else { 1 })
}
