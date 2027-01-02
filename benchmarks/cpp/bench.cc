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

// The benchmark of the C++ library, see ../README.md.

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#include "arrow/api.h"

#include "graphar/api/arrow_reader.h"
#include "graphar/api/arrow_writer.h"
#include "graphar/api/info.h"
#include "graphar/reader_util.h"

namespace fs = std::filesystem;
using graphar::AdjListType;
using Table = std::shared_ptr<arrow::Table>;

static const AdjListType kList = AdjListType::ordered_by_source;
static const int64_t kMul = 1000003;
// The vertices the operation `neighbors` takes from, and how many at a time.
static const int64_t kPool = 1000;
static const int64_t kBatch = 100;

static void ok(const graphar::Status& s) {
  if (!s.ok())
    throw std::runtime_error(s.message());
}
static void ok(const arrow::Status& s) {
  if (!s.ok())
    throw std::runtime_error(s.ToString());
}
template <typename T>
static T get(graphar::Result<T> r) {
  ok(r.status());
  return std::move(r).value();
}
template <typename T>
static T get(arrow::Result<T> r) {
  ok(r.status());
  return std::move(r).ValueOrDie();
}

// ------------------------------------------------------------------ the graph

static uint64_t mix(uint64_t x) {
  x += 0x9E3779B97F4A7C15ULL;
  x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
  x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
  return x ^ (x >> 31);
}

// A vertex by its rank: rank 0 has the most edges.
static uint64_t rank(uint64_t h, uint64_t vertices) {
  uint64_t range = vertices >> (2 * __builtin_ctzll(h | 1 << 20));
  return ((h >> 32) * std::max<uint64_t>(range, 1)) >> 32;
}
static int64_t scatter(uint64_t rank, uint64_t vertices) {
  return static_cast<int64_t>(rank * 2654435761ULL % vertices);
}
static int32_t age(int64_t v) { return static_cast<int32_t>(mix(v) % 100); }

// Sums wrap around, as in the other languages.
static uint64_t edge_term(uint64_t src, uint64_t dst, uint64_t since) {
  return (src * kMul + dst) * (since + 1);
}
static uint64_t csr_term(uint64_t src, uint64_t dst) {
  return (src * kMul + dst) * (dst + 1);
}
static uint64_t vertex_term(uint64_t v, uint64_t id, int32_t age,
                            std::string_view name) {
  uint32_t hash = 0;
  for (char c : name)
    hash = hash * 31 + static_cast<uint32_t>(c);
  return (v + 1) * (id + static_cast<uint64_t>(age) * kMul +
                    static_cast<uint64_t>(static_cast<int32_t>(hash)));
}

struct Edge {
  uint64_t src_rank, dst_rank;
  int64_t src, dst;
};
static Edge edge(uint64_t e, uint64_t vertices) {
  uint64_t s = rank(mix(2 * e), vertices), d = rank(mix(2 * e + 1), vertices);
  return {s, d, scatter(s, vertices), scatter(d, vertices)};
}

using Sum = std::pair<int64_t, uint64_t>;  // how many, and their sum

// -------------------------------------------------------------- the operations

// The timed part of an operation returns its check, which is not timed.
using Check = std::function<bool()>;

class Bench {
 public:
  Bench(int64_t vertices, const std::string& yml, std::string data,
        std::string out)
      : vertices_(vertices),
        edges_(10 * vertices),
        data_(std::move(data)),
        out_(std::move(out)),
        pool_(kPool) {
    info_ = get(graphar::GraphInfo::Load(yml + "/bench.graph.yml"));
    person_ = info_->GetVertexInfo("person");
    knows_ = info_->GetEdgeInfo("person", "knows", "person");
    const uint64_t step = vertices_ / kPool;
    for (int64_t i = 0; i < edges_; i++) {
      Edge e = edge(i, vertices_);
      edge_sum_ += edge_term(e.src, e.dst, i);
      csr_sum_ += csr_term(e.src, e.dst);
      if (e.src_rank % step == 0 && e.src_rank / step < kPool) {
        auto& of = pool_[e.src_rank / step];
        of.first++;
        of.second += e.dst;
      }
    }
    for (int64_t v = 0; v < vertices_; v++)
      vertex_sum_ += vertex_term(v, v, age(v), "person_" + std::to_string(v));
  }

  // The tables the writers get.
  Table People() const {
    arrow::Int64Builder id;
    arrow::Int32Builder ages;
    arrow::StringBuilder name;
    for (int64_t v = 0; v < vertices_; v++) {
      ok(id.Append(v));
      ok(ages.Append(age(v)));
      ok(name.Append("person_" + std::to_string(v)));
    }
    return arrow::Table::Make(
        arrow::schema({arrow::field("id", arrow::int64()),
                       arrow::field("age", arrow::int32()),
                       arrow::field("name", arrow::utf8())}),
        {get(id.Finish()), get(ages.Finish()), get(name.Finish())});
  }
  Table Knows() const {
    std::vector<int64_t> src(edges_), dst(edges_), since(edges_);
    for (int64_t i = 0; i < edges_; i++) {
      Edge e = edge(i, vertices_);
      src[i] = e.src, dst[i] = e.dst, since[i] = i;
    }
    return EdgeTable(std::move(src), std::move(dst), std::move(since));
  }

  void WriteVertices(const std::string& base, const Table& people) const {
    auto writer =
        get(graphar::VertexPropertyWriter::Make(person_, base, Options()));
    ok(writer->WriteTable(people, 0));
    ok(writer->WriteVerticesNum(people->num_rows()));
  }

  // The writer takes the edges of one vertex chunk at a time, so the table is
  // parted by vertex chunk first.
  void WriteEdges(const std::string& base, const Table& knows) const {
    auto writer =
        get(graphar::EdgeChunkWriter::Make(knows_, base, kList, Options()));
    const int64_t size = knows_->GetSrcChunkSize();
    const int64_t parts = (vertices_ + size - 1) / size;
    const int64_t *src = Values(knows, 0), *dst = Values(knows, 1),
                  *since = Values(knows, 2);
    std::vector<int64_t> count(parts);
    for (int64_t i = 0; i < knows->num_rows(); i++)
      count[src[i] / size]++;
    std::vector<std::array<std::vector<int64_t>, 3>> part(parts);
    for (int64_t p = 0; p < parts; p++)
      for (auto& column : part[p])
        column.reserve(count[p]);
    for (int64_t i = 0; i < knows->num_rows(); i++) {
      auto& to = part[src[i] / size];
      to[0].push_back(src[i]);
      to[1].push_back(dst[i]);
      to[2].push_back(since[i]);
    }
    ok(writer->WriteVerticesNum(vertices_));
    for (int64_t p = 0; p < parts; p++) {
      auto table = EdgeTable(std::move(part[p][0]), std::move(part[p][1]),
                             std::move(part[p][2]));
      ok(writer->WriteEdgesNum(p, table->num_rows()));
      ok(writer->SortAndWriteTable(table, p, 0));
    }
  }

  Sum ReadEdges(const std::string& base) const {
    auto ends =
        get(graphar::AdjListArrowChunkReader::Make(knows_, kList, base));
    auto since = get(graphar::AdjListPropertyArrowChunkReader::Make(
        knows_, knows_->GetPropertyGroup("since"), kList, base));
    Sum sum{0, 0};
    do {
      auto a = get(get(ends->GetChunk())->CombineChunks());
      auto b = get(get(since->GetChunk())->CombineChunks());
      if (a->num_rows() != b->num_rows())
        throw std::runtime_error("edge and property chunks differ in rows");
      const int64_t *s = Values(a, 0), *d = Values(a, 1), *e = Values(b, 0);
      for (int64_t i = 0; i < a->num_rows(); i++)
        sum.second += edge_term(s[i], d[i], e[i]);
      sum.first += a->num_rows();
    } while (Next(ends.get()) && Next(since.get()));
    return sum;
  }

  Sum ReadVertices(const std::string& base) const {
    auto reader = get(graphar::VertexPropertyArrowChunkReader::Make(
        person_, person_->GetPropertyGroup("id"), base));
    Sum sum{0, 0};
    do {
      auto t = get(get(reader->GetChunk())->CombineChunks());
      const int64_t *v = Values(t, "_graphArVertexIndex"),
                    *id = Values(t, "id");
      auto ages = std::static_pointer_cast<arrow::Int32Array>(
          t->GetColumnByName("age")->chunk(0));
      auto names = t->GetColumnByName("name")->chunk(0);
      for (int64_t i = 0; i < t->num_rows(); i++) {
        std::string_view name =
            names->type_id() == arrow::Type::LARGE_STRING
                ? static_cast<arrow::LargeStringArray&>(*names).GetView(i)
                : static_cast<arrow::StringArray&>(*names).GetView(i);
        sum.second += vertex_term(v[i], id[i], ages->Value(i), name);
      }
      sum.first += t->num_rows();
    } while (Next(reader.get()));
    return sum;
  }

  // The offsets of every vertex and the destination of every edge, put
  // together from the chunks the two readers give.
  Check Csr() const {
    auto offsets = std::make_shared<std::vector<int64_t>>(1, 0);
    auto indices = std::make_shared<std::vector<int64_t>>();
    offsets->reserve(vertices_ + 1);
    indices->reserve(edges_);
    auto offset =
        get(graphar::AdjListOffsetArrowChunkReader::Make(knows_, kList, data_));
    do {
      auto chunk =
          std::static_pointer_cast<arrow::Int64Array>(get(offset->GetChunk()));
      const int64_t before = offsets->back();
      const int64_t rows = std::min<int64_t>(chunk->length() - 1,
                                             vertices_ - (offsets->size() - 1));
      for (int64_t i = 1; i <= rows; i++)
        offsets->push_back(before + chunk->Value(i));
    } while (Next(offset.get()));
    auto ends =
        get(graphar::AdjListArrowChunkReader::Make(knows_, kList, data_));
    do {
      auto table = get(ends->GetChunk());
      for (auto& piece : table->column(1)->chunks()) {
        auto values = std::static_pointer_cast<arrow::Int64Array>(piece);
        indices->insert(indices->end(), values->raw_values(),
                        values->raw_values() + values->length());
      }
    } while (Next(ends.get()));
    return [this, offsets, indices] {
      if (static_cast<int64_t>(offsets->size()) != vertices_ + 1 ||
          offsets->back() != edges_ ||
          static_cast<int64_t>(indices->size()) != edges_)
        return false;
      uint64_t sum = 0;
      for (int64_t v = 0; v < vertices_; v++)
        for (int64_t i = (*offsets)[v]; i < (*offsets)[v + 1]; i++)
          sum += csr_term(v, (*indices)[i]);
      return sum == csr_sum_;
    };
  }

  Check Neighbors() {
    const int64_t first = next_++ * kBatch % kPool;
    const uint64_t step = vertices_ / kPool;
    auto reader =
        get(graphar::AdjListArrowChunkReader::Make(knows_, kList, data_));
    auto found = std::make_shared<std::vector<std::vector<int64_t>>>(kBatch);
    for (int64_t i = 0; i < kBatch; i++) {
      const int64_t v = scatter((first + i) * step, vertices_);
      ok(reader->seek_src(v));
      // the rows from the first edge of v on, until another vertex begins
      bool more = true;
      while (more) {
        auto table = get(reader->GetChunk());
        for (int c = 0; more && c < table->column(0)->num_chunks(); c++) {
          auto src = std::static_pointer_cast<arrow::Int64Array>(
              table->column(0)->chunk(c));
          auto dst = std::static_pointer_cast<arrow::Int64Array>(
              table->column(1)->chunk(c));
          for (int64_t k = 0; k < src->length(); k++) {
            if (src->Value(k) != v) {
              more = false;
              break;
            }
            (*found)[i].push_back(dst->Value(k));
          }
        }
        more = more && Next(reader.get());
      }
    }
    return [this, first, found] {
      for (int64_t i = 0; i < kBatch; i++) {
        Sum sum{(*found)[i].size(), 0};
        for (int64_t dst : (*found)[i])
          sum.second += dst;
        if (sum != pool_[first + i])
          return false;
      }
      return true;
    };
  }

  // One count is too short for the clock, so a run is 100 of them.
  Check Count() const {
    bool right = true;
    for (int64_t i = 0; i < kBatch; i++)
      right &= CountOnce();
    return [right] { return right; };
  }
  bool CountOnce() const {
    const int64_t v = get(graphar::util::GetVertexNum(data_, person_));
    const int64_t size = knows_->GetSrcChunkSize();
    int64_t e = 0;
    for (int64_t part = 0; part * size < v; part++)
      e += get(graphar::util::GetEdgeNum(data_, knows_, kList, part));
    return v == vertices_ && e == edges_;
  }

  bool VerticesRight(const std::string& base) const {
    return ReadVertices(base) == Sum{vertices_, vertex_sum_};
  }
  bool EdgesRight(const std::string& base) const {
    return ReadEdges(base) == Sum{edges_, edge_sum_};
  }

  std::string Place() { return out_ + "run" + std::to_string(next_++) + "/"; }
  int64_t places() const { return next_; }
  int64_t vertices() const { return vertices_; }
  int64_t edges() const { return edges_; }
  const std::string& data() const { return data_; }
  const std::string& out() const { return out_; }

 private:
  // ZSTD, the default of the library's own options; without options it writes
  // uncompressed files.
  static std::shared_ptr<graphar::WriterOptions> Options() {
    graphar::WriterOptions::ParquetOptionBuilder builder;
    builder.compression(arrow::Compression::ZSTD);
    return builder.build();
  }
  template <typename Reader>
  static bool Next(Reader* reader) {
    auto status = reader->next_chunk();
    if (status.IsIndexError())
      return false;  // the last chunk was read
    ok(status);
    return true;
  }
  static const int64_t* Values(const Table& t, int column) {
    return std::static_pointer_cast<arrow::Int64Array>(
               t->column(column)->chunk(0))
        ->raw_values();
  }
  static const int64_t* Values(const Table& t, const std::string& name) {
    return Values(t, t->schema()->GetFieldIndex(name));
  }
  static Table EdgeTable(std::vector<int64_t> src, std::vector<int64_t> dst,
                         std::vector<int64_t> since) {
    const int64_t rows = src.size();
    auto column = [rows](std::vector<int64_t> values) {
      return std::make_shared<arrow::Int64Array>(
          rows, arrow::Buffer::FromVector(std::move(values)));
    };
    return arrow::Table::Make(
        arrow::schema({arrow::field("_graphArSrcIndex", arrow::int64()),
                       arrow::field("_graphArDstIndex", arrow::int64()),
                       arrow::field("since", arrow::int64())}),
        {column(std::move(src)), column(std::move(dst)),
         column(std::move(since))});
  }

  const int64_t vertices_, edges_;
  const std::string data_, out_;
  std::shared_ptr<graphar::GraphInfo> info_;
  std::shared_ptr<graphar::VertexInfo> person_;
  std::shared_ptr<graphar::EdgeInfo> knows_;
  uint64_t edge_sum_ = 0, csr_sum_ = 0, vertex_sum_ = 0;
  std::vector<Sum> pool_;
  std::atomic<int64_t> next_{0};
};

static bool remote(const std::string& place) {
  return place.find("://") != std::string::npos;
}

// On a folder a write is done when the files are on the disk.
static void sync_file(const fs::path& path) {
  int fd = open(path.c_str(), O_RDONLY);
  if (fd < 0 || fsync(fd) != 0)
    throw std::runtime_error("cannot sync " + path.string());
  close(fd);
}
// 32 at the same time, as the disk is quicker then.
static void sync_all(const fs::path& path) {
  std::vector<fs::path> all{path};
  for (auto& entry : fs::recursive_directory_iterator(path))
    all.push_back(entry.path());
  std::atomic<size_t> next{0};
  std::vector<std::future<void>> threads;
  for (int t = 0; t < 32; ++t)
    threads.push_back(std::async(std::launch::async, [&] {
      for (size_t i; (i = next++) < all.size();)
        sync_file(all[i]);
    }));
  for (auto& t : threads)
    t.get();
}

// --------------------------------------------------------------- the measuring

// Runs `op` again and again for the warm-up and the measured time, the checks
// not counted.
static bool measure(int64_t items, int reader, int64_t time,
                    const std::function<Check()>& op) {
  int64_t busy = 0, runs = 0;
  std::string lines;
  bool right = true;
  while (right && (busy < time || runs < 2)) {
    auto start = std::chrono::steady_clock::now();
    int64_t took = 0;
    auto stop = [&] {
      took = std::chrono::duration_cast<std::chrono::microseconds>(
                 std::chrono::steady_clock::now() - start)
                 .count();
    };
    try {
      Check check = op();
      stop();
      right = check();
    } catch (const std::exception& e) {
      if (took == 0)
        stop();
      right = false;
      std::string what = e.what();
      std::replace(what.begin(), what.end(), '\n', ' ');
      lines += "error," + what + "\n";
    }
    took = std::max<int64_t>(took, 1);
    busy += took;
    runs++;
    lines += "run," + std::to_string(reader) + "," + std::to_string(took) +
             "," + std::to_string(items) + "," + (right ? "1" : "0") + "\n";
  }
  std::cout << lines << std::flush;
  return right;
}

static std::string setting(const char* name, const std::string& otherwise) {
  const char* value = std::getenv(name);
  return value ? value : otherwise;
}

static int run(const std::string& op) {
  const double started = std::stod(setting("STARTED", "0"));
  const double now = std::chrono::duration<double>(
                         std::chrono::system_clock::now().time_since_epoch())
                         .count();
  std::cout << "startup," << static_cast<int64_t>((now - started) * 1e3)
            << std::endl;
  Bench bench(std::stoll(setting("VERTICES", "10000")),
              setting("GRAPH", "/graph"), setting("DATA", "/data/reference/"),
              setting("OUT", "/data/cpp/"));
  if (op == "generate") {
    bench.WriteVertices(bench.out(), bench.People());
    bench.WriteEdges(bench.out(), bench.Knows());
    return 0;
  }
  if (op == "check") {
    for (bool vertices : {true, false}) {
      std::string answer;
      try {
        answer = (vertices ? bench.VerticesRight(bench.data())
                           : bench.EdgesRight(bench.data()))
                     ? "right"
                     : "WRONG";
      } catch (const std::exception& e) {
        answer = std::string("FAILED: ") + e.what();
        std::replace(answer.begin(), answer.end(), '\n', ' ');
      }
      std::cout << "check," << (vertices ? "vertices," : "edges,") << answer
                << std::endl;
    }
    return 0;
  }

  int64_t items;
  std::function<Check()> timed;
  if (op == "read_edges") {
    items = bench.edges();
    timed = [&bench]() -> Check {
      bool right = bench.EdgesRight(bench.data());
      return [right] { return right; };
    };
  } else if (op == "csr") {
    items = bench.edges();
    timed = [&bench] { return bench.Csr(); };
  } else if (op == "neighbors") {
    items = kBatch;
    timed = [&bench] { return bench.Neighbors(); };
  } else if (op == "count") {
    items = kBatch;
    timed = [&bench] { return bench.Count(); };
  } else if (op == "write_vertices" || op == "write_edges") {
    const bool vertices = op == "write_vertices";
    items = vertices ? bench.vertices() : bench.edges();
    Table table = vertices ? bench.People() : bench.Knows();
    timed = [&bench, vertices, table]() -> Check {
      const std::string place = bench.Place();
      const bool folder = !remote(place);
      if (vertices)
        bench.WriteVertices(place, table);
      else
        bench.WriteEdges(place, table);
      // The library cannot read from S3 and HDFS yet (issue 1000), there
      // run.sh lets another language read what was written.
      if (!folder)
        return [] { return true; };
      sync_all(place);
      return [&bench, vertices, place] {
        const bool right =
            vertices ? bench.VerticesRight(place) : bench.EdgesRight(place);
        fs::remove_all(place);
        return right;
      };
    };
  } else {
    throw std::runtime_error("no operation " + op);
  }

  const int64_t time = std::stoll(setting("SECONDS_TOTAL", "12")) * 1000000;
  std::vector<std::thread> threads;
  std::atomic<bool> right{true};
  for (int r = 0; r < std::stoi(setting("READERS", "1")); r++)
    threads.emplace_back([&, r] {
      if (!measure(items, r, time, timed))
        right = false;
    });
  for (auto& t : threads)
    t.join();
  if (op.rfind("write", 0) == 0 && remote(bench.out()))
    std::cout << "read_back," << bench.places() << std::endl;
  std::ifstream status("/proc/self/status");
  for (std::string word; status >> word;)
    if (word == "VmHWM:" && status >> word)
      std::cout << "peak_kb," << word << std::endl;
  return right ? 0 : 1;
}

int main(int argc, char** argv) {
  int code = 2;
  const bool s3 = setting("OUT", "").rfind("s3:", 0) == 0;
  try {
    if (argc < 2)
      throw std::runtime_error("which operation?");
    if (s3)
      ok(graphar::InitializeS3());
    code = run(argv[1]);
  } catch (const std::exception& e) { std::cerr << e.what() << std::endl; }
  if (s3)
    ok(graphar::FinalizeS3());
  return code;
}
