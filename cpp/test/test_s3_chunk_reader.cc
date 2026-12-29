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

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <sstream>
#include <stdexcept>
#include <string>
#include <thread>  // NOLINT
#include <unordered_map>
#include <utility>
#include <vector>

#include "arrow/api.h"
#include "arrow/util/config.h"

#include <catch2/catch_test_macros.hpp>
#include "./util.h"
#include "graphar/api/arrow_reader.h"
#include "graphar/filesystem.h"
#include "graphar/graph_info.h"

namespace graphar {

namespace {

std::string ToLower(std::string value) {
  for (char& c : value) {
    if (c >= 'A' && c <= 'Z') {
      c = static_cast<char>(c - 'A' + 'a');
    }
  }
  return value;
}

std::string GetHeader(const std::string& request, const std::string& name) {
  std::string lower_request = ToLower(request);
  std::string needle = "\r\n" + name + ":";
  size_t pos = lower_request.find(needle);
  if (pos == std::string::npos) {
    return "";
  }
  pos += needle.size();
  size_t end = request.find("\r\n", pos);
  if (end == std::string::npos) {
    end = request.size();
  }
  std::string value = request.substr(pos, end - pos);
  size_t start = value.find_first_not_of(" \t");
  if (start == std::string::npos) {
    return "";
  }
  value.erase(0, start);
  while (!value.empty() && (value.back() == ' ' || value.back() == '\t')) {
    value.pop_back();
  }
  return value;
}

std::string UrlDecode(const std::string& input) {
  std::string output;
  output.reserve(input.size());
  for (size_t i = 0; i < input.size(); ++i) {
    if (input[i] == '%' && i + 2 < input.size()) {
      char hex[3] = {input[i + 1], input[i + 2], '\0'};
      char decoded = static_cast<char>(std::strtol(hex, nullptr, 16));
      output.push_back(decoded);
      i += 2;
    } else {
      output.push_back(input[i]);
    }
  }
  return output;
}

bool SendAll(int fd, const std::string& data) {
  size_t sent = 0;
  while (sent < data.size()) {
    ssize_t n = send(fd, data.data() + sent, data.size() - sent, 0);
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (n <= 0) {
      return false;
    }
    sent += static_cast<size_t>(n);
  }
  return true;
}

bool ReadRequest(int fd, std::string* request) {
  char buffer[4096];
  while (request->find("\r\n\r\n") == std::string::npos) {
    ssize_t n = recv(fd, buffer, sizeof(buffer), 0);
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (n <= 0) {
      return false;
    }
    request->append(buffer, static_cast<size_t>(n));
    if (request->size() > 128 * 1024) {
      return false;
    }
  }
  return true;
}

bool ParseRange(const std::string& header, size_t size, size_t* start,
                size_t* end) {
  if (header.compare(0, 6, "bytes=") != 0) {
    return false;
  }
  std::string spec = header.substr(6);
  size_t comma = spec.find(',');
  if (comma != std::string::npos) {
    spec = spec.substr(0, comma);
  }
  size_t dash = spec.find('-');
  if (dash == std::string::npos) {
    return false;
  }
  std::string first = spec.substr(0, dash);
  std::string last = spec.substr(dash + 1);
  if (first.empty()) {
    size_t suffix = std::strtoull(last.c_str(), nullptr, 10);
    if (suffix == 0 || size == 0) {
      return false;
    }
    *start = suffix >= size ? 0 : size - suffix;
    *end = size - 1;
  } else {
    *start = std::strtoull(first.c_str(), nullptr, 10);
    *end = last.empty()
               ? size - 1
               : static_cast<size_t>(std::strtoull(last.c_str(), nullptr, 10));
  }
  if (size == 0 || *start >= size) {
    return false;
  }
  if (*end >= size) {
    *end = size - 1;
  }
  return *start <= *end;
}

class MiniS3Server {
 public:
  MiniS3Server(std::string root, std::string bucket)
      : root_(std::move(root)), bucket_(std::move(bucket)) {
    listen_fd_ = socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
      throw std::runtime_error("failed to create socket");
    }
    int one = 1;
    setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
    sockaddr_in addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    addr.sin_port = 0;
    if (bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) !=
            0 ||
        listen(listen_fd_, 16) != 0) {
      close(listen_fd_);
      throw std::runtime_error("failed to bind or listen");
    }
    socklen_t addr_len = sizeof(addr);
    if (getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&addr),
                    &addr_len) != 0) {
      close(listen_fd_);
      throw std::runtime_error("failed to read listening port");
    }
    port_ = ntohs(addr.sin_port);
    thread_ = std::thread([this] { Loop(); });
  }

  ~MiniS3Server() {
    stop_.store(true);
    if (thread_.joinable()) {
      thread_.join();
    }
    close(listen_fd_);
  }

  int port() const { return port_; }

  void AddFile(const std::string& key, std::string content) {
    files_[key] = std::move(content);
  }

 private:
  void Loop() {
    while (!stop_.load()) {
      fd_set read_fds;
      FD_ZERO(&read_fds);
      FD_SET(listen_fd_, &read_fds);
      timeval timeout;
      timeout.tv_sec = 0;
      timeout.tv_usec = 100 * 1000;
      int ready = select(listen_fd_ + 1, &read_fds, nullptr, nullptr, &timeout);
      if (ready <= 0) {
        continue;
      }
      int client = accept(listen_fd_, nullptr, nullptr);
      if (client < 0) {
        continue;
      }
#ifdef SO_NOSIGPIPE
      int one = 1;
      setsockopt(client, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
#endif
      HandleClient(client);
      close(client);
    }
  }

  void SendResponse(int fd, bool head_only, int status,
                    const std::string& content_type, const std::string& body,
                    size_t content_length, const std::string& content_range) {
    const char* reason = "Error";
    if (status == 200) {
      reason = "OK";
    } else if (status == 206) {
      reason = "Partial Content";
    } else if (status == 404) {
      reason = "Not Found";
    }
    std::ostringstream headers;
    headers << "HTTP/1.1 " << status << " " << reason << "\r\n";
    headers << "Content-Type: " << content_type << "\r\n";
    headers << "Accept-Ranges: bytes\r\n";
    headers << "ETag: \"mock-etag\"\r\n";
    headers << "Last-Modified: Wed, 01 Jan 2025 00:00:00 GMT\r\n";
    headers << "Content-Length: " << content_length << "\r\n";
    if (!content_range.empty()) {
      headers << "Content-Range: " << content_range << "\r\n";
    }
    headers << "Connection: close\r\n\r\n";
    std::string response = headers.str();
    if (!head_only) {
      response += body;
    }
    SendAll(fd, response);
  }

  void HandleClient(int fd) {
    std::string request;
    if (!ReadRequest(fd, &request)) {
      return;
    }
    size_t line_end = request.find("\r\n");
    std::istringstream request_line(request.substr(0, line_end));
    std::string method;
    std::string target;
    request_line >> method >> target;
    bool head_only = method == "HEAD";

    std::string path = target;
    std::string query;
    size_t query_start = target.find('?');
    if (query_start != std::string::npos) {
      path = target.substr(0, query_start);
      query = target.substr(query_start + 1);
    }

    if (query.find("location") != std::string::npos) {
      std::string body =
          "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          "<LocationConstraint xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/"
          "\">us-east-1</LocationConstraint>";
      SendResponse(fd, head_only, 200, "application/xml", body, body.size(),
                   "");
      return;
    }

    std::string relative = UrlDecode(path);
    if (!relative.empty() && relative[0] == '/') {
      relative.erase(0, 1);
    }
    std::string key;
    std::string bucket_prefix = bucket_ + "/";
    if (relative == bucket_) {
      key = "";
    } else if (relative.compare(0, bucket_prefix.size(), bucket_prefix) == 0) {
      key = relative.substr(bucket_prefix.size());
    } else {
      key = relative;
    }

    std::string data;
    bool found = false;
    auto it = files_.find(key);
    if (it != files_.end()) {
      data = it->second;
      found = true;
    } else if (!key.empty()) {
      std::ifstream file(root_ + "/" + key, std::ios::binary);
      if (file.good()) {
        data.assign((std::istreambuf_iterator<char>(file)),
                    std::istreambuf_iterator<char>());
        found = true;
      }
    }
    if (!found) {
      std::string body =
          "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
          "<Error><Code>NoSuchKey</Code><Message>The specified key does not "
          "exist.</Message><Key>" +
          key + "</Key></Error>";
      SendResponse(fd, head_only, 404, "application/xml", body, body.size(),
                   "");
      return;
    }

    size_t start = 0;
    size_t end = data.size() == 0 ? 0 : data.size() - 1;
    std::string range_header = GetHeader(request, "range");
    if (!range_header.empty() &&
        ParseRange(range_header, data.size(), &start, &end)) {
      std::string chunk = data.substr(start, end - start + 1);
      std::string content_range = "bytes " + std::to_string(start) + "-" +
                                  std::to_string(end) + "/" +
                                  std::to_string(data.size());
      SendResponse(fd, head_only, 206, "application/octet-stream", chunk,
                   chunk.size(), content_range);
      return;
    }
    SendResponse(fd, head_only, 200, "application/octet-stream", data,
                 data.size(), "");
  }

  std::string root_;
  std::string bucket_;
  std::unordered_map<std::string, std::string> files_;
  int listen_fd_ = -1;
  int port_ = 0;
  std::atomic<bool> stop_{false};
  std::thread thread_;
};

class S3InitializationGuard {
 public:
  S3InitializationGuard() {
    setenv("AWS_ACCESS_KEY_ID", "test", 1);
    setenv("AWS_SECRET_ACCESS_KEY", "test", 1);
    setenv("AWS_EC2_METADATA_DISABLED", "true", 1);
    initialized_ = InitializeS3().ok();
  }

  ~S3InitializationGuard() {
    if (initialized_) {
      FinalizeS3();
    }
  }

  bool initialized() const { return initialized_; }

 private:
  bool initialized_ = false;
};

std::string S3Prefix(const std::string& scheme, int port) {
  return scheme + "://graphar-test/?endpoint_override=127.0.0.1:" +
         std::to_string(port) + "&scheme=http&region=us-east-1";
}

}  // namespace

TEST_CASE_METHOD(GlobalFixture, "ReadChunksFromS3") {
#if !defined(ARROW_S3) || defined(GRAPHAR_ARROW_S3_DISABLED)
  SKIP("S3 support is not available in this build");
#else
  S3InitializationGuard s3_guard;
  REQUIRE(s3_guard.initialized());

  MiniS3Server server(test_data_dir + "/ldbc_sample/parquet", "graphar-test");
  std::string s3_prefix = S3Prefix("s3", server.port());
  std::string s3a_prefix = S3Prefix("s3a", server.port());
  std::string s3n_prefix = S3Prefix("s3n", server.port());
  std::string local_prefix = test_data_dir + "/ldbc_sample/parquet/";

  for (const std::string& scheme : {"s3", "s3a", "s3n"}) {
    server.AddFile(
        "ldbc_sample_" + scheme + "_explicit.graph.yml",
        "name: ldbc_sample\nprefix: " + S3Prefix(scheme, server.port()) +
            "\nvertices:\n  - person.vertex.yml\nedges:\n"
            "  - person_knows_person.edge.yml\nversion: gar/v1\n");
  }

  // Load the graph metadata from S3. Without an explicit prefix in the YAML,
  // GraphInfo uses PathToDirectory of the YAML URI as its prefix; verify the
  // query parameters survive for every S3 scheme and that chunks can be read
  // through the resulting GraphInfo.
  for (const std::string& scheme : {"s3", "s3a", "s3n"}) {
    const std::string query =
        "endpoint_override=127.0.0.1:" + std::to_string(server.port()) +
        "&scheme=http&region=us-east-1";
    const std::vector<std::string> yaml_names = {
        "ldbc_sample.graph.yml",
        "ldbc_sample_" + scheme + "_explicit.graph.yml"};
    for (const std::string& yaml_name : yaml_names) {
      const std::string yaml_uri =
          scheme + "://graphar-test/" + yaml_name + "?" + query;
      auto maybe_info = GraphInfo::Load(yaml_uri);
      INFO("Loading " << yaml_uri << ": " << maybe_info.status().message());
      REQUIRE(maybe_info.status().ok());
      auto info = maybe_info.value();
      REQUIRE(info->GetPrefix() == S3Prefix(scheme, server.port()));

      auto s3_vertex_info = info->GetVertexInfo("person");
      REQUIRE(s3_vertex_info != nullptr);
      auto v_pg = s3_vertex_info->GetPropertyGroup("id");
      REQUIRE(v_pg != nullptr);
      auto maybe_v_reader = VertexPropertyArrowChunkReader::Make(
          s3_vertex_info, v_pg, info->GetPrefix());
      REQUIRE(maybe_v_reader.status().ok());
      auto v_reader = maybe_v_reader.value();
      REQUIRE(v_reader->GetChunkNum() == 10);
      auto v_chunk = v_reader->GetChunk(GetChunkVersion::V1);
      REQUIRE(!v_chunk.has_error());
      REQUIRE(v_chunk.value()->num_rows() == 100);

      auto s3_edge_info = info->GetEdgeInfo("person", "knows", "person");
      REQUIRE(s3_edge_info != nullptr);
      auto maybe_e_reader = AdjListArrowChunkReader::Make(
          s3_edge_info, AdjListType::ordered_by_source, info->GetPrefix());
      REQUIRE(maybe_e_reader.status().ok());
      auto e_reader = maybe_e_reader.value();
      auto e_chunk = e_reader->GetChunk();
      REQUIRE(!e_chunk.has_error());
      REQUIRE(e_chunk.value()->num_rows() == 667);
    }
  }

  auto maybe_graph_info = GraphInfo::Load(
      test_data_dir + "/ldbc_sample/parquet/ldbc_sample.graph.yml");
  REQUIRE(maybe_graph_info.status().ok());
  auto graph_info = maybe_graph_info.value();
  auto vertex_info = graph_info->GetVertexInfo("person");
  REQUIRE(vertex_info != nullptr);
  auto edge_info = graph_info->GetEdgeInfo("person", "knows", "person");
  REQUIRE(edge_info != nullptr);

  {
    auto v_pg = vertex_info->GetPropertyGroup("id");
    REQUIRE(v_pg != nullptr);
    auto maybe_reader =
        VertexPropertyArrowChunkReader::Make(vertex_info, v_pg, s3a_prefix);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    REQUIRE(reader->GetChunkNum() == 10);
    auto result = reader->GetChunk(GetChunkVersion::V1);
    REQUIRE(!result.has_error());
    REQUIRE(result.value()->num_rows() == 100);
    REQUIRE(reader->seek(100).ok());
    result = reader->GetChunk(GetChunkVersion::V1);
    REQUIRE(!result.has_error());
    REQUIRE(result.value()->num_rows() == 100);
  }

  {
    auto maybe_reader = AdjListArrowChunkReader::Make(
        edge_info, AdjListType::ordered_by_source, s3_prefix);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    auto result = reader->GetChunk();
    REQUIRE(!result.has_error());
    REQUIRE(result.value()->num_rows() == 667);
    REQUIRE(reader->seek_src(100).ok());
    result = reader->GetChunk();
    REQUIRE(!result.has_error());
    REQUIRE(result.value()->num_rows() == 644);

    std::vector<IdType> vids = {0, 100, 301};
    auto expected_reader =
        AdjListArrowChunkReader::Make(edge_info, AdjListType::ordered_by_source,
                                      local_prefix)
            .value();
    auto expected_neighbors = expected_reader->GetNeighbors(vids);
    REQUIRE(expected_neighbors.status().ok());
    auto neighbors = reader->GetNeighbors(vids);
    REQUIRE(neighbors.status().ok());
    REQUIRE(neighbors.value() == expected_neighbors.value());

    AdjListArrowChunkReader copy(*reader);
    REQUIRE(copy.seek_src(900).ok());
    auto copy_chunk = copy.GetChunk();
    REQUIRE(!copy_chunk.has_error());
    REQUIRE(copy_chunk.value()->num_rows() == 4);

    auto assigned_reader =
        AdjListArrowChunkReader::Make(edge_info, AdjListType::ordered_by_source,
                                      local_prefix)
            .value();
    *assigned_reader = *reader;
    REQUIRE(assigned_reader->seek_src(900).ok());
    auto assigned_chunk = assigned_reader->GetChunk();
    REQUIRE(!assigned_chunk.has_error());
    REQUIRE(assigned_chunk.value()->num_rows() == 4);
  }

  {
    auto maybe_reader = AdjListOffsetArrowChunkReader::Make(
        edge_info, AdjListType::ordered_by_source, s3n_prefix);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    auto expected_reader =
        AdjListOffsetArrowChunkReader::Make(
            edge_info, AdjListType::ordered_by_source, local_prefix)
            .value();
    auto degrees = reader->GetDegrees(0, 3);
    REQUIRE(degrees.status().ok());
    auto expected_degrees = expected_reader->GetDegrees(0, 3);
    REQUIRE(expected_degrees.status().ok());
    REQUIRE(degrees.value() == expected_degrees.value());
  }

  {
    auto e_pg = edge_info->GetPropertyGroup("creationDate");
    REQUIRE(e_pg != nullptr);
    auto maybe_reader = AdjListPropertyArrowChunkReader::Make(
        edge_info, e_pg, AdjListType::ordered_by_source, s3_prefix);
    REQUIRE(maybe_reader.status().ok());
    auto reader = maybe_reader.value();
    auto result = reader->GetChunk();
    REQUIRE(!result.has_error());
    REQUIRE(result.value()->num_rows() == 667);
    REQUIRE(reader->seek_src(100).ok());
    result = reader->GetChunk();
    REQUIRE(!result.has_error());
    REQUIRE(result.value()->num_rows() == 644);

    AdjListPropertyArrowChunkReader copy(*reader);
    REQUIRE(copy.seek_src(900).ok());
    auto copy_chunk = copy.GetChunk();
    REQUIRE(!copy_chunk.has_error());
    REQUIRE(copy_chunk.value()->num_rows() == 4);

    auto assigned_reader =
        AdjListPropertyArrowChunkReader::Make(
            edge_info, e_pg, AdjListType::ordered_by_source, local_prefix)
            .value();
    *assigned_reader = *reader;
    REQUIRE(assigned_reader->seek_src(900).ok());
    auto assigned_chunk = assigned_reader->GetChunk();
    REQUIRE(!assigned_chunk.has_error());
    REQUIRE(assigned_chunk.value()->num_rows() == 4);
  }
#endif
}

}  // namespace graphar
