# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Build from the root of the repository:
#   docker build -f benchmarks/cpp/Dockerfile -t graphar-bench-cpp .
FROM ubuntu:24.04 AS arrow
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates wget \
    && wget -q https://packages.apache.org/artifactory/arrow/ubuntu/apache-arrow-apt-source-latest-noble.deb \
    && apt-get install -y --no-install-recommends ./apache-arrow-apt-source-latest-noble.deb \
    && rm apache-arrow-apt-source-latest-noble.deb \
    && apt-get update

FROM arrow AS build
RUN apt-get install -y --no-install-recommends \
        cmake g++ ninja-build libssl-dev libcurl4-openssl-dev \
        libarrow-dev=22.0.0-1 libarrow-dataset-dev=22.0.0-1 libarrow-acero-dev=22.0.0-1 \
        libarrow-compute-dev=22.0.0-1 libparquet-dev=22.0.0-1
COPY cpp /graphar/cpp
RUN cmake -G Ninja -S /graphar/cpp -B /graphar/build -DCMAKE_BUILD_TYPE=Release \
        -DCMAKE_INSTALL_PREFIX=/usr/local \
    && ninja -C /graphar/build install
COPY benchmarks/cpp /bench
RUN cmake -G Ninja -S /bench -B /bench/build -DCMAKE_BUILD_TYPE=Release \
    && ninja -C /bench/build install

FROM arrow
RUN apt-get install -y --no-install-recommends openjdk-11-jre-headless \
        libarrow2200=22.0.0-1 libarrow-dataset2200=22.0.0-1 libarrow-acero2200=22.0.0-1 \
        libarrow-compute2200=22.0.0-1 libparquet2200=22.0.0-1 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/lib/libgraphar* /usr/local/lib/
COPY --from=build /usr/local/bin/bench /usr/local/bin/bench
RUN ldconfig
# Arrow reads HDFS through libhdfs, that is Hadoop's client and Java
COPY --from=apache/hadoop:3.4.3 /opt/hadoop/share/hadoop/common /opt/hadoop/share/hadoop/common
COPY --from=apache/hadoop:3.4.3 /opt/hadoop/share/hadoop/hdfs /opt/hadoop/share/hadoop/hdfs
COPY --from=apache/hadoop:3.4.3 /opt/hadoop/lib/native/libhdfs.so* /opt/hadoop/lib/native/
ENV HADOOP_HOME=/opt/hadoop JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
RUN find /opt/hadoop/share/hadoop -name '*.jar' | tr '\n' ':' > /opt/hadoop/classpath
COPY benchmarks/graph /graph
ENTRYPOINT ["sh", "-c", "CLASSPATH=$(cat /opt/hadoop/classpath) exec bench \"$@\"", "bench"]
