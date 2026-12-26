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
#   docker build -f benchmarks/java/Dockerfile -t graphar-bench-java .
FROM maven:3.9-eclipse-temurin-11 AS build
COPY maven-projects /graphar
WORKDIR /graphar
RUN mvn --no-transfer-progress -B -q install -am \
        -pl reader,writer,io-parquet,storage-local,storage-s3 \
        -DskipTests -Dspotless.check.skip=true -Dmaven.javadoc.skip=true
COPY benchmarks/java /bench
WORKDIR /bench
RUN mvn --no-transfer-progress -B -q package

FROM eclipse-temurin:11-jre
COPY --from=build /bench/target/bench.jar /bench/target/dependency/*.jar /bench/
COPY benchmarks/graph /graph
ENV HEAP=1g
ENTRYPOINT ["sh", "-c", "exec java -Xmx$HEAP -cp '/bench/*' Bench \"$@\"", "bench"]
