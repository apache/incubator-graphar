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
#   docker build -f benchmarks/spark/Dockerfile -t graphar-bench-spark .
FROM maven:3.9-eclipse-temurin-11 AS build
COPY maven-projects /graphar
WORKDIR /graphar/spark
RUN mvn --no-transfer-progress -B -q package -P datasources-35 \
        -DskipTests -Dspotless.check.skip=true -Dmaven.javadoc.skip=true
COPY benchmarks/spark /bench
WORKDIR /bench
RUN mkdir -p lib \
    && cp /graphar/spark/graphar/target/graphar-commons-*-shaded.jar lib/graphar.jar \
    && mvn --no-transfer-progress -B -q package \
    && mvn --no-transfer-progress -B -q dependency:copy -DoutputDirectory=target/s3 \
        -Dartifact=org.apache.hadoop:hadoop-aws:3.3.4 \
    && mvn --no-transfer-progress -B -q dependency:copy -DoutputDirectory=target/s3 \
        -Dartifact=com.amazonaws:aws-java-sdk-bundle:1.12.262

FROM apache/spark:3.5.1-scala2.12-java11-ubuntu
USER root
COPY --from=build /bench/target/bench.jar /bench/lib/graphar.jar /bench/
COPY --from=build /bench/target/s3/*.jar /opt/spark/jars/
COPY benchmarks/graph /graph
COPY benchmarks/spark/log4j2.properties /opt/spark/conf/
ENV HEAP=1g
ENTRYPOINT ["sh", "-c", "exec /opt/spark/bin/spark-submit --master 'local[*]' --driver-memory $HEAP --conf spark.ui.enabled=false --jars /bench/graphar.jar --class Bench /bench/bench.jar \"$@\"", "bench"]
