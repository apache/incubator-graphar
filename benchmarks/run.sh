#!/usr/bin/env bash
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

# Runs the benchmark of every language in its container, see README.md.
# Every setting can be given as --name value.
set -euo pipefail
cd "$(dirname "$0")"

CONTAINER=${CONTAINER:-docker}      # the program that runs containers
store=disk                          # disk, local-s3, local-hdfs or all
languages="cpp java spark rust"
operations="write_vertices write_edges read_edges csr neighbors count"
sf=0.01                             # scale factor, 1 = 1000000 vertices
warmup=3                            # seconds, not in the numbers
seconds=10                          # seconds that are measured
repeats=3
readers=1                           # threads that run the operation at once
memory=8192                         # MiB for the container of a language
half=$(($(nproc) / 2))
cpus=0-$((half > 1 ? half - 1 : 0))               # cores of a language
store_cpus=$half-$(($(nproc) - 1))  # cores of the store, never shared
build=yes                           # build the images first
results=results

while [ $# -gt 0 ]; do
  name=${1#--}
  name=${name//-/_}
  case $name in
    store | languages | operations | sf | warmup | seconds | repeats | readers | \
      memory | cpus | store_cpus | build | results) ;;
    *) echo "unknown setting $1" >&2; exit 2 ;;
  esac
  printf -v "$name" '%s' "${2:?a value for $1}"
  shift 2
done
[ "$store" = all ] && store="disk local-s3 local-hdfs"
# Docker's own seccomp profile, with io_uring allowed
profile=$PWD/seccomp-io-uring.json
vertices=$(awk "BEGIN { printf \"%d\", $sf * 1000000 }")

if [ "$build" = yes ]; then
  for language in $languages cpp; do
    $CONTAINER build -f "$language/Dockerfile" -t "graphar-bench-$language" ..
  done
fi

# bench <language> <operation> <dataset it reads> <dataset it writes>
bench() {
  $CONTAINER run --rm --cpuset-cpus "$cpus" \
    --memory "${memory}m" --memory-swap "${memory}m" \
    --security-opt "seccomp=$profile" -v "$data:/data" "${access[@]}" \
    -e VERTICES="$vertices" -e SECONDS_TOTAL=$((warmup + seconds)) \
    -e READERS="$readers" -e HEAP=$((memory * 3 / 4))m \
    -e DATA="$3" -e OUT="$base/$4/" -e STARTED="$(date +%s.%N)" \
    "graphar-bench-$1" "$2"
}

# Copies, lists and removes files on S3 and HDFS.
rclone() {
  $CONTAINER run --rm -i -v "$data:/data" "${access[@]}" rclone/rclone:1.76.1 "$@"
}

# Starts the store. `base` is where the datasets are, `access` what a container
# needs to get there.
start_store() {
  base=/data
  access=()
  [ "$where" != disk ] || return 0
  local key secret name=graphar-bench-store
  key=$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n')
  secret=$(od -An -N16 -tx1 /dev/urandom | tr -d ' \n')
  stop_store
  $CONTAINER network create graphar-bench > /dev/null
  local start=(run -d --rm --name "$name" --hostname "$name"
    --network graphar-bench --cpuset-cpus "$store_cpus")
  access=(--network graphar-bench)
  if [ "$where" = local-s3 ]; then
    base=s3://bench
    $CONTAINER "${start[@]}" -e RUSTFS_ACCESS_KEY="$key" \
      -e RUSTFS_SECRET_KEY="$secret" rustfs/rustfs:1.1.0 > /dev/null
    access+=(-e AWS_ACCESS_KEY_ID="$key" -e AWS_SECRET_ACCESS_KEY="$secret"
      -e AWS_REGION=us-east-1 -e AWS_ENDPOINT_URL="http://$name:9000"
      -e AWS_ALLOW_HTTP=true
      -e RCLONE_CONFIG_STORE_TYPE=s3 -e RCLONE_CONFIG_STORE_PROVIDER=Other
      -e RCLONE_CONFIG_STORE_ENV_AUTH=true
      -e RCLONE_CONFIG_STORE_ENDPOINT="http://$name:9000")
  else
    base=hdfs://$name:8020/bench
    $CONTAINER "${start[@]}" -e CORE-SITE.XML_fs.defaultFS="hdfs://$name:8020" \
      -e HDFS-SITE.XML_dfs.replication=1 \
      -e HDFS-SITE.XML_dfs.permissions.enabled=false \
      apache/hadoop:3.4.3 sh -c \
      'hdfs namenode -format -nonInteractive && { hdfs namenode & exec hdfs datanode; }' \
      > /dev/null
    access+=(-e HADOOP_USER_NAME=root -e RCLONE_CONFIG_STORE_TYPE=hdfs
      -e RCLONE_CONFIG_STORE_NAMENODE="$name:8020"
      -e RCLONE_CONFIG_STORE_USERNAME=root)
  fi
  for _ in $(seq 60); do
    if echo ready | rclone rcat store:bench/ready/file 2> "$out/store.txt"; then
      rm "$out/store.txt"
      return 0
    fi
    sleep 1
  done
  cat "$out/store.txt" >&2
  return 1
}

stop_store() {
  $CONTAINER rm -fv graphar-bench-store > /dev/null 2>&1 || true
  $CONTAINER network rm graphar-bench > /dev/null 2>&1 || true
}
trap stop_store EXIT

# Removes a dataset from the store, or everything from the disk. The containers
# write as root, so a container removes it.
remove() {
  if [ "$where" != disk ] && [ "$1" != '*' ]; then
    rclone purge "store:bench/$1" 2> /dev/null || true
  else
    $CONTAINER run --rm -v "$data:/data" --entrypoint sh graphar-bench-cpp \
      -c "rm -rf /data/$1"
  fi
}

# The C++ library cannot read from S3 and HDFS: there Rust reads what it wrote.
read_back() {
  local places
  places=$(seq -f "$base/tmp-$language/run%g/" -s , 0 $(($1 - 1)))
  bench rust check "$places" none | grep "^check,${operation#write_}," \
    | grep -v ',right$' | sed "s/^check,/$operation,$repeat,error,read back: /"
}

for where in $store; do
  out=$results/$where-sf$sf
  mkdir -p "$out/data"
  data=$(cd "$out/data" && pwd)
  remove '*'
  rm -f "$out"/*.csv
  start_store
  printf '%s\n' "store,$where" "sf,$sf" "vertices,$vertices" "warmup,$warmup" \
    "seconds,$seconds" "repeats,$repeats" "readers,$readers" "memory,$memory" \
    "cpus,$cpus" "store_cpus,$store_cpus" "load,$(cut -d' ' -f1 /proc/loadavg)" \
    > "$out/settings.csv"

  echo "== $where: every language writes the graph, and reads what all wrote"
  base=/data memory=0 bench cpp generate none reference > /dev/null # no limit
  [ "$where" = disk ] || rclone copy /data/reference store:bench/reference
  for language in $languages; do
    bench "$language" generate none "by-$language" \
      || echo "$language could not write the graph"
  done
  if [ "$where" = disk ]; then
    (cd "$data" && find . -type f -printf '%P,%s\n') > "$out/files.csv"
  else
    rclone lsf -R --files-only --format ps --separator , store:bench \
      > "$out/files.csv"
  fi
  for language in $languages; do
    for dataset in reference $(printf 'by-%s ' $languages); do
      bench "$language" check "$base/$dataset/" none | grep '^check,' \
        | sed "s/^check,/check,$dataset,/" | tee -a "$out/$language.csv" || true
    done
  done

  for repeat in $(seq "$repeats"); do
    for language in $languages; do
      for operation in $operations; do
        echo "== $where, repeat $repeat: $language $operation"
        code=0
        bench "$language" "$operation" "$base/reference/" "tmp-$language" \
          > "$out/last.txt" || code=$?
        grep -E '^(startup|run|peak_kb|error|unsupported),' "$out/last.txt" \
          | sed "s/^/$operation,$repeat,/" >> "$out/$language.csv" || true
        written=$(sed -n 's/^read_back,//p' "$out/last.txt")
        if [ -n "$written" ] && read_back "$written" >> "$out/$language.csv"; then
          code=1
        fi
        echo "$operation,$repeat,exit,$code" >> "$out/$language.csv"
        [ $code = 0 ] || echo "exit $code"
        case $operation in write*) remove "tmp-$language" ;; esac
      done
    done
    # The next repeat begins with the next language: the first one meets a store
    # that has just been started and is still slow.
    read -r first others <<< "$languages"
    languages="$others $first"
  done
  rm "$out/last.txt"
  stop_store
  remove '*'
done
python3 report.py "$results"/*/ | tee "$results/table.md"
