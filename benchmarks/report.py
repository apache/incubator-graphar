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

"""Makes the tables of the results that run.sh wrote: report.py results/*/"""

import csv
import sys
from collections import defaultdict
from pathlib import Path
from statistics import median

LANGUAGES = {"cpp": "C++", "java": "Java SDK", "spark": "Spark", "rust": "Rust"}
STORES = {"disk": "local disk", "local-s3": "local S3", "local-hdfs": "local HDFS"}
# operation: (name, unit, divisor, the files it reads or writes)
OPERATIONS = {
    "write_vertices": ("write vertices", "million vertices/s", 1e6, "vertex/"),
    "write_edges": ("write edges", "million edges/s", 1e6, "edge/"),
    "read_edges": ("read all edges", "million edges/s", 1e6, "/adj_list|/since/"),
    "csr": ("build CSR", "million edges/s", 1e6, "/adj_list|/offset/"),
    "neighbors": ("neighbors", "vertices/s", 1, None),
    "count": ("count", "counts/s", 1, None),
}
# What cannot work yet: the C++ readers lose the store of the graph.
KNOWN = {("cpp", "local-s3"): "#1000", ("cpp", "local-hdfs"): "#1000"}
WINDOW = 1e6  # microseconds
STORE_NOTE = (
    "Local S3 and local HDFS run on the same machine as the benchmark. They show the"
    " highest throughput a library can reach, without a network in between. Real S3 or"
    " HDFS over a network is slower, and there the number of requests matters more."
)


def number(value):
    if value >= 100:
        return f"{value:.0f}"
    return f"{value:.1f}" if value >= 10 else f"{value:.2f}"


class Cell:
    """One operation of one language: all its repeats."""

    def __init__(self, rows, warmup):
        self.rates, self.windows, self.peaks, self.starts = [], [], [], []
        self.right = self.wrong = self.failed = 0
        self.problem = None
        repeats = defaultdict(list)
        for repeat, kind, *rest in rows:
            repeats[repeat].append((kind, rest))
        for lines in repeats.values():
            self.add(lines, warmup * 1e6)

    def add(self, lines, warmup):
        readers = defaultdict(list)
        errors = []
        for kind, rest in lines:
            if kind == "run":
                reader, took, items, right = map(int, rest)
                readers[reader].append((took, items))
                self.right += right
                self.wrong += 1 - right
            elif kind == "error":
                errors.append(",".join(rest))
            elif kind == "unsupported":
                self.problem = "not supported"
            elif kind == "peak_kb":
                self.peaks.append(int(rest[0]) / 1024)
            elif kind == "startup":
                self.starts.append(int(rest[0]) / 1e3)
            elif kind == "exit" and rest[0] != "0":
                if rest[0] == "137" or any("OutOfMemory" in e for e in errors):
                    self.problem = "out of memory"
                elif errors:
                    self.problem = "fails: " + errors[0][:300]
                else:
                    self.problem = "WRONG" if self.wrong else "fails: exit " + rest[0]
        for error in errors:
            # a run that says "wrong", or one that another language could not read
            if error.startswith("read back: "):
                self.right -= 1
            else:
                self.wrong -= 1
            if error.endswith("WRONG"):
                self.wrong += 1
            else:
                self.failed += 1
        rate, slowest = 0, 0
        for runs in readers.values():
            measured = self.after_warmup(runs, warmup)
            rate += sum(i for _, i in measured) / sum(t for t, _ in measured)
            slowest += min(self.window_rates(measured))
        if readers:
            self.rates.append(rate * 1e6)
            self.windows.append(slowest * 1e6)

    @staticmethod
    def after_warmup(runs, warmup):
        busy = 0
        for i, (took, _) in enumerate(runs[:-1]):
            busy += took
            if busy >= warmup:
                return runs[i + 1 :]
        return runs[-1:]

    @staticmethod
    def window_rates(runs):
        """The rate of every second; a run that takes longer is its own window."""
        windows = [[0, 0]]
        for took, n in runs:
            if windows[-1][0] >= WINDOW:
                windows.append([0, 0])
            windows[-1][0] += took
            windows[-1][1] += n
        if len(windows) > 1 and windows[-1][0] < WINDOW:
            time, items = windows.pop()
            windows[-1][0] += time
            windows[-1][1] += items
        return [items / time for time, items in windows]


def sizes(folder):
    """Bytes of the files of every dataset, by the kind of file."""
    found = defaultdict(int)
    for name, size in csv.reader((folder / "files.csv").open()):
        dataset, rest = name.split("/", 1)
        for kinds in {o[3] for o in OPERATIONS.values() if o[3]}:
            if any(kind in "/" + rest for kind in kinds.split("|")):
                found[dataset, kinds] += int(size)
    return found


def report(folder):
    setting = dict(
        x.split(",", 1) for x in (folder / "settings.csv").read_text().split()
    )
    vertices, warmup = int(setting["vertices"]), int(setting["warmup"])
    bytes_of, checks, cells = sizes(folder), {}, {}
    languages = [name for name in LANGUAGES if (folder / f"{name}.csv").exists()]
    for language in languages:
        rows = defaultdict(list)
        for row in csv.reader(
            (folder / f"{language}.csv").open(), quotechar=None, quoting=csv.QUOTE_NONE
        ):
            if row[0] == "check":
                checks[language, row[1], row[2]] = ",".join(row[3:])
            else:
                rows[row[0]].append(row[1:])
        cells[language] = {o: Cell(r, warmup) for o, r in rows.items()}

    store = STORES[setting["store"]]
    cores = f"cores {setting['cpus']}"
    if setting["store"] != "disk":
        cores += f" (the store has {setting['store_cpus']})"
    known = {x: KNOWN.get((x, setting["store"])) for x in languages}
    print(f"### {store}, scale factor {setting['sf']}\n")
    print(
        f"{vertices} vertices, {10 * vertices} edges. {setting['repeats']} repeats of"
        f" {setting['seconds']} s after {warmup} s of warm-up, {setting['readers']}"
        f" reader(s), {cores}, {setting['memory']} MiB of memory.\n"
    )
    print("| | " + " | ".join(LANGUAGES[x] for x in languages) + " |")
    print("|---|" + "---:|" * len(languages))
    notes = []
    for operation, (name, unit, divisor, _) in OPERATIONS.items():
        line = [f"{name}, {unit}"]
        for language in languages:
            cell = cells[language].get(operation)
            if cell is None:
                line.append("")
            elif cell.problem:
                line.append(cell.problem.split(":")[0])
                if cell.problem.startswith("fails"):
                    notes.append(f"{LANGUAGES[language]}, {name}, {cell.problem}")
                    if known[language]:
                        line[-1] += f" ({known[language]})"
            else:
                line.append(number(median(cell.rates) / divisor))
        print("| " + " | ".join(line) + " |")
    for note in notes:
        print(f"\n{note}")
    if setting["store"] != "disk":
        print(f"\n{STORE_NOTE}")

    print("\n<details><summary>All numbers</summary>\n")
    print(
        "| | | median | slowest second | spread | MB/s | peak memory, MiB"
        " | start, s | right / wrong / failed |"
    )
    print("|---|---|---:|---:|---:|---:|---:|---:|---:|")
    for operation, (name, _, divisor, kinds) in OPERATIONS.items():
        for language in languages:
            cell = cells[language].get(operation)
            if cell is None or cell.problem == "not supported":
                continue
            middle, speed = "", [""] * 4
            if not cell.problem:
                middle = median(cell.rates)
                spread = (max(cell.rates) - min(cell.rates)) / middle * 100
                speed = [
                    number(middle / divisor),
                    number(min(cell.windows) / divisor),
                    f"{spread:.0f} %",
                    "",
                ]
                if kinds:
                    of = f"by-{language}" if "write" in operation else "reference"
                    items = vertices if "vertices" in operation else 10 * vertices
                    speed[3] = number(bytes_of[of, kinds] / items * middle / 1e6)
            peak = f"{max(cell.peaks):.0f}" if cell.peaks else ""
            start = number(median(cell.starts)) if cell.starts else ""
            answers = f"{cell.right} / {cell.wrong} / {cell.failed}"
            row = [name, LANGUAGES[language], *speed, peak, start, answers]
            print("| " + " | ".join(row) + " |")

    datasets = ["reference"] + [f"by-{x}" for x in languages]
    print("\nWho reads what: vertices, edges.\n")
    titles = ["reference"] + ["written by " + LANGUAGES[x] for x in languages]
    print("| reader | " + " | ".join(titles) + " |")
    print("|---|" + "---|" * len(datasets))
    failures = defaultdict(list)
    for language in languages:
        line = [LANGUAGES[language]]
        for dataset in datasets:
            answers = []
            for what in ("vertices", "edges"):
                kind = "vertex/" if what == "vertices" else "edge/"
                read = cells[language].get("read_edges")
                no_answer = read.problem if read and read.problem else "no answer"
                answer = checks.get((language, dataset, what), no_answer)
                if not bytes_of[dataset, kind]:
                    answer = "not written"
                elif answer.startswith("FAILED"):
                    failures[language].append(f"{dataset}, {what}, {answer[:300]}")
                    answer = "fails"
                answers.append(answer)
            line.append(", ".join(answers))
        print("| " + " | ".join(line) + " |")
    for language, of in failures.items():
        more = f" (and {len(of) - 1} more)" if len(of) > 1 else ""
        print(f"\n{LANGUAGES[language]}, {of[0]}{more}")
    print("\n</details>\n")

    fails = [
        x
        for x in languages
        if x in failures
        or any(c.problem and c.problem != "not supported" for c in cells[x].values())
    ]
    wrong = "WRONG" in checks.values() or any(
        c.wrong for of in cells.values() for c in of.values()
    )
    return wrong or any(not known[x] for x in fails)


if __name__ == "__main__":
    sys.exit(max([report(Path(folder)) for folder in sys.argv[1:]]))
