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

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from graphar.importer import data_import


def _read_chunks(directory: Path) -> pa.Table:
    """Read all chunk files under ``directory`` in (part, chunk) order."""

    def key(p: Path):
        return (int(p.parent.name.removeprefix("part")), int(p.name.removeprefix("chunk")))

    files = sorted((p for p in directory.rglob("chunk*") if p.is_file()), key=key)
    assert files, f"no chunk files found under {directory}"
    return pa.concat_tables([pq.read_table(f) for f in files])


def test_import_edge_properties_are_per_row(tmp_path):
    """Each imported edge must keep its own property values (GH issue: edge
    properties were all taken from the first row of the source table)."""
    persons = ["alice", "bob", "carol", "dave"]
    persons_csv = tmp_path / "person.csv"
    persons_csv.write_text("name\n" + "\n".join(persons) + "\n")
    movies = ["m1", "m2", "m3"]
    movies_csv = tmp_path / "movie.csv"
    movies_csv.write_text("title\n" + "\n".join(movies) + "\n")

    edges = [
        ("alice", "m1", 10, "first"),
        ("alice", "m2", 20, "second"),
        ("bob", "m3", 30, "third"),
        ("carol", "m1", 40, "fourth"),
        ("dave", "m2", 50, "fifth"),
    ]
    edges_csv = tmp_path / "rated.csv"
    edges_csv.write_text(
        "name,title,weight,note\n" + "\n".join(f"{s},{d},{w},{n}" for s, d, w, n in edges) + "\n"
    )

    out_dir = tmp_path / "out"
    config = {
        "graphar": {"path": str(out_dir), "name": "test_graph"},
        "import_schema": {
            "vertices": [
                {
                    "type": "person",
                    "property_groups": [
                        {"properties": [{"name": "name", "data_type": "string", "is_primary": True}]}
                    ],
                    "sources": [{"path": str(persons_csv), "columns": {"name": "name"}}],
                },
                {
                    "type": "movie",
                    "property_groups": [
                        {"properties": [{"name": "title", "data_type": "string", "is_primary": True}]}
                    ],
                    "sources": [{"path": str(movies_csv), "columns": {"title": "title"}}],
                },
            ],
            "edges": [
                {
                    "edge_type": "rated",
                    "src_type": "person",
                    "src_prop": "name",
                    "dst_type": "movie",
                    "dst_prop": "title",
                    "adj_lists": [{"ordered": False, "aligned_by": "src", "file_type": "parquet"}],
                    "property_groups": [
                        {
                            "file_type": "parquet",
                            "properties": [
                                {"name": "weight", "data_type": "int64"},
                                {"name": "note", "data_type": "string"},
                            ],
                        }
                    ],
                    "sources": [
                        {
                            "path": str(edges_csv),
                            "columns": {"name": "name", "title": "title", "weight": "weight", "note": "note"},
                        }
                    ],
                }
            ],
        },
    }
    config_file = tmp_path / "import.yml"
    config_file.write_text(yaml.safe_dump(config))

    data_import.import_data(str(config_file))

    edge_dir = out_dir / "edge" / "person_rated_movie" / "unordered_by_source"
    adj = _read_chunks(edge_dir / "adj_list")
    props = _read_chunks(edge_dir / "weight_note")
    assert adj.num_rows == props.num_rows == len(edges)

    # Vertex indices follow the row order of the vertex source.
    src = [persons[i] for i in adj.column("_graphArSrcIndex").to_pylist()]
    dst = [movies[i] for i in adj.column("_graphArDstIndex").to_pylist()]
    actual = sorted(
        zip(src, dst, props.column("weight").to_pylist(), props.column("note").to_pylist())
    )
    assert actual == sorted(edges)
