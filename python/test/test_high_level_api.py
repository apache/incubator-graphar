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

import contextlib
import tempfile

import pytest

from graphar import GraphInfo
from graphar.high_level import (
    BuilderEdge,
    BuilderVertex,
    EdgesBuilder,
    EdgesCollection,
    VerticesBuilder,
    VerticesCollection,
)
from graphar.types import AdjListType, ValidateLevel


@pytest.fixture
def ldbc_sample_graph(test_data_root):
    return test_data_root + "/ldbc_sample/parquet/ldbc_sample.graph.yml"


@pytest.fixture
def sample_graph_info(ldbc_sample_graph):
    return GraphInfo.load(ldbc_sample_graph)


@pytest.fixture
def ldbc_graph_info(test_data_root):
    return GraphInfo.load(test_data_root + "/ldbc/parquet/ldbc.graph.yml")


@pytest.fixture
def sample_graph_vertex(sample_graph_info):
    return sample_graph_info.get_vertex_info("person")


@pytest.fixture
def sample_graph_edge(sample_graph_info):
    return sample_graph_info.get_edge_info("person", "knows", "person")


def test_vertices_collection(sample_graph_info):
    """Test vertices collection reading functionality."""
    # Construct vertices collection
    type_name = "person"
    vertices = VerticesCollection.Make(sample_graph_info, type_name)
    # Use vertices collection
    count = 0
    # Iterate through vertices collection
    for vertex in vertices:
        count += 1
        # Access data through vertex
        assert vertex.id() >= 0
        # Try to access properties
        try:
            vertex.property("id")
            vertex.property("firstName")
        except Exception:
            pass  # Properties might not exist in all test data=

    # Test size
    assert count == vertices.size()


def test_edges_collection(sample_graph_info):
    """Test edges collection reading functionality."""
    # Construct edges collection
    src_type = "person"
    edge_type = "knows"
    dst_type = "person"
    adj_list_type = AdjListType.ordered_by_source

    edges = EdgesCollection.Make(sample_graph_info, src_type, edge_type, dst_type, adj_list_type)

    # Use edges collection
    count = 0
    # Iterate through edges collection
    for edge in edges:
        count += 1
        # Access data through edge
        assert edge.source() >= 0
        assert edge.destination() >= 0
        # Try to access properties
        with contextlib.suppress(Exception):
            edge.property("creationDate")

    # Test size
    assert count == edges.size()


def test_vertices_builder(sample_graph_vertex):
    """Test vertices builder functionality."""
    with tempfile.TemporaryDirectory() as temp_dir:
        # Construct vertices builder
        start_index = 0
        builder = VerticesBuilder.Make(sample_graph_vertex, temp_dir, start_index)

        # Set validate level
        builder.SetValidateLevel(ValidateLevel.strong_validate)

        empty_vertex = BuilderVertex()
        assert empty_vertex.Empty()
        with pytest.raises(RuntimeError):
            empty_vertex.GetId()
        empty_vertex.SetId(42)
        assert empty_vertex.GetId() == 42
        assert empty_vertex.Empty()
        empty_vertex.AddProperty("id", 42)
        assert not empty_vertex.Empty()

        # Prepare vertex data
        vertex_count = 3
        property_names = ["id", "firstName", "lastName", "gender"]
        id_values = [0, 1, 2]
        firstName_values = ["John", "Jane", "Alice"]
        lastName_values = ["Smith", "Doe", "Wonderland"]
        gender_values = ["male", "female", "female"]

        # Add vertices
        for i in range(vertex_count):
            v = BuilderVertex()
            v.AddProperty(property_names[0], id_values[i])
            v.AddProperty(property_names[1], firstName_values[i])
            v.AddProperty(property_names[2], lastName_values[i])
            v.AddProperty(property_names[3], gender_values[i])
            builder.AddVertex(v)

        # Test vertex count
        assert builder.GetNum() == vertex_count

        # Dump
        builder.Dump()

        # Clear vertices
        builder.Clear()
        assert builder.GetNum() == 0


def test_edges_builder(sample_graph_edge):
    """Test edges builder functionality."""
    with tempfile.TemporaryDirectory() as temp_dir:
        # Construct edges builder
        vertex_count = 3
        adj_list_type = AdjListType.ordered_by_dest
        builder = EdgesBuilder.Make(sample_graph_edge, temp_dir, adj_list_type, vertex_count)

        # Set validate level
        builder.SetValidateLevel(ValidateLevel.strong_validate)

        # Prepare edge data
        edge_count = 4
        src_values = [1, 0, 0, 2]
        dst_values = [0, 1, 2, 1]
        creationDate_values = ["2010-01-01", "2011-01-01", "2012-01-01", "2013-01-01"]

        # Add edges
        for i in range(edge_count):
            e = BuilderEdge(src_values[i], dst_values[i])
            e.AddProperty("creationDate", creationDate_values[i])
            builder.AddEdge(e)

        # Test edge count
        assert builder.GetNum() == edge_count

        # Dump
        builder.Dump()

        # Clear edges
        builder.Clear()
        assert builder.GetNum() == 0


def test_vertex_iter_operations(sample_graph_info):
    """Test vertex iterator operations."""
    # Construct vertices collection
    type_name = "person"
    vertices = VerticesCollection.Make(sample_graph_info, type_name)

    # Test iterator operations
    begin = vertices.begin()
    end = vertices.end()
    assert begin == vertices.begin()
    assert end == vertices.end()
    assert begin != end
    assert (begin == "not-an-iter") is False
    assert begin != "not-an-iter"
    assert begin.id() == 0

    shifted = begin + 5
    assert begin.id() == 0
    assert shifted.id() == 5
    assert shifted == vertices.find(5)

    same = shifted
    shifted += 2
    assert shifted is same
    assert shifted.id() == 7
    assert shifted == vertices.find(7)
    assert begin + vertices.size() == end


def test_vertex_labels(ldbc_graph_info):
    """Test reading per-vertex labels via VertexIter."""
    vertex_info = ldbc_graph_info.get_vertex_info("organisation")
    declared_labels = vertex_info.get_labels()
    assert declared_labels == ["university", "company", "public"]

    vertices = VerticesCollection.Make(ldbc_graph_info, "organisation")
    assert vertices.size() == 7955

    # Multi-label vertex (id=0, Kam_Air)
    first = vertices.find(0)
    assert first.label() == ["company", "public"]
    assert first.hasLabel("company") is True
    assert first.hasLabel("public") is True
    assert first.hasLabel("university") is False

    # Single-label vertex (id=1, Balkh_Airlines)
    second = vertices.find(1)
    assert second.label() == ["company"]
    assert second.hasLabel("company") is True
    assert second.hasLabel("public") is False

    # Crossing the chunk boundary (chunk_size=4096) and reading the last vertex
    boundary = vertices.find(4095)
    for _ in range(2):
        vertex_labels = boundary.label()
        for label in declared_labels:
            assert boundary.hasLabel(label) is (label in vertex_labels)
        boundary += 1

    last = vertices.find(vertices.size() - 1)
    assert last.label() == ["university"]
    assert last.hasLabel("university") is True
    assert last.hasLabel("company") is False

    # Traverse all vertices across both chunks and check aggregate label counts
    counts = dict.fromkeys(declared_labels, 0)
    public_ids = []
    it = vertices.begin()
    end = vertices.end()
    visited = 0
    while it != end:
        vertex_labels = it.label()
        for label in vertex_labels:
            counts[label] += 1
        if "public" in vertex_labels:
            public_ids.append(it.id())
        visited += 1
        it += 1

    assert visited == vertices.size()
    assert counts == {"university": 6380, "company": 1575, "public": 10}
    assert public_ids == [0, 10, 25, 35, 128, 5905, 5908, 5943, 5981, 5996]

    # Unknown label name raises ValueError
    with pytest.raises(ValueError, match="does not exist"):
        first.hasLabel("nonexistent")

    # Out-of-range iterators raise ValueError
    for invalid_it in (vertices.end(), vertices.find(vertices.size()), vertices.find(-1)):
        with pytest.raises(ValueError, match="out of range"):
            invalid_it.label()
        with pytest.raises(ValueError, match="out of range"):
            invalid_it.hasLabel("university")


def test_vertex_labels_without_declared_labels(sample_graph_info):
    """Test label access on a vertex type that defines no labels."""
    vertex_info = sample_graph_info.get_vertex_info("person")
    assert vertex_info.get_labels() == []

    vertices = VerticesCollection.Make(sample_graph_info, "person")
    it = vertices.begin()
    assert it.label() == []
    with pytest.raises(ValueError, match="does not exist"):
        it.hasLabel("university")

    for invalid_it in (vertices.end(), vertices.find(-1)):
        with pytest.raises(ValueError, match="out of range"):
            invalid_it.label()
        with pytest.raises(ValueError, match="out of range"):
            invalid_it.hasLabel("university")


def test_edge_iter_operations(sample_graph_info):
    """Test edge iterator operations."""
    # Construct edges collection
    src_type = "person"
    edge_type = "knows"
    dst_type = "person"
    adj_list_type = AdjListType.ordered_by_source

    edges = EdgesCollection.Make(sample_graph_info, src_type, edge_type, dst_type, adj_list_type)

    # Test iterator operations
    it = edges.begin()
    if it != edges.end():
        # Test accessing edge source and destination through iterator
        source = it.source()
        destination = it.destination()
        assert source >= 0
        assert destination >= 0
