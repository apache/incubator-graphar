---
id: java
title: Java Library
sidebar_position: 2
---

# Java Library

The GraphAr Java library is currently available in two versions:

## 1. Java-FFI Version (Deprecated)

This version is implemented using FastFFI to bridge Java and C++ code. While functional, this version is no longer being actively updated or maintained.

## 2. Pure Java SDK

This is the next generation of the GraphAr Java library: a pure Java implementation without native dependencies. It reads vertices, edges and neighbors, writes edge chunks, and stays independent of any one file format and storage through small modules (`graphar-info`, `graphar-storage-*`, `graphar-io-api`, `graphar-io-parquet`, `graphar-core`, `graphar-reader`, `graphar-writer`).

See [Getting Started with the Java SDK](sdk/getting-started) for the modules, Maven coordinates and examples, and [Getting Started with Info Module](info/getting-started) for metadata.
