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

package org.apache.graphar.spark.util

import org.apache.hadoop.fs.Path
import org.apache.hadoop.conf.Configuration

/** Helpers to read and write the control files of GraphAr. */
object FileSystem {

  /**
   * Write input value to output path.
   *
   * @param value
   *   Value to write out.
   * @param outputPrefix
   *   output path prefix.
   * @param hadoopConfig
   *   hadoop configuration.
   */
  def writeValue(
      value: Long,
      outputPath: String,
      hadoopConfig: Configuration
  ): Unit = {
    val path = new Path(outputPath)
    val fs = path.getFileSystem(hadoopConfig)
    val output = fs.create(path, true) // create or overwrite
    // consistent with c++ library, convert to little-endian
    output.writeLong(java.lang.Long.reverseBytes(value))
    output.close()
  }

  /**
   * Read a value from input path.
   *
   * @param inputPath
   *   Input path.
   * @param hadoopConfig
   *   hadoop configuration.
   * @return
   *   The value read from input path.
   */
  def readValue(inputPath: String, hadoopConfig: Configuration): Long = {
    val path = new Path(inputPath)
    val fs = path.getFileSystem(hadoopConfig)
    val input = fs.open(path)
    // consistent with c++ library, little-endian in file, convert to big-endian
    val num = java.lang.Long.reverseBytes(input.readLong())
    input.close()
    return num
  }
}
