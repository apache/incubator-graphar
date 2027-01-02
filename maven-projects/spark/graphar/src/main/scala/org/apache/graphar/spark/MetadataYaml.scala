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

package org.apache.graphar.spark

import org.yaml.snakeyaml.constructor.Constructor
import org.yaml.snakeyaml.introspector.PropertyUtils
import org.yaml.snakeyaml.{LoaderOptions, Yaml}

/**
 * Creates the YAML parsers for GraphAr metadata. Fields that this version does
 * not know are ignored, so that metadata written with a later optional field
 * can still be loaded.
 */
private[graphar] object MetadataYaml {

  /** Create a parser for one kind of metadata file. */
  def loader(infoClass: Class[_]): Yaml = {
    val propertyUtils = new PropertyUtils()
    propertyUtils.setSkipMissingProperties(true)
    val constructor = new Constructor(infoClass, new LoaderOptions())
    constructor.setPropertyUtils(propertyUtils)
    new Yaml(constructor)
  }

  /** Fail if a field that names a type is missing or empty. */
  def requireField(value: String, field: String, kind: String): Unit = {
    if (value == null || value.isEmpty) {
      throw new IllegalArgumentException(
        kind + " metadata must have a non-empty field '" + field + "'."
      )
    }
  }
}
