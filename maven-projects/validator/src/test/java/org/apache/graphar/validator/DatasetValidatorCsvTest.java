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

package org.apache.graphar.validator;

import static org.junit.Assert.assertTrue;

import java.nio.file.Path;
import java.util.Map;
import org.apache.graphar.info.loader.impl.LocalFileSystemStringGraphInfoLoader;
import org.apache.graphar.info.type.FileType;
import org.apache.graphar.io.csv.CsvPhysicalReader;
import org.apache.graphar.storage.local.LocalStorage;
import org.junit.Test;

/** Validates the CSV copy of {@code testing/ldbc_sample}, read through the CSV reader. */
public class DatasetValidatorCsvTest {
    private static final Path FIXTURE =
            Path.of("..", "..", "testing", "ldbc_sample", "csv").toAbsolutePath().normalize();

    @Test
    public void acceptsTheCsvCopyOfTheCanonicalDataset() {
        LocalStorage storage = new LocalStorage();

        ValidationReport report =
                new DatasetValidator(storage, Map.of(FileType.CSV, new CsvPhysicalReader(storage)))
                        .validate(
                                FIXTURE.resolve("ldbc_sample.graph.yml").toUri(),
                                new LocalFileSystemStringGraphInfoLoader());

        assertTrue(report.toString(), report.isValid());
        assertTrue(report.toString(), report.filesChecked() > 100);
        assertTrue(report.toString(), report.rowsChecked() > 6626);
    }
}
