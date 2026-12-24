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

package org.apache.graphar.io.csv;

import java.io.IOException;
import java.io.Reader;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.ObjectValueVector;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.ValueVector;
import org.apache.graphar.io.VectorRecordBatch;

/** Streams the rows of one CSV chunk in batches of up to {@link CsvPhysicalReader#BATCH_ROWS}. */
final class CsvBatchCursor implements BatchCursor {
    private final URI uri;
    private final CsvRecordParser parser;
    private final Schema schema;
    private final Reader text;
    private RecordBatch batch;
    private boolean exhausted;

    CsvBatchCursor(URI uri, CsvRecordParser parser, Schema schema, Reader text) {
        this.uri = uri;
        this.parser = parser;
        this.schema = schema;
        this.text = text;
    }

    @Override
    public boolean next() throws IOException {
        batch = null;
        if (exhausted) {
            return false;
        }
        List<Field> fields = schema.fields();
        int width = fields.size();
        List<List<Object>> columns = new ArrayList<>(width);
        for (int column = 0; column < width; column++) {
            columns.add(new ArrayList<>());
        }
        int rows = 0;
        while (rows < CsvPhysicalReader.BATCH_ROWS) {
            long line = parser.line();
            List<CsvRecordParser.CsvField> record = parser.next();
            if (record == null) {
                exhausted = true;
                break;
            }
            if (record.size() != width) {
                throw new IOException(
                        uri
                                + " line "
                                + line
                                + " has "
                                + record.size()
                                + " fields, the header has "
                                + width
                                + ".");
            }
            for (int column = 0; column < width; column++) {
                CsvRecordParser.CsvField field = record.get(column);
                try {
                    columns.get(column)
                            .add(CsvValues.decode(field.text, field.quoted, fields.get(column)));
                } catch (RuntimeException exception) {
                    throw new IOException(
                            uri
                                    + " line "
                                    + line
                                    + ", column '"
                                    + fields.get(column).name()
                                    + "': "
                                    + exception.getMessage(),
                            exception);
                }
            }
            rows++;
        }
        if (rows == 0) {
            return false;
        }
        List<ValueVector> vectors = new ArrayList<>(width);
        for (int column = 0; column < width; column++) {
            vectors.add(new ObjectValueVector(fields.get(column), columns.get(column)));
        }
        batch = new VectorRecordBatch(schema, vectors, rows);
        return true;
    }

    @Override
    public RecordBatch batch() {
        if (batch == null) {
            throw new IllegalStateException("No current batch; call next() first.");
        }
        return batch;
    }

    @Override
    public void close() throws IOException {
        text.close();
    }
}
