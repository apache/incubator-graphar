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

package org.apache.graphar.io.json;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.graphar.io.BatchCursor;
import org.apache.graphar.io.Field;
import org.apache.graphar.io.ObjectValueVector;
import org.apache.graphar.io.RecordBatch;
import org.apache.graphar.io.Schema;
import org.apache.graphar.io.ValueVector;
import org.apache.graphar.io.VectorRecordBatch;

/** Reads up to {@link JsonPhysicalReader#BATCH_ROWS} JSON objects per batch. */
final class JsonBatchCursor implements BatchCursor {
    private final URI uri;
    private final JsonParser parser;
    private final Schema schema;
    private final Map<String, Integer> columns = new HashMap<>();
    private RecordBatch batch;
    private boolean exhausted;

    JsonBatchCursor(URI uri, JsonParser parser, Schema schema) {
        this.uri = uri;
        this.parser = parser;
        this.schema = schema;
        List<Field> fields = schema.fields();
        for (int column = 0; column < fields.size(); column++) {
            columns.put(fields.get(column).name(), column);
        }
    }

    @Override
    public boolean next() throws IOException {
        batch = null;
        if (exhausted) {
            return false;
        }
        List<Field> fields = schema.fields();
        int width = fields.size();
        List<List<Object>> values = new ArrayList<>(width);
        for (int column = 0; column < width; column++) {
            values.add(new ArrayList<>());
        }
        int rows = 0;
        try {
            while (rows < JsonPhysicalReader.BATCH_ROWS) {
                JsonToken token = parser.nextToken();
                if (token == null) {
                    exhausted = true;
                    break;
                }
                long line = parser.currentTokenLocation().getLineNr();
                if (token != JsonToken.START_OBJECT) {
                    throw error(line, "expected a JSON object per row, found " + token);
                }
                Object[] row = new Object[width];
                boolean[] seen = new boolean[width];
                while (parser.nextToken() == JsonToken.FIELD_NAME) {
                    String name = parser.currentName();
                    Integer column = columns.get(name);
                    if (column == null) {
                        throw error(line, "key '" + name + "' is not in the schema");
                    }
                    if (seen[column]) {
                        throw error(line, "key '" + name + "' appears twice");
                    }
                    seen[column] = true;
                    parser.nextToken();
                    try {
                        row[column] = JsonValues.read(parser, fields.get(column).type());
                    } catch (IllegalArgumentException exception) {
                        throw error(line, "key '" + name + "': " + exception.getMessage());
                    }
                }
                for (int column = 0; column < width; column++) {
                    if (row[column] == null && !fields.get(column).nullable()) {
                        throw error(
                                line,
                                "non-nullable key '"
                                        + fields.get(column).name()
                                        + "' is missing or null");
                    }
                    values.get(column).add(row[column]);
                }
                rows++;
            }
        } catch (JsonProcessingException exception) {
            throw new IOException(
                    uri + ": malformed JSON: " + exception.getOriginalMessage(), exception);
        }
        if (rows == 0) {
            return false;
        }
        List<ValueVector> vectors = new ArrayList<>(width);
        for (int column = 0; column < width; column++) {
            vectors.add(new ObjectValueVector(fields.get(column), values.get(column)));
        }
        batch = new VectorRecordBatch(schema, vectors, rows);
        return true;
    }

    private IOException error(long line, String message) {
        return new IOException(uri + " line " + line + ": " + message + ".");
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
        parser.close();
    }
}
