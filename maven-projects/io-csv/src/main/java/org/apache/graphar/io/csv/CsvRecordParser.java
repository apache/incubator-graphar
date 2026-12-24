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
import java.util.ArrayList;
import java.util.List;

/**
 * Splits RFC 4180 text into records: fields separated by commas, records ended by LF or CRLF,
 * fields optionally enclosed in double quotes, a doubled quote inside a quoted field standing for
 * one quote. A quoted field may contain commas and line breaks.
 *
 * <p>Each field keeps whether it was quoted, because an unquoted empty field and a quoted empty
 * field mean different things to GraphAr: the first is a null, the second an empty string.
 */
final class CsvRecordParser {
    private static final int EOF = -1;

    private final Reader input;
    private final StringBuilder field = new StringBuilder();
    private long line = 1;
    private int pushedBack = Integer.MIN_VALUE;

    CsvRecordParser(Reader input) {
        this.input = input;
    }

    /** One parsed field: its text and whether the file enclosed it in quotes. */
    static final class CsvField {
        final String text;
        final boolean quoted;

        CsvField(String text, boolean quoted) {
            this.text = text;
            this.quoted = quoted;
        }
    }

    /** Returns the line number where the next record starts, counting from 1. */
    long line() {
        return line;
    }

    /**
     * Reads the next record.
     *
     * @return the fields of the record, or {@code null} at the end of the input
     * @throws IOException if the input fails or a quoted field is not closed
     */
    List<CsvField> next() throws IOException {
        int c = read();
        if (c == EOF) {
            return null;
        }
        List<CsvField> record = new ArrayList<>();
        long startLine = line;
        while (true) {
            field.setLength(0);
            boolean quoted = false;
            if (c == '"') {
                quoted = true;
                while (true) {
                    c = read();
                    if (c == EOF) {
                        throw new IOException(
                                "A quoted CSV field that starts on line "
                                        + startLine
                                        + " is not closed.");
                    }
                    if (c == '"') {
                        c = read();
                        if (c != '"') {
                            break;
                        }
                    } else if (c == '\n') {
                        line++;
                    }
                    field.append((char) c);
                }
                if (c != ',' && c != '\n' && c != '\r' && c != EOF) {
                    throw new IOException(
                            "Unexpected character after a quoted CSV field on line " + line + ".");
                }
            } else {
                while (c != ',' && c != '\n' && c != '\r' && c != EOF) {
                    if (c == '"') {
                        throw new IOException(
                                "A quote inside an unquoted CSV field on line " + line + ".");
                    }
                    field.append((char) c);
                    c = read();
                }
            }
            record.add(new CsvField(field.toString(), quoted));
            if (c == ',') {
                c = read();
                continue;
            }
            if (c == '\r') {
                c = read();
                if (c != '\n') {
                    pushBack(c);
                }
            }
            if (c == '\n') {
                line++;
            }
            return record;
        }
    }

    private int read() throws IOException {
        if (pushedBack != Integer.MIN_VALUE) {
            int c = pushedBack;
            pushedBack = Integer.MIN_VALUE;
            return c;
        }
        return input.read();
    }

    private void pushBack(int c) {
        pushedBack = c;
    }
}
