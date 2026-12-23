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

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.temporal.ChronoField;
import java.util.Locale;
import org.apache.graphar.io.ColumnType;
import org.apache.graphar.io.Field;

/**
 * Converts between CSV text and the Java values that {@code io-api} vectors hold, using the same
 * Java classes as the Parquet reader: {@code Byte}, {@code Short}, {@code Integer} and {@code Long}
 * for integers, {@code Float}, {@code Double}, {@code Boolean}, {@code String}, {@code LocalDate}
 * and {@code Instant}.
 *
 * <p>An unquoted empty field is a null. A quoted empty field is an empty string in a string column
 * and a null in any other column.
 *
 * <p>In a file with one column an unquoted null would be a blank line, which Arrow and Spark skip,
 * so every row after it would shift. Such a null is written as {@code ""} instead, which both read
 * as a null; in a string column that would be an empty string, so it is rejected.
 *
 * <p>Timestamps are written as {@code yyyy-MM-dd HH:mm:ss.SSS} in UTC, which is what Arrow's CSV
 * writer produces for millisecond timestamps; reading also accepts a {@code T} separator, a missing
 * fraction and a trailing {@code Z}.
 */
final class CsvValues {
    private static final DateTimeFormatter TIMESTAMP_OUT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS", Locale.ROOT)
                    .withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter TIMESTAMP_IN =
            new DateTimeFormatterBuilder()
                    .append(DateTimeFormatter.ISO_LOCAL_DATE)
                    .optionalStart()
                    .appendLiteral(' ')
                    .optionalEnd()
                    .optionalStart()
                    .appendLiteral('T')
                    .optionalEnd()
                    .appendValue(ChronoField.HOUR_OF_DAY, 2)
                    .appendLiteral(':')
                    .appendValue(ChronoField.MINUTE_OF_HOUR, 2)
                    .appendLiteral(':')
                    .appendValue(ChronoField.SECOND_OF_MINUTE, 2)
                    .optionalStart()
                    .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
                    .optionalEnd()
                    .optionalStart()
                    .appendLiteral('Z')
                    .optionalEnd()
                    .toFormatter(Locale.ROOT);

    private CsvValues() {}

    /** Returns whether CSV can hold a column of {@code type}. */
    static boolean supports(ColumnType type) {
        switch (type.kind()) {
            case BOOLEAN:
            case INT8:
            case INT16:
            case INT32:
            case INT64:
            case FLOAT32:
            case FLOAT64:
            case STRING:
            case DATE:
            case TIMESTAMP_MILLIS:
                return true;
            default:
                return false;
        }
    }

    /**
     * Decodes one field.
     *
     * @throws IllegalArgumentException if the text is not a value of the field's type
     */
    static Object decode(String text, boolean quoted, Field field) {
        ColumnType.Kind kind = field.type().kind();
        if (text.isEmpty() && (!quoted || kind != ColumnType.Kind.STRING)) {
            return null;
        }
        switch (kind) {
            case BOOLEAN:
                if (text.equalsIgnoreCase("true") || text.equals("1")) {
                    return Boolean.TRUE;
                }
                if (text.equalsIgnoreCase("false") || text.equals("0")) {
                    return Boolean.FALSE;
                }
                throw new IllegalArgumentException("Not a boolean: '" + text + "'.");
            case INT8:
                return Byte.parseByte(text);
            case INT16:
                return Short.parseShort(text);
            case INT32:
                return Integer.parseInt(text);
            case INT64:
                return Long.parseLong(text);
            case FLOAT32:
                return Float.parseFloat(text);
            case FLOAT64:
                return Double.parseDouble(text);
            case STRING:
                return text;
            case DATE:
                return LocalDate.parse(text);
            case TIMESTAMP_MILLIS:
                return LocalDateTime.parse(text, TIMESTAMP_IN).toInstant(ZoneOffset.UTC);
            default:
                throw new IllegalArgumentException("CSV cannot hold a " + kind + " column.");
        }
    }

    /** Encodes one value as a CSV field, quoting it when the text needs quotes. */
    static String encode(Object value, ColumnType type) {
        if (value == null) {
            return "";
        }
        switch (type.kind()) {
            case STRING:
                return quoteIfNeeded((String) value);
            case DATE:
                return value.toString();
            case TIMESTAMP_MILLIS:
                return TIMESTAMP_OUT.format((Instant) value);
            default:
                return value.toString();
        }
    }

    /**
     * Encodes the value of a row that has no other column.
     *
     * @throws IllegalArgumentException if the value is a null string, which has no spelling that
     *     every reader counts as a row and reads as a null
     */
    static String encodeOnly(Object value, Field field) {
        if (value != null) {
            return encode(value, field.type());
        }
        if (field.type().kind() == ColumnType.Kind.STRING) {
            throw new IllegalArgumentException(
                    "CSV cannot hold a null in '"
                            + field.name()
                            + "', the only column of the file: the row would be a blank line,"
                            + " which CSV readers skip.");
        }
        return "\"\"";
    }

    private static String quoteIfNeeded(String text) {
        boolean needed = text.isEmpty();
        for (int index = 0; index < text.length() && !needed; index++) {
            char c = text.charAt(index);
            needed = c == ',' || c == '"' || c == '\n' || c == '\r';
        }
        if (!needed) {
            return text;
        }
        return '"' + text.replace("\"", "\"\"") + '"';
    }
}
