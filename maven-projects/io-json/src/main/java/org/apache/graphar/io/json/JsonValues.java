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

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.time.temporal.ChronoUnit;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.graphar.io.ColumnType;

/**
 * Moves single values between JSON tokens and the Java values of {@link
 * org.apache.graphar.io.ObjectValueVector}, following what Spark writes for GraphAr JSON chunks.
 *
 * <ul>
 *   <li>BOOLEAN: {@code true} or {@code false}
 *   <li>INT8, INT16, INT32, INT64: an integer number within the range of the type
 *   <li>FLOAT32, FLOAT64: a number, or one of the strings {@code "NaN"}, {@code "Infinity"}, {@code
 *       "+Infinity"}, {@code "-Infinity"}, which is how Spark writes those values
 *   <li>STRING: a string
 *   <li>DATE: a string {@code yyyy-MM-dd}
 *   <li>TIMESTAMP_MILLIS: a string with a date, {@code T} or a space, and a time, optionally
 *       followed by {@code Z} or an offset such as {@code +02:00} or {@code +0200}; no offset means
 *       UTC. Written as {@code yyyy-MM-ddTHH:mm:ss.SSSZ} in UTC. Precision below a millisecond is
 *       dropped on read.
 *   <li>LIST of any of the above: an array
 * </ul>
 *
 * <p>{@code null} is a null value of any type. Other JSON shapes are errors, not conversions.
 */
final class JsonValues {
    private static final DateTimeFormatter TIMESTAMP_OUT =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter TIMESTAMP_IN =
            new DateTimeFormatterBuilder()
                    .append(DateTimeFormatter.ISO_LOCAL_DATE)
                    .appendLiteral('T')
                    .append(DateTimeFormatter.ISO_LOCAL_TIME)
                    .optionalStart()
                    .appendOffset("+HH:MM", "Z")
                    .optionalEnd()
                    .optionalStart()
                    .appendOffset("+HHMM", "Z")
                    .optionalEnd()
                    .toFormatter();

    private JsonValues() {}

    /** Returns whether JSON chunks can hold a column of {@code type}. */
    static boolean supports(ColumnType type) {
        if (type.kind() == ColumnType.Kind.LIST) {
            return type.elementType().isPresent()
                    && type.elementType().get().kind() != ColumnType.Kind.LIST
                    && supports(type.elementType().get());
        }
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
     * Reads the value whose first token is the parser's current token.
     *
     * @throws IllegalArgumentException if the JSON value does not fit {@code type}
     */
    static Object read(JsonParser parser, ColumnType type) throws IOException {
        JsonToken token = parser.currentToken();
        if (token == JsonToken.VALUE_NULL) {
            return null;
        }
        switch (type.kind()) {
            case BOOLEAN:
                if (token == JsonToken.VALUE_TRUE || token == JsonToken.VALUE_FALSE) {
                    return token == JsonToken.VALUE_TRUE;
                }
                break;
            case INT8:
                return (byte) integer(parser, token, Byte.MIN_VALUE, Byte.MAX_VALUE);
            case INT16:
                return (short) integer(parser, token, Short.MIN_VALUE, Short.MAX_VALUE);
            case INT32:
                return (int) integer(parser, token, Integer.MIN_VALUE, Integer.MAX_VALUE);
            case INT64:
                return integer(parser, token, Long.MIN_VALUE, Long.MAX_VALUE);
            case FLOAT32:
                if (token == JsonToken.VALUE_STRING) {
                    return (float) nonFinite(parser.getText());
                }
                if (token.isNumeric()) {
                    return parser.getFloatValue();
                }
                break;
            case FLOAT64:
                if (token == JsonToken.VALUE_STRING) {
                    return nonFinite(parser.getText());
                }
                if (token.isNumeric()) {
                    return parser.getDoubleValue();
                }
                break;
            case STRING:
                if (token == JsonToken.VALUE_STRING) {
                    return parser.getText();
                }
                break;
            case DATE:
                if (token == JsonToken.VALUE_STRING) {
                    try {
                        return LocalDate.parse(parser.getText());
                    } catch (DateTimeParseException exception) {
                        throw new IllegalArgumentException(
                                "'" + parser.getText() + "' is not a date yyyy-MM-dd", exception);
                    }
                }
                break;
            case TIMESTAMP_MILLIS:
                if (token == JsonToken.VALUE_STRING) {
                    return timestamp(parser.getText());
                }
                break;
            case LIST:
                if (token == JsonToken.START_ARRAY) {
                    ColumnType element = type.elementType().get();
                    List<Object> values = new ArrayList<>();
                    while (parser.nextToken() != JsonToken.END_ARRAY) {
                        values.add(read(parser, element));
                    }
                    return Collections.unmodifiableList(values);
                }
                break;
            default:
                break;
        }
        throw new IllegalArgumentException(
                "a JSON " + describe(token) + " is not a " + type.kind() + " value");
    }

    /** Writes {@code value} as a JSON value of {@code type}. */
    static void write(JsonGenerator generator, Object value, ColumnType type) throws IOException {
        if (value == null) {
            generator.writeNull();
            return;
        }
        switch (type.kind()) {
            case BOOLEAN:
                generator.writeBoolean((Boolean) value);
                return;
            case INT8:
                generator.writeNumber(integral(value, Byte.MIN_VALUE, Byte.MAX_VALUE));
                return;
            case INT16:
                generator.writeNumber(integral(value, Short.MIN_VALUE, Short.MAX_VALUE));
                return;
            case INT32:
                generator.writeNumber(integral(value, Integer.MIN_VALUE, Integer.MAX_VALUE));
                return;
            case INT64:
                generator.writeNumber(integral(value, Long.MIN_VALUE, Long.MAX_VALUE));
                return;
            case FLOAT32:
                float single = (Float) value;
                if (Float.isFinite(single)) {
                    generator.writeNumber(single);
                } else {
                    generator.writeString(nonFiniteText(single));
                }
                return;
            case FLOAT64:
                double number = (Double) value;
                if (Double.isFinite(number)) {
                    generator.writeNumber(number);
                } else {
                    generator.writeString(nonFiniteText(number));
                }
                return;
            case STRING:
                generator.writeString((String) value);
                return;
            case DATE:
                generator.writeString(((LocalDate) value).toString());
                return;
            case TIMESTAMP_MILLIS:
                generator.writeString(TIMESTAMP_OUT.format((Instant) value));
                return;
            case LIST:
                ColumnType element = type.elementType().get();
                generator.writeStartArray();
                for (Object item : (List<?>) value) {
                    write(generator, item, element);
                }
                generator.writeEndArray();
                return;
            default:
                throw new IllegalArgumentException("JSON cannot hold a " + type.kind() + " value");
        }
    }

    private static long integer(JsonParser parser, JsonToken token, long minimum, long maximum)
            throws IOException {
        if (token != JsonToken.VALUE_NUMBER_INT) {
            throw new IllegalArgumentException("a JSON " + describe(token) + " is not an integer");
        }
        if (parser.getNumberType() == JsonParser.NumberType.BIG_INTEGER) {
            throw new IllegalArgumentException(parser.getText() + " does not fit the column type");
        }
        long value = parser.getLongValue();
        if (value < minimum || value > maximum) {
            throw new IllegalArgumentException(value + " does not fit the column type");
        }
        return value;
    }

    private static long integral(Object value, long minimum, long maximum) {
        if (!(value instanceof Byte
                || value instanceof Short
                || value instanceof Integer
                || value instanceof Long)) {
            throw new IllegalArgumentException(
                    "expected an integer but got " + value.getClass().getName());
        }
        long number = ((Number) value).longValue();
        if (number < minimum || number > maximum) {
            throw new IllegalArgumentException(number + " does not fit the column type");
        }
        return number;
    }

    private static double nonFinite(String text) {
        switch (text) {
            case "NaN":
                return Double.NaN;
            case "Infinity":
            case "+Infinity":
                return Double.POSITIVE_INFINITY;
            case "-Infinity":
                return Double.NEGATIVE_INFINITY;
            default:
                throw new IllegalArgumentException("'" + text + "' is not a number");
        }
    }

    private static String nonFiniteText(double value) {
        if (Double.isNaN(value)) {
            return "NaN";
        }
        return value > 0 ? "Infinity" : "-Infinity";
    }

    private static Instant timestamp(String text) {
        if (text.length() > 10 && text.charAt(10) == ' ') {
            text = text.substring(0, 10) + 'T' + text.substring(11);
        }
        try {
            TemporalAccessor parsed = TIMESTAMP_IN.parse(text);
            Instant instant =
                    parsed.isSupported(ChronoField.OFFSET_SECONDS)
                            ? OffsetDateTime.from(parsed).toInstant()
                            : LocalDateTime.from(parsed).toInstant(ZoneOffset.UTC);
            return instant.truncatedTo(ChronoUnit.MILLIS);
        } catch (DateTimeParseException exception) {
            throw new IllegalArgumentException("'" + text + "' is not a timestamp", exception);
        }
    }

    private static String describe(JsonToken token) {
        switch (token) {
            case START_OBJECT:
                return "object";
            case START_ARRAY:
                return "array";
            case VALUE_STRING:
                return "string";
            case VALUE_NUMBER_INT:
            case VALUE_NUMBER_FLOAT:
                return "number";
            case VALUE_TRUE:
            case VALUE_FALSE:
                return "boolean";
            default:
                return token.toString();
        }
    }
}
