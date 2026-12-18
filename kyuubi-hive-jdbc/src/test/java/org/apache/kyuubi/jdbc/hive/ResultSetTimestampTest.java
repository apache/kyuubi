/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.kyuubi.jdbc.hive;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Calendar;
import java.util.Collections;
import java.util.GregorianCalendar;
import java.util.SimpleTimeZone;
import java.util.TimeZone;
import java.util.stream.Stream;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorUnloader;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.kyuubi.jdbc.hive.arrow.ArrowColumnarBatchRow;
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.*;
import org.junit.jupiter.api.parallel.Isolated;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

@Isolated("Exercises query decoding with a different JVM default time zone")
public class ResultSetTimestampTest {

  static Stream<Arguments> timestampCases() {
    return Stream.of("thrift", "arrow")
        .flatMap(
            format ->
                Stream.of(
                        "2018-11-17 13:33:33.123456",
                        "2018-11-17 13:33:33.000000001",
                        "2018-11-17 13:33:33.123",
                        "1969-01-01 00:00:00.987654321")
                    .map(timestamp -> Arguments.of(format, timestamp)));
  }

  @ParameterizedTest
  @MethodSource("timestampCases")
  public void testCalendarTimestampPreservesPrecision(String format, String value)
      throws SQLException {
    Timestamp timestamp = Timestamp.valueOf(value);
    ResultSet resultSet = resultSet(format, timestamp);
    Calendar calendar = Calendar.getInstance();

    assertEquals(timestamp, resultSet.getTimestamp(1, calendar));
    assertEquals(timestamp, resultSet.getTimestamp("col", calendar));
    assertEquals(timestamp, resultSet.getTimestamp(1, null));
    assertEquals(timestamp, resultSet.getTimestamp("col", null));
    assertEquals(Timestamp.valueOf(value), timestamp);
  }

  static Stream<Arguments> calendarTimestampCases() {
    String[][] cases = {
      {"2026-11-11 12:00:00.123456", "UTC", "2026-11-11T12:00:00.123456Z"},
      {"2026-11-11 12:00:00.123456", "Asia/Shanghai", "2026-11-11T04:00:00.123456Z"},
      {"2026-11-11 12:00:00.000000001", "America/New_York", "2026-11-11T17:00:00.000000001Z"},
      {"2026-11-11 12:00:00.123", "Asia/Kathmandu", "2026-11-11T06:15:00.123Z"},
      {"1969-01-01 00:00:00.987654321", "Asia/Shanghai", "1968-12-31T16:00:00.987654321Z"},
      {"2026-03-08 02:30:00.123456", "America/New_York", "2026-03-08T07:30:00.123456Z"},
      {"2026-11-01 01:30:00.123456", "America/New_York", "2026-11-01T06:30:00.123456Z"}
    };
    return Stream.of("thrift", "arrow")
        .flatMap(
            format ->
                Stream.of(false, true)
                    .flatMap(
                        asString ->
                            Stream.of(cases)
                                .map(
                                    value ->
                                        Arguments.of(
                                            format, asString, value[0], value[1], value[2]))));
  }

  @ParameterizedTest
  @MethodSource("calendarTimestampCases")
  public void testCalendarTimestampUsesTimeZone(
      String format, boolean asString, String value, String timeZone, String expected)
      throws SQLException {
    Timestamp timestamp = Timestamp.valueOf(value);
    ResultSet resultSet = resultSet(format, asString ? value : timestamp);
    Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone(timeZone));
    long calendarTime = calendar.getTimeInMillis();
    Timestamp expectedTimestamp = Timestamp.from(Instant.parse(expected));

    assertEquals(expectedTimestamp, resultSet.getTimestamp(1, calendar));
    assertEquals(expectedTimestamp, resultSet.getTimestamp("col", calendar));
    assertEquals(timestamp, resultSet.getTimestamp(1, null));
    assertEquals(timestamp, resultSet.getTimestamp("col", null));
    assertEquals(Timestamp.valueOf(value), timestamp);
    assertEquals(calendarTime, calendar.getTimeInMillis());
  }

  @ParameterizedTest
  @ValueSource(strings = {"thrift", "arrow"})
  public void testCalendarTimestampReturnsNull(String format) throws SQLException {
    ResultSet resultSet = resultSet(format, null);
    Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));

    assertNull(resultSet.getTimestamp(1, calendar));
    assertNull(resultSet.getTimestamp("col", calendar));
    assertNull(resultSet.getTimestamp(1, null));
    assertNull(resultSet.getTimestamp("col", null));
  }

  private ResultSet resultSet(String format, Object timestamp) throws SQLException {
    if (format.equals("arrow")) {
      KyuubiArrowBasedResultSet resultSet =
          mock(KyuubiArrowBasedResultSet.class, CALLS_REAL_METHODS);
      resultSet.columnNames = Collections.singletonList("col");
      resultSet.normalizedColumnNames = resultSet.columnNames;
      resultSet.columnTypes = Collections.singletonList(TTypeId.STRING_TYPE);
      resultSet.columnAttributes = Collections.singletonList(null);
      resultSet.timestampAsString = true;
      resultSet.row = mock(ArrowColumnarBatchRow.class);
      doReturn(1).when(resultSet.row).numFields();
      doReturn(timestamp == null).when(resultSet.row).isNullAt(0);
      doReturn(timestamp).when(resultSet.row).get(0, TTypeId.STRING_TYPE, null, true);
      return resultSet;
    }
    KyuubiBaseResultSet resultSet = mock(KyuubiBaseResultSet.class, CALLS_REAL_METHODS);
    resultSet.columnNames = Collections.singletonList("col");
    resultSet.normalizedColumnNames = resultSet.columnNames;
    resultSet.columnTypes = Collections.singletonList(TTypeId.STRING_TYPE);
    resultSet.row = new Object[] {timestamp};
    return resultSet;
  }

  static Stream<Arguments> queryTimestampCases() {
    String[][] cases = {
      {"2026-03-08 02:30:00.123456", "UTC", "2026-03-08T02:30:00.123456Z"},
      {"2026-03-08 02:30:00.123456", "America/New_York", "2026-03-08T07:30:00.123456Z"},
      {null, "UTC", null}
    };
    return Stream.of("thrift", "arrow-string", "arrow-micros")
        .flatMap(
            format ->
                Stream.of(false, true)
                    .flatMap(
                        byLabel ->
                            Stream.of(cases)
                                .map(
                                    value ->
                                        Arguments.of(
                                            format, byLabel, value[0], value[1], value[2]))));
  }

  @ParameterizedTest
  @MethodSource("queryTimestampCases")
  public void testQueryTimestampUsesCalendarBeforeDefaultTimeZone(
      String format, boolean byLabel, String value, String timeZone, String expected)
      throws Exception {
    TimeZone original = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
      try (ResultSet resultSet = queryResultSet(format, value)) {
        Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone(timeZone));
        Timestamp actual =
            byLabel ? resultSet.getTimestamp("col", calendar) : resultSet.getTimestamp(1, calendar);
        if (expected == null) {
          assertNull(actual);
          assertTrue(resultSet.wasNull());
        } else {
          assertEquals(Timestamp.from(Instant.parse(expected)), actual);
          assertEquals(false, resultSet.wasNull());
        }
        assertEquals(resultSet.getTimestamp(1), resultSet.getTimestamp(1, null));
      }
    } finally {
      TimeZone.setDefault(original);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"thrift", "arrow-string", "arrow-micros"})
  public void testCalendarTimestampPreservesLegacyDates(String format) throws Exception {
    TimeZone original = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
      try (ResultSet resultSet = queryResultSet(format, "0001-01-01 00:00:00.123456")) {
        Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        long before = calendar.getTimeInMillis();
        Timestamp expected = resultSet.getTimestamp(1);
        assertEquals(expected, resultSet.getTimestamp(1, calendar));
        assertEquals(expected, resultSet.getTimestamp("col", calendar));
        assertEquals(before, calendar.getTimeInMillis());
      }
    } finally {
      TimeZone.setDefault(original);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"thrift", "arrow-string", "arrow-micros"})
  public void testCalendarTimestampSupportsCustomTimeZone(String format) throws Exception {
    try (ResultSet resultSet = queryResultSet(format, "2026-11-11 12:00:00.123456")) {
      Calendar calendar = Calendar.getInstance(new SimpleTimeZone(28_800_000, "Custom"));
      long before = calendar.getTimeInMillis();
      Timestamp expected = Timestamp.from(Instant.parse("2026-11-11T04:00:00.123456Z"));
      assertEquals(expected, resultSet.getTimestamp(1, calendar));
      assertEquals(expected, resultSet.getTimestamp("col", calendar));
      assertEquals(before, calendar.getTimeInMillis());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"thrift", "arrow-string"})
  public void testCalendarTimestampRejectsInvalidMonth(String format) throws Exception {
    try (ResultSet resultSet = queryResultSet(format, "2026-13-01 12:00:00")) {
      Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
      assertThrows(SQLException.class, () -> resultSet.getTimestamp(1));
      assertThrows(SQLException.class, () -> resultSet.getTimestamp(1, calendar));
      assertThrows(SQLException.class, () -> resultSet.getTimestamp("col", calendar));
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"thrift", "arrow"})
  public void testCalendarTimestampPreservesJulianLeapDay(String format) throws SQLException {
    TimeZone original = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
      Timestamp timestamp = Timestamp.valueOf("1500-02-29 00:00:00.123456789");
      ResultSet resultSet = resultSet(format, timestamp);
      Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
      assertEquals(timestamp, resultSet.getTimestamp(1, calendar));
      assertEquals(timestamp, resultSet.getTimestamp("col", calendar));
    } finally {
      TimeZone.setDefault(original);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"thrift", "arrow-string", "arrow-micros"})
  public void testCalendarTimestampHonorsGregorianCutover(String format) throws Exception {
    try (ResultSet resultSet = queryResultSet(format, "0001-01-01 00:00:00.123456")) {
      GregorianCalendar calendar = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
      calendar.setGregorianChange(new java.util.Date(Long.MIN_VALUE));
      long before = calendar.getTimeInMillis();
      Timestamp expected = Timestamp.from(Instant.parse("0001-01-01T00:00:00.123456Z"));
      assertEquals(expected, resultSet.getTimestamp(1, calendar));
      assertEquals(expected, resultSet.getTimestamp("col", calendar));
      assertEquals(before, calendar.getTimeInMillis());
      assertEquals(new java.util.Date(Long.MIN_VALUE), calendar.getGregorianChange());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"thrift", "arrow-string"})
  public void testCalendarTimestampAcceptsLegacyTimeFields(String format) throws Exception {
    TimeZone original = TimeZone.getDefault();
    try {
      TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
      try (ResultSet resultSet = queryResultSet(format, "2026-01-01 -1:00:00.123456789")) {
        Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
        assertEquals(resultSet.getTimestamp(1), resultSet.getTimestamp(1, calendar));
        assertEquals(resultSet.getTimestamp(1), resultSet.getTimestamp("col", calendar));
      }
    } finally {
      TimeZone.setDefault(original);
    }
  }

  private ResultSet queryResultSet(String format, String value) throws Exception {
    KyuubiConnection connection = mock(KyuubiConnection.class);
    doReturn(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6).when(connection).getProtocol();
    TCLIService.Iface client = mock(TCLIService.Iface.class);
    TRowSet rows = new TRowSet();
    ResultSet resultSet;
    if (format.equals("thrift")) {
      rows.addToColumns(
          TColumn.stringVal(
              new TStringColumn(
                  Collections.singletonList(value == null ? "" : value),
                  ByteBuffer.wrap(new byte[] {(byte) (value == null ? 1 : 0)}))));
      resultSet =
          new KyuubiQueryResultSet.Builder(connection)
              .setClient(client)
              .setSchema(
                  Collections.singletonList("col"),
                  Collections.singletonList(TTypeId.TIMESTAMP_TYPE))
              .build();
    } else {
      KyuubiArrowQueryResultSet arrow =
          new KyuubiArrowQueryResultSet.Builder(connection)
              .setClient(client)
              .setSchema(
                  Collections.singletonList("col"),
                  Collections.singletonList(TTypeId.TIMESTAMP_TYPE),
                  Collections.singletonList(new JdbcColumnAttributes("UTC")))
              .setTimestampAsString(format.equals("arrow-string"))
              .build();
      resultSet = arrow;
      arrow.root.allocateNew();
      if (value != null) {
        if (format.equals("arrow-string")) {
          ((VarCharVector) arrow.root.getVector(0))
              .setSafe(0, value.getBytes(StandardCharsets.UTF_8));
        } else {
          Instant instant = Instant.parse(value.replace(' ', 'T') + "Z");
          ((TimeStampMicroTZVector) arrow.root.getVector(0))
              .setSafe(0, instant.getEpochSecond() * 1_000_000L + instant.getNano() / 1_000L);
        }
      }
      arrow.root.setRowCount(1);
      ByteArrayOutputStream output = new ByteArrayOutputStream();
      try (ArrowRecordBatch batch = new VectorUnloader(arrow.root).getRecordBatch();
          WriteChannel channel = new WriteChannel(Channels.newChannel(output))) {
        MessageSerializer.serialize(channel, batch);
      }
      arrow.root.clear();
      rows.addToColumns(
          TColumn.binaryVal(
              new TBinaryColumn(
                  Collections.singletonList(ByteBuffer.wrap(output.toByteArray())),
                  ByteBuffer.wrap(new byte[] {0}))));
    }
    TFetchResultsResp response = new TFetchResultsResp(new TStatus(TStatusCode.SUCCESS_STATUS));
    response.setResults(rows);
    doReturn(response).when(client).FetchResults(any(TFetchResultsReq.class));
    assertTrue(resultSet.next());
    return resultSet;
  }
}
