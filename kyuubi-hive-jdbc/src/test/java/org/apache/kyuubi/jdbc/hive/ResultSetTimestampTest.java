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
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.Calendar;
import java.util.TimeZone;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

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
      {"2026-11-01 01:30:00.123456", "America/New_York", "2026-11-01T05:30:00.123456Z"}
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
    ResultSet resultSet =
        format.equals("arrow")
            ? mock(KyuubiArrowBasedResultSet.class, CALLS_REAL_METHODS)
            : mock(KyuubiBaseResultSet.class, CALLS_REAL_METHODS);
    doReturn(timestamp).when(resultSet).getObject(1);
    doReturn(1).when(resultSet).findColumn("col");
    return resultSet;
  }
}
