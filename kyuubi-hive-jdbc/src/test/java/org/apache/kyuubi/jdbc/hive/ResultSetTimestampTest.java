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
    Calendar calendar = Calendar.getInstance(TimeZone.getTimeZone("UTC"));

    assertEquals(timestamp, resultSet.getTimestamp(1, calendar));
    assertEquals(timestamp, resultSet.getTimestamp("col", calendar));
    assertEquals(timestamp, resultSet.getTimestamp(1, null));
    assertEquals(timestamp, resultSet.getTimestamp("col", null));
    assertEquals(Timestamp.valueOf(value), timestamp);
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

  private ResultSet resultSet(String format, Timestamp timestamp) throws SQLException {
    ResultSet resultSet =
        format.equals("arrow")
            ? mock(KyuubiArrowBasedResultSet.class, CALLS_REAL_METHODS)
            : mock(KyuubiBaseResultSet.class, CALLS_REAL_METHODS);
    doReturn(timestamp).when(resultSet).getTimestamp(1);
    doReturn(1).when(resultSet).findColumn("col");
    return resultSet;
  }
}
