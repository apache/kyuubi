/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.kyuubi.jdbc.hive;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.stream.Stream;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

public class KyuubiResultSetFindColumnTest {

  @FunctionalInterface
  private interface ResultSetFactory {
    ResultSet create(String... normalizedColumnNames);
  }

  private static ResultSet thriftResultSet(String... names) {
    KyuubiBaseResultSet resultSet =
        new KyuubiBaseResultSet() {
          @Override
          public boolean next() {
            return false;
          }

          @Override
          public void close() {}
        };
    resultSet.normalizedColumnNames = Arrays.asList(names);
    return resultSet;
  }

  private static ResultSet arrowResultSet(String... names) {
    KyuubiArrowBasedResultSet resultSet =
        new KyuubiArrowBasedResultSet() {
          @Override
          public boolean next() {
            return false;
          }
        };
    resultSet.normalizedColumnNames = Arrays.asList(names);
    return resultSet;
  }

  private static Stream<ResultSetFactory> factories() {
    return Stream.of(
        KyuubiResultSetFindColumnTest::thriftResultSet,
        KyuubiResultSetFindColumnTest::arrowResultSet);
  }

  @ParameterizedTest
  @MethodSource("factories")
  public void testFullLabelWinsOverUnqualifiedMatch(ResultSetFactory factory) throws SQLException {
    ResultSet resultSet = factory.create("src.id", "id");
    assertEquals(2, resultSet.findColumn("id"));
    assertEquals(2, resultSet.findColumn("ID"));
    assertEquals(1, resultSet.findColumn("src.id"));
    assertEquals(1, resultSet.findColumn("SRC.ID"));

    assertEquals(1, factory.create("id", "src.id").findColumn("id"));
  }

  @ParameterizedTest
  @MethodSource("factories")
  public void testUnqualifiedMatchWithoutFullLabel(ResultSetFactory factory) throws SQLException {
    ResultSet resultSet = factory.create("other", "a.id", "b.id");
    assertEquals(2, resultSet.findColumn("id"));
    assertEquals(3, resultSet.findColumn("b.id"));
  }

  @ParameterizedTest
  @MethodSource("factories")
  public void testFirstOfDuplicateLabels(ResultSetFactory factory) throws SQLException {
    assertEquals(2, factory.create("src.id", "id", "id").findColumn("id"));
  }

  @ParameterizedTest
  @MethodSource("factories")
  public void testUnknownColumn(ResultSetFactory factory) {
    ResultSet resultSet = factory.create("src.id", "id");
    assertThrows(SQLException.class, () -> resultSet.findColumn("src"));
    assertThrows(SQLException.class, () -> resultSet.findColumn(null));
  }
}
