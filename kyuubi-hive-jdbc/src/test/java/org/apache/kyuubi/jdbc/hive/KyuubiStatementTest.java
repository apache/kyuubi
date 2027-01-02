/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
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
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import java.util.List;
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.TProtocolVersion;
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.TTypeId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class KyuubiStatementTest {

  @Test
  public void testSetFetchSize1() throws SQLException {
    try (KyuubiStatement stmt = new KyuubiStatement(null, null, null)) {
      stmt.setFetchSize(123);
      assertEquals(123, stmt.getFetchSize());
    }
  }

  @Test
  public void testSetFetchSize2() throws SQLException {
    try (KyuubiStatement stmt = new KyuubiStatement(null, null, null)) {
      int initial = stmt.getFetchSize();
      stmt.setFetchSize(0);
      assertEquals(initial, stmt.getFetchSize());
    }
  }

  @Test
  public void testSetFetchSize3() throws SQLException {
    assertThrows(
        SQLException.class,
        () -> {
          try (KyuubiStatement stmt = new KyuubiStatement(null, null, null)) {
            stmt.setFetchSize(-1);
          }
        });
  }

  private static ResultSet newResultSet(boolean arrow) throws SQLException {
    KyuubiConnection connection = mock(KyuubiConnection.class);
    when(connection.getProtocol()).thenReturn(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6);
    List<String> names = Collections.singletonList("id");
    List<TTypeId> types = Collections.singletonList(TTypeId.BIGINT_TYPE);
    return arrow
        ? new KyuubiArrowQueryResultSet.Builder(connection).setSchema(names, types).build()
        : new KyuubiQueryResultSet.Builder(connection).setSchema(names, types).build();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testResultSetIgnoresZeroFetchSize(boolean arrow) throws SQLException {
    try (ResultSet resultSet = newResultSet(arrow)) {
      int initial = resultSet.getFetchSize();
      resultSet.setFetchSize(0);
      assertEquals(initial, resultSet.getFetchSize());
      resultSet.setFetchSize(2);
      resultSet.setFetchSize(1);
      resultSet.setFetchSize(0);
      resultSet.setFetchSize(0);
      assertEquals(1, resultSet.getFetchSize());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testNegativeResultSetFetchSize(boolean arrow) throws SQLException {
    try (ResultSet resultSet = newResultSet(arrow)) {
      resultSet.setFetchSize(1);
      assertThrows(KyuubiSQLException.class, () -> resultSet.setFetchSize(-1));
      assertEquals(1, resultSet.getFetchSize());
      resultSet.setFetchSize(2);
      assertEquals(2, resultSet.getFetchSize());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testSetFetchSizeOnClosedResultSet(boolean arrow) throws SQLException {
    ResultSet resultSet = newResultSet(arrow);
    resultSet.close();
    assertThrows(SQLException.class, () -> resultSet.setFetchSize(0));
    SQLException error = assertThrows(SQLException.class, () -> resultSet.setFetchSize(-1));
    assertEquals("Resultset is closed", error.getMessage());
  }

  @Test
  public void testaddBatch() throws SQLException {
    assertThrows(
        SQLException.class,
        () -> {
          try (KyuubiStatement stmt = new KyuubiStatement(null, null, null)) {
            stmt.addBatch(null);
          }
        });
  }
}
