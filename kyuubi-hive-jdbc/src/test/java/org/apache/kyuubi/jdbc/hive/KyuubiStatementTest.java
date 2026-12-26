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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Matchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Collections;
import org.apache.kyuubi.shaded.hive.service.rpc.thrift.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class KyuubiStatementTest {

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testClosePreviousResultSetAfterReuse(boolean closeBeforeReuse) throws Exception {
    TCLIService.Iface client = mock(TCLIService.Iface.class);
    TOperationHandle first = operationHandle(1, true);
    TOperationHandle second = operationHandle(2, true);
    TRowSet rows = new TRowSet(0L, Collections.emptyList());
    rows.addToColumns(
        TColumn.i32Val(new TI32Column(Collections.singletonList(2), ByteBuffer.allocate(1))));
    TFetchResultsResp fetch = new TFetchResultsResp(new TStatus(TStatusCode.SUCCESS_STATUS));
    fetch.setResults(rows);
    when(client.FetchResults(
            new TFetchResultsReq(
                second, TFetchOrientation.FETCH_NEXT, KyuubiStatement.DEFAULT_FETCH_SIZE)))
        .thenReturn(fetch);

    try (KyuubiStatement stmt = newStatement(client, first, second, false)) {
      ResultSet previous = stmt.executeQuery("SELECT 1");
      if (closeBeforeReuse) {
        previous.close();
      }
      try (ResultSet current = stmt.executeQuery("SELECT 2")) {
        assertTrue(previous.isClosed());
        verify(client).CloseOperation(new TCloseOperationReq(first));
        previous.close();
        previous.close();
        verify(client, never()).CloseOperation(new TCloseOperationReq(second));
        assertTrue(current.next());
        assertEquals(2, current.getInt(1));
      }
    }
    verify(client).CloseOperation(new TCloseOperationReq(first));
    verify(client).CloseOperation(new TCloseOperationReq(second));
  }

  @Test
  public void testExecuteWithoutResultClosesPreviousArrowResultSet() throws Exception {
    TCLIService.Iface client = mock(TCLIService.Iface.class);
    TOperationHandle first = operationHandle(1, true);
    TOperationHandle second = operationHandle(2, false);
    try (KyuubiStatement stmt = newStatement(client, first, second, true)) {
      ResultSet previous = stmt.executeQuery("SELECT 1");
      assertInstanceOf(KyuubiArrowQueryResultSet.class, previous);
      assertFalse(stmt.execute("CREATE TABLE t (id INT)"));
      assertTrue(previous.isClosed());
      assertNull(stmt.getResultSet());
      previous.close();
      verify(client, never()).CloseOperation(new TCloseOperationReq(second));
    }
    verify(client).CloseOperation(new TCloseOperationReq(first));
    verify(client).CloseOperation(new TCloseOperationReq(second));
  }

  private static TOperationHandle operationHandle(int id, boolean hasResultSet) {
    THandleIdentifier identifier =
        new THandleIdentifier(ByteBuffer.allocate(16).putInt(0, id), ByteBuffer.allocate(16));
    return new TOperationHandle(identifier, TOperationType.EXECUTE_STATEMENT, hasResultSet);
  }

  private static TGetOperationStatusResp finished(TOperationHandle handle) {
    TGetOperationStatusResp status =
        new TGetOperationStatusResp(new TStatus(TStatusCode.SUCCESS_STATUS));
    status.setOperationState(TOperationState.FINISHED_STATE);
    status.setHasResultSet(handle.isHasResultSet());
    return status;
  }

  private static KyuubiStatement newStatement(
      TCLIService.Iface client, TOperationHandle first, TOperationHandle second, boolean arrow)
      throws Exception {
    KyuubiConnection connection = mock(KyuubiConnection.class);
    when(connection.getProtocol()).thenReturn(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6);
    TStatus success = new TStatus(TStatusCode.SUCCESS_STATUS);
    TExecuteStatementResp firstResponse = new TExecuteStatementResp(success);
    firstResponse.setOperationHandle(first);
    TExecuteStatementResp secondResponse = new TExecuteStatementResp(success);
    secondResponse.setOperationHandle(second);
    when(client.ExecuteStatement(any(TExecuteStatementReq.class)))
        .thenReturn(firstResponse, secondResponse);
    when(client.GetOperationStatus(any(TGetOperationStatusReq.class)))
        .thenReturn(finished(first), finished(second));
    when(client.CloseOperation(any(TCloseOperationReq.class)))
        .thenReturn(new TCloseOperationResp(success));

    TGetResultSetMetadataResp metadata = new TGetResultSetMetadataResp(new TStatus(success));
    if (arrow) {
      metadata.getStatus().addToInfoMessages("__kyuubi_operation_result_format__=arrow");
    }
    TTypeDesc type = new TTypeDesc();
    type.addToTypes(TTypeEntry.primitiveEntry(new TPrimitiveTypeEntry(TTypeId.INT_TYPE)));
    metadata.setSchema(new TTableSchema(Collections.singletonList(new TColumnDesc("n", type, 0))));
    when(client.GetResultSetMetadata(any(TGetResultSetMetadataReq.class))).thenReturn(metadata);
    return new KyuubiStatement(connection, client, new TSessionHandle());
  }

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
