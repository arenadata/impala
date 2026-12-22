// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package org.apache.impala.extdatasource.jdbc.dao;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;

import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.hadoop.conf.Configuration;
import org.apache.impala.extdatasource.jdbc.JdbcDataSource;
import org.apache.impala.extdatasource.jdbc.conf.DatabaseType;
import org.apache.impala.extdatasource.thrift.TCloseParams;
import org.apache.impala.extdatasource.thrift.TColumnDesc;
import org.apache.impala.extdatasource.thrift.TGetNextParams;
import org.apache.impala.extdatasource.thrift.TGetNextResult;
import org.apache.impala.extdatasource.thrift.TOpenParams;
import org.apache.impala.extdatasource.thrift.TOpenResult;
import org.apache.impala.extdatasource.thrift.TTableSchema;
import org.apache.impala.thrift.TColumnType;
import org.apache.impala.thrift.TErrorCode;
import org.apache.impala.thrift.TPrimitiveType;
import org.apache.impala.thrift.TScalarType;
import org.apache.impala.thrift.TTypeNode;
import org.apache.impala.thrift.TTypeNodeType;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;
import org.mockito.InOrder;
import org.mockito.MockedStatic;

@RunWith(Parameterized.class)
public class JdbcDataSourceReadErrorTest {
  @Parameters(name = "{0}")
  public static DatabaseType[] databaseTypes() {
    return DatabaseType.values();
  }

  private final DatabaseType databaseType_;
  private final BasicDataSource pool_ = mock(BasicDataSource.class);
  private final Connection conn_ = mock(Connection.class);
  private final PreparedStatement stmt_ = mock(PreparedStatement.class);
  private final ResultSet rows_ = mock(ResultSet.class);

  public JdbcDataSourceReadErrorTest(DatabaseType databaseType) {
    databaseType_ = databaseType;
  }

  @Before
  public void setUp() throws SQLException {
    when(pool_.getConnection()).thenReturn(conn_);
    when(conn_.prepareStatement(anyString(), eq(ResultSet.TYPE_FORWARD_ONLY),
        eq(ResultSet.CONCUR_READ_ONLY))).thenReturn(stmt_);
    when(stmt_.executeQuery()).thenReturn(rows_);
    when(rows_.getMetaData()).thenReturn(mock(ResultSetMetaData.class));
    when(rows_.getObject(1)).thenReturn(1);
  }

  @Test
  public void testCursorAdvanceFailureAfterRows() throws Exception {
    when(rows_.next()).thenReturn(true, true, true)
        .thenThrow(new SQLException("cursor fetch failed", "HY000"));
    when(rows_.getInt(1)).thenReturn(11, 12, 13);
    assertReadFailure("Error while retrieving next batch of rows: cursor fetch failed");
  }

  @Test
  public void testColumnReadFailureAfterRows() throws Exception {
    when(rows_.next()).thenReturn(true);
    when(rows_.getInt(1)).thenReturn(11, 12, 13)
        .thenThrow(new SQLException("invalid integer", "22018"));
    assertReadFailure("Error while reading JDBC column value: invalid integer");
  }

  @Test
  public void testClosesResourcesAtEndOfScan() throws SQLException {
    when(rows_.next()).thenReturn(true, true, true, false);
    when(rows_.getInt(1)).thenReturn(11, 12, 13);
    JdbcDataSource source = new JdbcDataSource();
    String handle = openSource(source);
    TGetNextParams next = new TGetNextParams().setScan_handle(handle);
    try {
      assertFalse(source.getNext(next).isEos());
      verify(rows_, never()).close();

      TGetNextResult last = source.getNext(next);
      assertEquals(TErrorCode.OK, last.getStatus().getStatus_code());
      assertTrue(last.isEos());
      assertEquals(1, last.getRows().getNum_rows());
      assertEquals(Collections.singletonList(13),
          last.getRows().getCols().get(0).getInt_vals());
      assertResourcesClosed();
      assertTrue(source.getNext(next).isEos());
    } finally {
      TCloseParams close = new TCloseParams().setScan_handle(handle);
      assertEquals(TErrorCode.OK, source.close(close).getStatus().getStatus_code());
    }
    verify(pool_).invalidateConnection(conn_);
  }

  private void assertReadFailure(String message) throws SQLException {
    JdbcDataSource source = new JdbcDataSource();
    String handle = openSource(source);
    TGetNextParams next = new TGetNextParams().setScan_handle(handle);
    try {
      TGetNextResult first = source.getNext(next);
      assertEquals(TErrorCode.OK, first.getStatus().getStatus_code());
      assertEquals(2, first.getRows().getNum_rows());
      assertEquals(Arrays.asList(11, 12), first.getRows().getCols().get(0).getInt_vals());
      assertFalse(first.isEos());

      // The second batch contains a valid row before the failure. Discard that batch.
      TGetNextResult failed = source.getNext(next);
      assertEquals(TErrorCode.RUNTIME_ERROR, failed.getStatus().getStatus_code());
      assertEquals(Collections.singletonList(message),
          failed.getStatus().getError_msgs());
      assertFalse(failed.isSetRows());
      assertFalse(failed.isEos());

      assertResourcesClosed();
    } finally {
      TCloseParams close = new TCloseParams().setScan_handle(handle);
      assertEquals(TErrorCode.OK, source.close(close).getStatus().getStatus_code());
    }
  }

  private String openSource(JdbcDataSource source) {
    GenericJdbcDatabaseAccessor accessor =
        (GenericJdbcDatabaseAccessor) DatabaseAccessorFactory.getAccessor(databaseType_);
    accessor.dbcpDataSource = pool_;
    try (MockedStatic<DatabaseAccessorFactory> factory =
        mockStatic(DatabaseAccessorFactory.class)) {
      factory.when(() -> DatabaseAccessorFactory.getAccessor(any(Configuration.class)))
          .thenReturn(accessor);
      TOpenResult open = source.open(openParams());
      assertEquals(TErrorCode.OK, open.getStatus().getStatus_code());
      return open.getScan_handle();
    }
  }

  private void assertResourcesClosed() throws SQLException {
    InOrder cleanup = inOrder(rows_, stmt_, pool_);
    cleanup.verify(rows_).close();
    cleanup.verify(stmt_).close();
    cleanup.verify(pool_).invalidateConnection(conn_);
  }

  private TOpenParams openParams() {
    TTypeNode type = new TTypeNode().setType(TTypeNodeType.SCALAR)
        .setScalar_type(new TScalarType().setType(TPrimitiveType.INT));
    TColumnDesc column = new TColumnDesc().setName("value")
        .setType(new TColumnType().setTypes(Collections.singletonList(type)));
    return new TOpenParams()
        .setInit_string(String.format("{\"database.type\":\"%s\","
            + "\"table\":\"test_table\",\"jdbc.url\":\"jdbc:test\","
            + "\"jdbc.driver\":\"test.Driver\","
            + "\"driver.url\":\"file:///test-driver.jar\",\"jdbc.fetch.size\":\"2\"}",
            databaseType_))
        .setBatch_size(2)
        .setRow_schema(new TTableSchema().setCols(Collections.singletonList(column)))
        .setPredicates(Collections.emptyList());
  }
}
