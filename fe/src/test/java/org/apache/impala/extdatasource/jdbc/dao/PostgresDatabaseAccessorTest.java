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

import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.Collections;

import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.hadoop.conf.Configuration;
import org.apache.impala.extdatasource.jdbc.conf.JdbcStorageConfig;
import org.apache.impala.extdatasource.jdbc.exception.JdbcDatabaseAccessException;
import org.apache.impala.extdatasource.thrift.TColumnDesc;
import org.apache.impala.thrift.TColumnData;
import org.apache.impala.thrift.TColumnType;
import org.apache.impala.thrift.TPrimitiveType;
import org.apache.impala.thrift.TScalarType;
import org.apache.impala.thrift.TTypeNode;
import org.apache.impala.thrift.TTypeNodeType;
import org.junit.Before;
import org.junit.Test;
import org.mockito.InOrder;

public class PostgresDatabaseAccessorTest {
  private static final String QUERY = "SELECT id FROM t";

  private final PostgresDatabaseAccessor accessor_ = new PostgresDatabaseAccessor();
  private final BasicDataSource pool_ = mock(BasicDataSource.class);
  private final Connection conn_ = mock(Connection.class);
  private final PreparedStatement stmt_ = mock(PreparedStatement.class);
  private final ResultSet rows_ = mock(ResultSet.class);
  private final Configuration conf_ = new Configuration(false);

  @Before
  public void setUp() throws SQLException {
    accessor_.dbcpDataSource = pool_;
    conf_.set(JdbcStorageConfig.QUERY.getPropertyName(), QUERY);
    when(pool_.getConnection()).thenReturn(conn_);
    when(conn_.prepareStatement(QUERY, ResultSet.TYPE_FORWARD_ONLY,
        ResultSet.CONCUR_READ_ONLY)).thenReturn(stmt_);
    when(stmt_.executeQuery()).thenReturn(rows_);
    when(rows_.getMetaData()).thenReturn(mock(ResultSetMetaData.class));
  }

  @Test
  public void testPositiveFetchSizeStartsCursorReads() throws Exception {
    conf_.setInt(JdbcStorageConfig.JDBC_FETCH_SIZE.getPropertyName(), 37);
    JdbcRecordIterator iterator = accessor_.getRecordIterator(conf_, -1, 0);
    iterator.close();
    accessor_.close(iterator.getConnection(), true);

    InOrder calls = inOrder(conn_, stmt_, rows_, pool_);
    calls.verify(conn_).setAutoCommit(false);
    calls.verify(conn_).prepareStatement(QUERY, ResultSet.TYPE_FORWARD_ONLY,
        ResultSet.CONCUR_READ_ONLY);
    calls.verify(stmt_).setFetchSize(37);
    calls.verify(stmt_).executeQuery();
    calls.verify(rows_).close();
    calls.verify(stmt_).close();
    calls.verify(pool_).invalidateConnection(conn_);
  }

  @Test
  public void testZeroFetchSizeKeepsDriverDefaultMode() throws Exception {
    conf_.setInt(JdbcStorageConfig.JDBC_FETCH_SIZE.getPropertyName(), 0);
    JdbcRecordIterator iterator = accessor_.getRecordIterator(conf_, -1, 0);
    verify(conn_, never()).setAutoCommit(false);
    verify(stmt_).setFetchSize(0);
    iterator.close();
    accessor_.close(iterator.getConnection(), true);
  }

  @Test
  public void testExecuteFailureClosesStatementAndConnection() throws Exception {
    SQLException error = new SQLException("execute failed");
    when(stmt_.executeQuery()).thenThrow(error);
    try {
      accessor_.getRecordIterator(conf_, -1, 0);
      fail("Expected execute to fail");
    } catch (JdbcDatabaseAccessException e) {
      assertSame(error, e.getCause());
    }
    verify(stmt_).setFetchSize(1000);
    verify(stmt_).close();
    verify(pool_).invalidateConnection(conn_);
  }

  @Test
  public void testReadFailureIsNotNull() throws Exception {
    SQLException error = new SQLException("column read failed");
    when(rows_.getObject(1)).thenReturn(1);
    when(rows_.getInt(1)).thenThrow(error);
    TTypeNode type = new TTypeNode().setType(TTypeNodeType.SCALAR)
        .setScalar_type(new TScalarType().setType(TPrimitiveType.INT));
    TColumnDesc column = new TColumnDesc().setName("id")
        .setType(new TColumnType().setTypes(Collections.singletonList(type)));
    JdbcRecordIterator iterator = accessor_.getRecordIterator(conf_, -1, 0);
    try {
      iterator.next(Collections.singletonList(column),
          Collections.singletonList(new TColumnData()));
      fail("Expected column read to fail");
    } catch (JdbcDatabaseAccessException e) {
      assertSame(error, e.getCause());
    } finally {
      iterator.close();
      accessor_.close(iterator.getConnection(), true);
    }
  }

  @Test
  public void testCursorCloseFailureStillClosesStatement() throws Exception {
    SQLException error = new SQLException("cursor close failed");
    doThrow(error).when(rows_).close();
    JdbcRecordIterator iterator = accessor_.getRecordIterator(conf_, -1, 0);
    try {
      iterator.close();
      fail("Expected cursor close to fail");
    } catch (JdbcDatabaseAccessException e) {
      assertSame(error, e.getCause());
    } finally {
      accessor_.close(iterator.getConnection(), true);
    }
    verify(stmt_).close();
  }
}
