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

import java.util.Properties;

import org.apache.hadoop.conf.Configuration;
import org.apache.impala.extdatasource.jdbc.conf.JdbcStorageConfig;
import org.junit.Before;
import org.junit.Test;

public class MySqlDatabaseAccessorTest {
  private static final String URL = "jdbc:mysql://localhost:3306/functional";
  private final Configuration conf_ = new Configuration(false);
  private final MySqlDatabaseAccessor accessor_ = new MySqlDatabaseAccessor() {
    @Override
    protected Properties getDefaultDBCPProperties() {
      return new Properties();
    }
  };

  @Before
  public void setUp() {
    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(), URL);
    conf_.set(JdbcStorageConfig.JDBC_DRIVER_CLASS.getPropertyName(),
        "com.mysql.cj.jdbc.Driver");
    conf_.set(JdbcStorageConfig.JDBC_DRIVER_URL.getPropertyName(), "file:///driver.jar");
  }

  @Test
  public void testDefaultFetchSizeEnablesCursorFetching() {
    assertEquals(URL + "?useCursorFetch=true", connectionUrl());
  }

  @Test
  public void testPositiveFetchSizeAppendsCursorFetchingToExistingOptions() {
    conf_.setInt(JdbcStorageConfig.JDBC_FETCH_SIZE.getPropertyName(), 50);
    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(), URL + "?sslMode=DISABLED");
    conf_.set(JdbcStorageConfig.JDBC_OPTIONS.getPropertyName(),
        "characterEncoding=UTF-8");
    assertEquals(URL + "?sslMode=DISABLED&characterEncoding=UTF-8&useCursorFetch=true",
        connectionUrl());
  }

  @Test
  public void testExplicitCursorSettingTakesPrecedence() {
    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(),
        URL + "?useCursorFetch=false");
    assertEquals(URL + "?useCursorFetch=false", connectionUrl());

    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(), URL + "?sslMode=DISABLED");
    conf_.set(JdbcStorageConfig.JDBC_OPTIONS.getPropertyName(), "useCursorFetch=false");
    assertEquals(URL + "?sslMode=DISABLED&useCursorFetch=false", connectionUrl());

    conf_.unset(JdbcStorageConfig.JDBC_OPTIONS.getPropertyName());
    conf_.set("dbcp.connectionProperties",
        "characterEncoding=UTF-8;useCursorFetch=false");
    assertEquals(URL + "?sslMode=DISABLED", connectionUrl());
  }

  @Test
  public void testDisabledServerPrepStmtsSkipsAutomaticCursorFetching() {
    conf_.setInt(JdbcStorageConfig.JDBC_FETCH_SIZE.getPropertyName(), 50);
    String url = URL + "?useServerPrepStmts=false&sslMode=DISABLED";
    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(), url);
    assertEquals(url, connectionUrl());

    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(), URL);
    conf_.set(JdbcStorageConfig.JDBC_OPTIONS.getPropertyName(), "useServerPrepStmts=no");
    assertEquals(URL + "?useServerPrepStmts=no", connectionUrl());

    conf_.unset(JdbcStorageConfig.JDBC_OPTIONS.getPropertyName());
    conf_.set("dbcp.connectionProperties", "useServerPrepStmts=false");
    assertEquals(URL, connectionUrl());
  }

  @Test
  public void testZeroFetchSizeLeavesUrlUnchanged() {
    conf_.setInt(JdbcStorageConfig.JDBC_FETCH_SIZE.getPropertyName(), 0);
    assertEquals(URL, connectionUrl());
  }

  @Test
  public void testOtherDriverLeavesUrlUnchanged() {
    conf_.set(JdbcStorageConfig.JDBC_DRIVER_CLASS.getPropertyName(),
        "org.mariadb.jdbc.Driver");
    assertEquals(URL, connectionUrl());
  }

  private String connectionUrl() {
    return accessor_.getConnectionPoolProperties(conf_).getProperty("url");
  }
}
