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
import static org.junit.Assert.assertNotEquals;

import java.util.Properties;

import org.apache.hadoop.conf.Configuration;
import org.apache.impala.extdatasource.jdbc.conf.JdbcStorageConfig;
import org.junit.Before;
import org.junit.Test;

public class MsSqlDatabaseAccessorTest {
  private static final String URL =
      "jdbc:sqlserver://localhost:1433;databaseName=functional";
  private final Configuration conf_ = new Configuration(false);
  private final MsSqlDatabaseAccessor accessor_ = new MsSqlDatabaseAccessor() {
    @Override
    protected Properties getDefaultDBCPProperties() {
      return new Properties();
    }
  };

  @Before
  public void setUp() {
    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(), URL);
    conf_.set(JdbcStorageConfig.JDBC_DRIVER_CLASS.getPropertyName(),
        "com.microsoft.sqlserver.jdbc.SQLServerDriver");
    conf_.set(JdbcStorageConfig.JDBC_DRIVER_URL.getPropertyName(), "file:///driver.jar");
  }

  @Test
  public void testDefaultFetchSizeEnablesCursorFetching() {
    assertEquals(URL + ";selectMethod=cursor", connectionUrl());
  }

  @Test
  public void testPositiveFetchSizeWithTrailingDelimiter() {
    conf_.setInt(JdbcStorageConfig.JDBC_FETCH_SIZE.getPropertyName(), 50);
    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(), URL + ";");
    assertEquals(URL + ";selectMethod=cursor", connectionUrl());
  }

  @Test
  public void testExplicitUrlSelectMethodTakesPrecedence() {
    String url = URL + "; SeLeCtMeThOd = direct;applicationName=impala";
    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(), url);
    assertEquals(url, connectionUrl());
  }

  @Test
  public void testBracedPropertyValueDoesNotSetSelectMethod() {
    String url = URL + ";applicationName={impala}}test;selectMethod=direct}";
    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(), url);
    assertEquals(url + ";selectMethod=cursor", connectionUrl());
  }

  @Test
  public void testDbcpSelectMethodTakesPrecedenceAndSeparatesPools() {
    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(), URL + ";selectMethod=cursor");
    Properties cursor = accessor_.getConnectionPoolProperties(conf_);
    conf_.set("dbcp.connectionProperties", "applicationName=impala;SelectMethod=direct");
    Properties direct = accessor_.getConnectionPoolProperties(conf_);
    assertEquals(cursor.getProperty("url"), direct.getProperty("url"));
    assertEquals("applicationName=impala;SelectMethod=direct",
        direct.getProperty("connectionProperties"));
    assertNotEquals(accessor_.getDataSourceCacheKey(cursor),
        accessor_.getDataSourceCacheKey(direct));

    conf_.set(JdbcStorageConfig.JDBC_URL.getPropertyName(), URL);
    assertEquals(URL, connectionUrl());
  }

  @Test
  public void testZeroFetchSizeUsesDriverDefault() {
    conf_.setInt(JdbcStorageConfig.JDBC_FETCH_SIZE.getPropertyName(), 0);
    assertEquals(URL, connectionUrl());
  }

  @Test
  public void testOtherDriverUsesDriverDefault() {
    conf_.set(JdbcStorageConfig.JDBC_DRIVER_CLASS.getPropertyName(),
        "net.sourceforge.jtds.jdbc.Driver");
    assertEquals(URL, connectionUrl());
  }

  private String connectionUrl() {
    return accessor_.getConnectionPoolProperties(conf_).getProperty("url");
  }
}
