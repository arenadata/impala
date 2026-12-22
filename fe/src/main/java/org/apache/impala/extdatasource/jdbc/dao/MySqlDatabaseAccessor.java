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

import java.util.Properties;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;

/**
 * MySQL specific data accessor. This is needed because MySQL JDBC drivers do not support
 * generic LIMIT and OFFSET escape functions
 */
public class MySqlDatabaseAccessor extends GenericJdbcDatabaseAccessor {
  private static final Pattern URL_CURSOR_FETCH_OVERRIDE = Pattern.compile(
      "(?:^|&)\\s*(?:useCursorFetch\\s*=|"
          + "useServerPrepStmts\\s*=\\s*(?:false|no)\\s*(?:&|$))",
      Pattern.CASE_INSENSITIVE);
  private static final Pattern DBCP_CURSOR_FETCH_OVERRIDE = Pattern.compile(
      "(?:^|;)\\s*(?:useCursorFetch\\s*=|"
          + "useServerPrepStmts\\s*=\\s*(?:false|no)\\s*(?:;|$))",
      Pattern.CASE_INSENSITIVE);

  @Override
  protected Properties getConnectionPoolProperties(Configuration conf) {
    Properties props = super.getConnectionPoolProperties(conf);
    String driver = props.getProperty("driverClassName");
    if (getFetchSize(conf) <= 0 || (!"com.mysql.cj.jdbc.Driver".equals(driver)
        && !"com.mysql.jdbc.Driver".equals(driver))) {
      return props;
    }

    String jdbcUrl = props.getProperty("url");
    int optionsStart = jdbcUrl.indexOf('?');
    String jdbcOptions = optionsStart < 0 ? "" : jdbcUrl.substring(optionsStart + 1);
    if (!URL_CURSOR_FETCH_OVERRIDE.matcher(jdbcOptions).find()
        && !DBCP_CURSOR_FETCH_OVERRIDE.matcher(
            props.getProperty("connectionProperties", "")).find()) {
      // Connector/J enables server-side prepared statements when cursor fetch is enabled.
      // Include it in the URL so the pool cache distinguishes the two modes.
      props.setProperty("url",
          jdbcUrl + getPropertiesDelimiter(optionsStart < 0) + "useCursorFetch=true");
    }
    return props;
  }

  @Override
  protected String addLimitAndOffsetToQuery(String sql, int limit, int offset) {
    if (offset == 0) {
      return addLimitToQuery(sql, limit);
    } else {
      if (limit != -1) {
        return sql + " LIMIT " + offset + "," + limit;
      } else {
        return sql;
      }
    }
  }


  @Override
  protected String addLimitToQuery(String sql, int limit) {
    if (limit != -1) {
      return sql + " LIMIT " + limit;
    } else {
      return sql;
    }
  }

  @Override
  protected boolean isAdditionalPropertiesSupported() {
    return true;
  }

  @Override
  protected String getPropertiesDelimiter(boolean precededDelimiter) {
    /* Additional properties can be set in optional, preceded by ? and ampersand
     * separated key/value string in JDBC connection string in following format:
     *     jdbc:mysql://[host][,failoverhost...][:port]/[database]
     *     [?propertyName1=propertyValue1][&propertyName2=propertyValue2]...
     */
    return precededDelimiter ? "?" : "&";
  }
}
