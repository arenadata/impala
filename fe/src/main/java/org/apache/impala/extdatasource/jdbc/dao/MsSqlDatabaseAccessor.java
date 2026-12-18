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

import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.util.Properties;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;

/**
 * MSSQL specific data accessor. This is needed because MSSQL JDBC drivers do not support
 * generic LIMIT and OFFSET escape functions
 */
public class MsSqlDatabaseAccessor extends GenericJdbcDatabaseAccessor {
  private static final String MICROSOFT_DRIVER =
      "com.microsoft.sqlserver.jdbc.SQLServerDriver";
  private static final String SELECT_METHOD = "selectMethod";
  // Braced JDBC URL values can contain semicolons and escaped closing braces.
  private static final Pattern URL_PROPERTY = Pattern.compile(
      ";([^;=]+)=\\s*(?:\\{(?:[^}]|\\}\\})*+\\}|[^;]*)");

  @Override
  protected Properties getConnectionPoolProperties(Configuration conf) {
    Properties props = super.getConnectionPoolProperties(conf);
    if (getFetchSize(conf) <= 0
        || !MICROSOFT_DRIVER.equals(props.getProperty("driverClassName"))
        || getDbcpSelectMethod(props) != null) {
      return props;
    }

    String url = props.getProperty("url");
    Matcher property = URL_PROPERTY.matcher(url);
    while (property.find()) {
      if (SELECT_METHOD.equalsIgnoreCase(property.group(1).trim())) return props;
    }
    String delimiter = url.endsWith(";") ? "" : ";";
    props.setProperty("url", url + delimiter + "selectMethod=cursor");
    return props;
  }

  @Override
  protected String getDataSourceCacheKey(Properties props) {
    String key = super.getDataSourceCacheKey(props);
    if (!MICROSOFT_DRIVER.equals(props.getProperty("driverClassName"))) return key;
    String method = getDbcpSelectMethod(props);
    if (method == null) return key;
    // Include the DBCP override separately because it takes precedence over the URL.
    if ("cursor".equalsIgnoreCase(method)) return key + ";selectMethod=cursor";
    if ("direct".equalsIgnoreCase(method)) return key + ";selectMethod=direct";
    return key + ";selectMethod=invalid";
  }

  private static String getDbcpSelectMethod(Properties props) {
    String configured = props.getProperty("connectionProperties");
    if (configured == null) return null;
    // BasicDataSourceFactory parses the semicolon-delimited options as Java properties.
    Properties properties = new Properties();
    try {
      properties.load(new StringReader(configured.replace(';', '\n')));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    for (String name : properties.stringPropertyNames()) {
      if (SELECT_METHOD.equalsIgnoreCase(name)) return properties.getProperty(name);
    }
    return null;
  }

  @Override
  protected String addLimitAndOffsetToQuery(String sql, int limit, int offset) {
    if (offset == 0) {
      return addLimitToQuery(sql, limit);
    } else {
      if (limit == -1) {
        return sql;
      }
      // Order by is not necessary, but MS SQL require it to use FETCH
      return sql + " ORDER BY 1 OFFSET " + offset + " ROWS FETCH NEXT " + limit
          + " ROWS ONLY";
    }
  }

  @Override
  protected String addLimitToQuery(String sql, int limit) {
    if (limit == -1) {
      return sql;
    }
    return sql + " {LIMIT " + limit + "}";
  }
}
