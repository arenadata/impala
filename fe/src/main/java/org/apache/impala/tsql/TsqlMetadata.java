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

package org.apache.impala.tsql;

import java.sql.DatabaseMetaData;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import org.apache.impala.authorization.User;
import org.apache.impala.catalog.FeDb;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.service.Frontend;
import org.apache.impala.service.MetadataOp;
import org.apache.impala.thrift.TColumnValue;
import org.apache.impala.thrift.TResultRow;
import org.apache.impala.thrift.TResultSet;
import org.apache.impala.util.PatternMatcher;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Puts stored procedures on the HiveServer2 GetFunctions result. The protocol
 * has no GetProcedures call. {@link #REMARKS} is the marker the Arenadata
 * hive-jdbc driver uses to drop these rows from {@code getFunctions()} once
 * {@code getProcedures()} lists them itself.
 */
public final class TsqlMetadata {
  public static final String REMARKS = "stored procedure";

  private static final Logger LOG = LoggerFactory.getLogger(TsqlMetadata.class);

  private TsqlMetadata() {}

  /**
   * Appends procedures when {@code schemaPattern} names databases. An empty
   * schema pattern (null, {@code ""} or {@code %}) adds nothing, so an
   * unfiltered function listing stays a function listing. A metastore error
   * is logged and skipped.
   */
  public static void addProcedures(Frontend fe, String catalog, String schemaPattern,
      String functionPattern, User user, TResultSet result) {
    if (fe == null || fe.getMetaStoreClientPool() == null || result == null) return;
    if (!MetadataOp.isEmptyPattern(catalog)) return;
    if (MetadataOp.isEmptyPattern(schemaPattern)) return;
    if (result.rows == null) result.rows = new ArrayList<TResultRow>();
    try {
      String schema = schemaPattern.toLowerCase(Locale.ROOT);
      String function = functionPattern == null
          ? null : functionPattern.toLowerCase(Locale.ROOT);
      PatternMatcher databases = PatternMatcher.createJdbcPatternMatcher(schema);
      PatternMatcher names = PatternMatcher.createJdbcPatternMatcher(function);
      TsqlHms store = new TsqlHms(fe.getMetaStoreClientPool());
      for (FeDb db : fe.getDbs(databases, user)) {
        List<String> procs;
        try {
          procs = store.list(db.getName());
        } catch (RuntimeException e) {
          LOG.warn("Could not list procedures in " + db.getName() + ": " + e.getMessage());
          continue;
        }
        if (procs == null) continue;
        for (String name : procs) {
          if (name == null || !names.matches(name.toLowerCase(Locale.ROOT))) continue;
          result.rows.add(procedureRow(db.getName(), name.toLowerCase(Locale.ROOT)));
        }
      }
    } catch (ImpalaException e) {
      LOG.warn("Could not list stored procedures: " + e.getMessage());
    }
  }

  private static TResultRow procedureRow(String database, String name) {
    TResultRow row = new TResultRow();
    row.colVals = new ArrayList<TColumnValue>();
    row.colVals.add(MetadataOp.createTColumnValue((String) null));
    row.colVals.add(MetadataOp.createTColumnValue(database));
    row.colVals.add(MetadataOp.createTColumnValue(name));
    row.colVals.add(MetadataOp.createTColumnValue(REMARKS));
    row.colVals.add(MetadataOp.createTColumnValue(
        Integer.valueOf(DatabaseMetaData.functionResultUnknown)));
    row.colVals.add(MetadataOp.createTColumnValue(name));
    return row;
  }
}
