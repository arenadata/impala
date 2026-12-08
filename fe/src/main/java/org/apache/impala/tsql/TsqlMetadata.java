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
import java.util.function.Predicate;

import org.apache.impala.authorization.PrivilegeRequest;
import org.apache.impala.authorization.PrivilegeRequestBuilder;
import org.apache.impala.authorization.User;
import org.apache.impala.catalog.Catalog;
import org.apache.impala.catalog.FeDb;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.InternalException;
import org.apache.impala.service.BackendConfig;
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
    if (BackendConfig.INSTANCE != null && !BackendConfig.INSTANCE.isTsqlEnabled()) return;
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
        if (!proceduresVisible(fe, db, user)) continue;
        List<TsqlProcedureStore.Entry> procs;
        try {
          procs = store.describe(db.getName(), new Predicate<String>() {
            @Override
            public boolean test(String name) {
              return names.matches(name.toLowerCase(Locale.ROOT));
            }
          });
        } catch (RuntimeException e) {
          LOG.warn("Could not list procedures in " + db.getName() + ": " + e.getMessage());
          continue;
        }
        if (procs == null) continue;
        for (TsqlProcedureStore.Entry proc : procs) {
          if (proc == null || proc.name == null
              || !names.matches(proc.name.toLowerCase(Locale.ROOT))) continue;
          result.rows.add(procedureRow(db.getName(), proc.name.toLowerCase(Locale.ROOT)));
        }
      }
    } catch (ImpalaException e) {
      LOG.warn("Could not list stored procedures: " + e.getMessage());
    } catch (RuntimeException e) {
      LOG.warn("Could not list stored procedures: " + e.getMessage());
    }
  }

  /**
   * {@code getDbs} always returns {@code default}. Procedure names there still
   * require ANY, the same privilege as SHOW PROCEDURES.
   */
  private static boolean proceduresVisible(Frontend fe, FeDb db, User user)
      throws InternalException {
    if (db == null || !db.getName().equalsIgnoreCase(Catalog.DEFAULT_DB)) return true;
    if (user == null || fe.getAuthzFactory() == null
        || !fe.getAuthzFactory().getAuthorizationConfig().isEnabled()) {
      return true;
    }
    PrivilegeRequest request = new PrivilegeRequestBuilder(
        fe.getAuthzFactory().getAuthorizableFactory())
        .any().onAnyColumn(db.getName(), db.getOwnerUser()).build();
    return fe.getAuthzChecker().hasAccess(user, request);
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
