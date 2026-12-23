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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.function.Predicate;
import java.util.regex.PatternSyntaxException;

import org.apache.impala.analysis.AnalysisContext;
import org.apache.impala.analysis.AnalysisContext.AnalysisResult;
import org.apache.impala.analysis.Parser;
import org.apache.impala.analysis.StmtMetadataLoader.StmtTableCache;
import org.apache.impala.analysis.TableName;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.PrimitiveType;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.InternalException;
import org.apache.impala.lpsql.LpsqlParser;
import org.apache.impala.service.BackendConfig;
import org.apache.impala.service.Frontend;
import org.apache.impala.catalog.ScalarType;
import org.apache.impala.thrift.TAccessEvent;
import org.apache.impala.thrift.TColumn;
import org.apache.impala.thrift.TExecRequest;
import org.apache.impala.thrift.TQueryCtx;
import org.apache.impala.thrift.TResultSetMetadata;
import org.apache.impala.thrift.TSqlRequest;
import org.apache.impala.thrift.TStmtType;
import org.apache.impala.util.EventSequence;
import org.apache.impala.util.PatternMatcher;
import org.apache.impala.util.TSessionStateUtil;

/**
 * The only class {@code Frontend} names. Returns a finished
 * {@link TExecRequest} for a T-SQL or LPSQL batch and null for ordinary SQL.
 */
public final class TsqlFrontend {
  private TsqlFrontend() {}

  public static TExecRequest tryExecRequest(Frontend frontend, TQueryCtx queryCtx,
      EventSequence timeline, boolean disableAuthorization) throws ImpalaException {
    return tryExecRequest(frontend, queryCtx, timeline, disableAuthorization, null);
  }

  /**
   * {@code store} supplies the owner of a procedure being replaced. Tests pass
   * the same memory store the runtime uses. Null uses the coordinator HMS pool.
   */
  public static TExecRequest tryExecRequest(Frontend frontend, TQueryCtx queryCtx,
      EventSequence timeline, boolean disableAuthorization, TsqlProcedureStore store)
      throws ImpalaException {
    if (queryCtx == null || queryCtx.client_request == null
        || queryCtx.client_request.stmt == null) {
      return null;
    }
    String sql = queryCtx.client_request.stmt;
    ShowProcedures.Stmt show;
    try {
      show = ShowProcedures.parse(sql);
    } catch (TsqlParser.ParseException e) {
      throw new AnalysisException(e.getMessage());
    }
    if (show != null) {
      ensureEnabled();
      return showProcedures(frontend, queryCtx, show, timeline, disableAuthorization);
    }

    TsqlAst.Script script;
    if (LpsqlParser.looksLikeLpsql(sql)) {
      script = rejectUnlessParsed(sql, true);
    } else if (TsqlParser.looksLikeTsql(sql)) {
      script = rejectUnlessParsed(sql, false);
    } else {
      return null;
    }
    ensureEnabled();

    String user =
        TsqlAccess.shortName(TSessionStateUtil.getEffectiveUser(queryCtx.session));
    String database = queryCtx.session.database;
    for (String statement : TsqlAst.staticSql(script)) {
      if (TsqlRuntime.isSetOption(statement)) continue;
      Parser.parse(SqlText.withPlaceholders(statement), queryCtx.client_request.query_options);
    }
    // ADH-TSQL. One audited CREATE. The runtime repeats the check without an event.
    // A nested CREATE is rejected by the parser, so this loop sees at most one.
    if (!disableAuthorization && frontend != null) {
      TsqlImpalaAccess access = new TsqlImpalaAccess(frontend, queryCtx);
      if (access.isEnabled()) {
        TsqlProcedureStore procedures = store != null ? store : procedureStore(frontend);
        for (TsqlAst.Stmt stmt : script.statements) {
          if (!(stmt instanceof TsqlAst.CreateProc)) continue;
          TsqlAst.CreateProc proc = (TsqlAst.CreateProc) stmt;
          String db = procedureDatabase(proc, database);
          access.auditCreate(db, proc.name, storedOwner(procedures, db, proc.name), user);
        }
      }
    }
    TSqlRequest tsql = new TSqlRequest();
    tsql.setSource(sql);
    tsql.setDatabase(queryCtx.session.database);
    tsql.setOwner(user);
    tsql.setArg_literals(Collections.<String>emptyList());

    TColumn placeholder = new TColumn();
    placeholder.setColumnName("result");
    placeholder.setColumnType(ScalarType.createType(PrimitiveType.STRING).toThrift());
    TResultSetMetadata metadata = new TResultSetMetadata();
    metadata.setColumns(new ArrayList<TColumn>());
    metadata.addToColumns(placeholder);

    TExecRequest request = new TExecRequest();
    request.setStmt_type(TStmtType.TSQL);
    request.setQuery_options(queryCtx.client_request.query_options);
    request.setAnalysis_warnings(new ArrayList<String>());
    request.setResult_set_metadata(metadata);
    request.setUser_has_profile_access(true);
    request.setTsql_request(tsql);
    return request;
  }

  static TsqlProcedureStore procedureStore(Frontend frontend) {
    if (frontend == null || frontend.getMetaStoreClientPool() == null) {
      return new TsqlRuntime.MemoryStore();
    }
    return new TsqlHms(frontend.getMetaStoreClientPool());
  }

  private static String storedOwner(TsqlProcedureStore store, String database, String name)
      throws InternalException {
    try {
      return store.getOwner(database, name);
    } catch (TsqlStoreException e) {
      throw new InternalException(e.getMessage(), e);
    }
  }

  /** Database a CREATE addresses: the qualifier, or the session database. */
  static String procedureDatabase(TsqlAst.CreateProc proc, String sessionDatabase) {
    if (proc.database != null && !proc.database.isEmpty()) return proc.database;
    return sessionDatabase;
  }

  private static void ensureEnabled() throws AnalysisException {
    if (BackendConfig.INSTANCE != null && !BackendConfig.INSTANCE.isTsqlEnabled()) {
      throw new AnalysisException("T-SQL procedures are disabled (--enable_tsql=false)");
    }
  }

  private static TExecRequest showProcedures(Frontend frontend, TQueryCtx queryCtx,
      ShowProcedures.Stmt show, EventSequence timeline, boolean disableAuthorization)
      throws ImpalaException {
    String database = show.database != null ? show.database : queryCtx.session.database;
    if (database == null || database.isEmpty()) {
      throw new AnalysisException("No database selected for SHOW PROCEDURES");
    }
    TExecRequest request = new TExecRequest();
    if (frontend != null) {
      database = authorizeShow(frontend, queryCtx, database, timeline, disableAuthorization,
          request);
    } else {
      database = database.toLowerCase(Locale.ROOT);
    }

    TsqlProcedureStore store = procedureStore(frontend);
    String pattern = show.pattern == null ? null : show.pattern.toLowerCase(Locale.ROOT);
    List<List<String>> listed;
    try {
      final PatternMatcher matcher = PatternMatcher.createHivePatternMatcher(pattern);
      listed = ShowProcedures.rows(store, database, new Predicate<String>() {
        @Override
        public boolean test(String name) {
          return matcher.matches(name);
        }
      });
    } catch (TsqlStoreException e) {
      throw new InternalException(e.getMessage(), e);
    } catch (PatternSyntaxException e) {
      throw new AnalysisException("Invalid SHOW PROCEDURES pattern: " + e.getMessage());
    } catch (RuntimeException e) {
      String message = e.getMessage();
      throw new AnalysisException(message == null ? "Could not list procedures" : message);
    }

    String user =
        TsqlAccess.shortName(TSessionStateUtil.getEffectiveUser(queryCtx.session));
    TSqlRequest tsql = new TSqlRequest();
    tsql.setSource(queryCtx.client_request.stmt);
    tsql.setDatabase(database);
    tsql.setOwner(user == null ? "" : user);
    tsql.setArg_literals(Collections.<String>emptyList());
    tsql.setResult_rows(listed);

    TResultSetMetadata metadata = new TResultSetMetadata();
    metadata.setColumns(new ArrayList<TColumn>());
    metadata.addToColumns(stringColumn("name"));
    metadata.addToColumns(stringColumn("dialect"));
    metadata.addToColumns(stringColumn("owner"));

    request.setStmt_type(TStmtType.TSQL);
    request.setQuery_options(queryCtx.client_request.query_options);
    request.setAnalysis_warnings(new ArrayList<String>());
    request.setResult_set_metadata(metadata);
    request.setUser_has_profile_access(true);
    request.setTsql_request(tsql);
    return request;
  }

  /**
   * Same order as SHOW FUNCTIONS: register ANY, authorize (so a denial beats
   * "database not found"), then return the catalog name.
   */
  private static String authorizeShow(Frontend frontend, TQueryCtx queryCtx, String database,
      EventSequence timeline, boolean disableAuthorization, TExecRequest request)
      throws ImpalaException {
    AnalysisContext context = new AnalysisContext(
        queryCtx, frontend.getAuthzFactory(), timeline);
    StmtTableCache cache = new StmtTableCache(frontend.getCatalog(),
        new HashSet<String>(), new HashMap<TableName, FeTable>());
    ShowDbAccessStmt stmt = new ShowDbAccessStmt(database);
    AnalysisResult analysis = context.analyzeAndAuthorize(
        stmt, cache, frontend.getAuthzChecker(), disableAuthorization);
    if (analysis.getAccessEvents() != null) {
      request.setAccess_events(new ArrayList<TAccessEvent>(analysis.getAccessEvents()));
    }
    return stmt.resolvedName();
  }

  private static TColumn stringColumn(String name) {
    TColumn column = new TColumn();
    column.setColumnName(name);
    column.setColumnType(ScalarType.createType(PrimitiveType.STRING).toThrift());
    return column;
  }

  private static TsqlAst.Script rejectUnlessParsed(String sql, boolean lpsql)
      throws AnalysisException {
    // Reject the batch here so a syntax error is a normal analysis failure
    // rather than a coordinator crash after the handle is returned.
    try {
      if (lpsql) return LpsqlParser.parse(sql);
      return TsqlParser.parse(sql);
    } catch (TsqlParser.ParseException e) {
      throw new AnalysisException(e.getMessage());
    }
  }
}
