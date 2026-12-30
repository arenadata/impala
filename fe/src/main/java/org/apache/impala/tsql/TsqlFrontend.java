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
import org.apache.impala.authorization.AuthorizationException;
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
import org.apache.impala.thrift.TCatalogObjectType;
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
    TsqlAccess access = frontend == null ? TsqlAccess.OWNER_ONLY : new TsqlImpalaAccess(frontend);
    for (TsqlAst.Stmt stmt : script.statements) {
      if (!(stmt instanceof TsqlAst.CreateProc)) continue;
      TsqlAst.CreateProc proc = (TsqlAst.CreateProc) stmt;
      String target = procedureDatabase(proc, database);
      if (access.canCreate(target, user)) continue;
      throw new AuthorizationException(String.format(
          "User '%s' does not have privileges to CREATE procedures in database '%s'",
          user, target));
    }
    TSqlRequest tsql = new TSqlRequest();
    tsql.setSource(sql);
    tsql.setDatabase(queryCtx.session.database);
    tsql.setOwner(user);
    tsql.setArg_literals(Collections.<String>emptyList());
    // ADH-TSQL. Audit log names the dialect; execution stays TStmtType.TSQL.
    tsql.setAudit_statement_type(LpsqlParser.looksLikeLpsql(sql) ? "LPSQL" : "TSQL");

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
    request.setAccess_events(procedureAccessEvents(script, database));
    return request;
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

    TsqlProcedureStore store = frontend == null || frontend.getMetaStoreClientPool() == null
        ? new TsqlRuntime.MemoryStore()
        : new TsqlHms(frontend.getMetaStoreClientPool());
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
    tsql.setAudit_statement_type("SHOW_PROCEDURES");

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
    if (request.getAccess_events() == null || request.getAccess_events().isEmpty()) {
      request.setAccess_events(Collections.singletonList(
          new TAccessEvent(database.toLowerCase(Locale.ROOT),
              TCatalogObjectType.DATABASE, "ANY")));
    }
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

  /**
   * Static CREATE / EXEC / CALL / DROP names in the client batch. Operations
   * inside a stored body are added at runtime by {@link TsqlBridge}. CREATE
   * records the new procedure and does not walk the body that is only being stored.
   */
  static List<TAccessEvent> procedureAccessEvents(TsqlAst.Script script,
      String sessionDatabase) {
    List<TAccessEvent> events = new ArrayList<TAccessEvent>();
    if (script != null) collectProcedureAccess(script.statements, sessionDatabase, events);
    return events;
  }

  private static void collectProcedureAccess(List<TsqlAst.Stmt> stmts,
      String sessionDatabase, List<TAccessEvent> events) {
    if (stmts == null) return;
    for (TsqlAst.Stmt stmt : stmts) {
      if (stmt instanceof TsqlAst.CreateProc) {
        TsqlAst.CreateProc proc = (TsqlAst.CreateProc) stmt;
        addFunctionEvent(events, procedureDatabase(proc, sessionDatabase), proc.name,
            "CREATE");
      } else if (stmt instanceof TsqlAst.ExecProc) {
        TsqlAst.ExecProc call = (TsqlAst.ExecProc) stmt;
        addFunctionEvent(events, procedureDatabase(call.database, sessionDatabase),
            call.name, "SELECT");
      } else if (stmt instanceof TsqlAst.DropProc) {
        TsqlAst.DropProc drop = (TsqlAst.DropProc) stmt;
        addFunctionEvent(events, procedureDatabase(drop.database, sessionDatabase),
            drop.name, "DROP");
      } else if (stmt instanceof TsqlAst.IfStmt) {
        TsqlAst.IfStmt branch = (TsqlAst.IfStmt) stmt;
        collectProcedureAccess(branch.thenBody, sessionDatabase, events);
        collectProcedureAccess(branch.elseBody, sessionDatabase, events);
      } else if (stmt instanceof TsqlAst.WhileStmt) {
        collectProcedureAccess(((TsqlAst.WhileStmt) stmt).body, sessionDatabase, events);
      } else if (stmt instanceof TsqlAst.TryStmt) {
        TsqlAst.TryStmt attempt = (TsqlAst.TryStmt) stmt;
        collectProcedureAccess(attempt.body, sessionDatabase, events);
        collectProcedureAccess(attempt.handler, sessionDatabase, events);
      } else if (stmt instanceof TsqlAst.Block) {
        collectProcedureAccess(((TsqlAst.Block) stmt).body, sessionDatabase, events);
      }
    }
  }

  private static String procedureDatabase(String database, String sessionDatabase) {
    if (database != null && !database.isEmpty()) return database;
    return sessionDatabase;
  }

  private static void addFunctionEvent(List<TAccessEvent> events, String database,
      String procedure, String privilege) {
    if (procedure == null || procedure.isEmpty()) return;
    TAccessEvent event = new TAccessEvent(functionName(database, procedure),
        TCatalogObjectType.FUNCTION, privilege);
    if (!events.contains(event)) events.add(event);
  }

  /** Audit name of a procedure: lowercase database.procedure. */
  static String functionName(String database, String procedure) {
    String db = database == null ? "" : database.toLowerCase(Locale.ROOT);
    String name = procedure.toLowerCase(Locale.ROOT);
    return db.isEmpty() ? name : db + "." + name;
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
