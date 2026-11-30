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
import java.util.List;
import java.util.Locale;
import java.util.function.Predicate;

import org.apache.impala.analysis.Parser;
import org.apache.impala.authorization.AuthorizationException;
import org.apache.impala.catalog.FeDb;
import org.apache.impala.catalog.PrimitiveType;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.lpsql.LpsqlParser;
import org.apache.impala.service.Frontend;
import org.apache.impala.catalog.ScalarType;
import org.apache.impala.thrift.TColumn;
import org.apache.impala.thrift.TExecRequest;
import org.apache.impala.thrift.TQueryCtx;
import org.apache.impala.thrift.TResultSetMetadata;
import org.apache.impala.thrift.TSqlRequest;
import org.apache.impala.thrift.TStmtType;
import org.apache.impala.util.PatternMatcher;
import org.apache.impala.util.TSessionStateUtil;

/**
 * The only class {@code Frontend} names. Returns a finished
 * {@link TExecRequest} for a T-SQL or LPSQL batch and null for ordinary SQL.
 */
public final class TsqlFrontend {
  private TsqlFrontend() {}

  public static TExecRequest tryExecRequest(Frontend frontend, TQueryCtx queryCtx)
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
    if (show != null) return showProcedures(frontend, queryCtx, show);

    TsqlAst.Script script;
    if (LpsqlParser.looksLikeLpsql(sql)) {
      script = rejectUnlessParsed(sql, true);
    } else if (TsqlParser.looksLikeTsql(sql)) {
      script = rejectUnlessParsed(sql, false);
    } else {
      return null;
    }

    String user = TSessionStateUtil.getEffectiveUser(queryCtx.session);
    String database = queryCtx.session.database;
    for (String statement : TsqlAst.staticSql(script)) {
      if (TsqlRuntime.isSetOption(statement)) continue;
      Parser.parse(SqlText.withPlaceholders(statement), queryCtx.client_request.query_options);
    }
    TsqlAccess access = frontend == null ? TsqlAccess.OWNER_ONLY : new TsqlImpalaAccess(frontend);
    for (TsqlAst.Stmt stmt : script.statements) {
      if (!(stmt instanceof TsqlAst.CreateProc)) continue;
      if (access.canCreate(database, user)) continue;
      throw new AuthorizationException(String.format(
          "User '%s' does not have privileges to CREATE procedures in database '%s'",
          user, database));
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

  private static TExecRequest showProcedures(Frontend frontend, TQueryCtx queryCtx,
      ShowProcedures.Stmt show) throws ImpalaException {
    String database = show.database != null ? show.database : queryCtx.session.database;
    if (database == null || database.isEmpty()) {
      throw new AnalysisException("No database selected for SHOW PROCEDURES");
    }
    if (frontend != null) {
      FeDb db = frontend.getCatalog().getDb(database);
      if (db == null) {
        throw new AnalysisException("Database '" + database + "' not found");
      }
      database = db.getName();
    } else {
      database = database.toLowerCase(Locale.ROOT);
    }

    TsqlProcedureStore store = frontend == null || frontend.getMetaStoreClientPool() == null
        ? new TsqlRuntime.MemoryStore()
        : new TsqlHms(frontend.getMetaStoreClientPool());
    String pattern = show.pattern == null ? null : show.pattern.toLowerCase(Locale.ROOT);
    final PatternMatcher matcher = PatternMatcher.createHivePatternMatcher(pattern);
    List<List<String>> listed;
    try {
      listed = ShowProcedures.rows(store, database, new Predicate<String>() {
        @Override
        public boolean test(String name) {
          return matcher.matches(name);
        }
      });
    } catch (RuntimeException e) {
      String message = e.getMessage();
      throw new AnalysisException(message == null ? "Could not list procedures" : message);
    }

    String user = TSessionStateUtil.getEffectiveUser(queryCtx.session);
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

    TExecRequest request = new TExecRequest();
    request.setStmt_type(TStmtType.TSQL);
    request.setQuery_options(queryCtx.client_request.query_options);
    request.setAnalysis_warnings(new ArrayList<String>());
    request.setResult_set_metadata(metadata);
    request.setUser_has_profile_access(true);
    request.setTsql_request(tsql);
    return request;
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
