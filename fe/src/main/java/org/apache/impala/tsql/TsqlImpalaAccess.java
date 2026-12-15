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

import java.util.HashMap;
import java.util.HashSet;
import java.util.Locale;

import org.apache.impala.analysis.AnalysisContext;
import org.apache.impala.analysis.StmtMetadataLoader.StmtTableCache;
import org.apache.impala.analysis.TableName;
import org.apache.impala.authorization.AuthorizationException;
import org.apache.impala.authorization.Privilege;
import org.apache.impala.authorization.PrivilegeRequest;
import org.apache.impala.authorization.PrivilegeRequestBuilder;
import org.apache.impala.authorization.User;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.InternalException;
import org.apache.impala.service.Frontend;
import org.apache.impala.thrift.TQueryCtx;
import org.apache.impala.util.EventSequence;

/**
 * Procedure privileges on the Hive {@code udf} resource Ranger already has.
 * The service definition does not grow a procedure resource.
 * {@link #auditCreate} is the one audited create check. {@link #canCreate}
 * repeats it without an audit event so a create writes one Ranger event.
 * Execute, drop, and replace go through {@code analyzeAndAuthorize} when a
 * query context is available, which flushes an {@code AuthzAuditEvent} on
 * allow and on deny.
 */
public final class TsqlImpalaAccess implements TsqlAccess {
  private final Frontend frontend;
  private final TQueryCtx queryCtx;

  public TsqlImpalaAccess(Frontend frontend) {
    this(frontend, null);
  }

  public TsqlImpalaAccess(Frontend frontend, TQueryCtx queryCtx) {
    this.frontend = frontend;
    this.queryCtx = queryCtx;
  }

  /**
   * Audited CREATE. Throws {@link AuthorizationException} when the user may
   * not create the procedure. Does nothing when authorization is off.
   */
  public void auditCreate(String database, String procedure, String user)
      throws ImpalaException {
    if (!enabled()) return;
    try {
      if (!checked(database, procedure, user, Privilege.CREATE, true)) {
        throw new AuthorizationException(String.format(
            "User '%s' does not have privileges to CREATE procedure '%s.%s'",
            user, database, procedure));
      }
    } catch (TsqlParser.ParseException e) {
      throw new AnalysisException(e.getMessage());
    }
  }

  @Override
  public boolean canCreate(String database, String procedure, String user) {
    if (!enabled()) return true;
    return checked(database, procedure, user, Privilege.CREATE, false);
  }

  @Override
  public boolean canReplaceAny(String database, String procedure, String user) {
    // With authorization off hasAccess() is always true, which would let anyone
    // replace a procedure they do not own. The owner check then stands alone.
    if (!enabled()) return false;
    return checked(database, procedure, user, Privilege.ALL, true);
  }

  @Override
  public boolean canExecute(String database, String procedure, String user) {
    if (!enabled()) return true;
    return checked(database, procedure, user, Privilege.SELECT, true);
  }

  @Override
  public boolean canDrop(String database, String procedure, String user) {
    if (!enabled()) return true;
    return checked(database, procedure, user, Privilege.DROP, true);
  }

  /**
   * @param audit when true and a query context is present, run the statement
   *     through {@code analyzeAndAuthorize} so Ranger flushes an event
   */
  private boolean checked(String database, String procedure, String user,
      Privilege privilege, boolean audit) {
    if (audit && queryCtx != null) return audited(database, procedure, privilege);
    return hasUdf(database, procedure, user, privilege);
  }

  private boolean audited(String database, String procedure, Privilege privilege) {
    try {
      AnalysisContext context = new AnalysisContext(
          queryCtx, frontend.getAuthzFactory(), new EventSequence("procedure-auth"));
      StmtTableCache cache = new StmtTableCache(frontend.getCatalog(),
          new HashSet<String>(), new HashMap<TableName, FeTable>());
      context.analyzeAndAuthorize(
          new ProcedureAccessStmt(database, procedure, privilege),
          cache, frontend.getAuthzChecker(), false);
      return true;
    } catch (AuthorizationException e) {
      return false;
    } catch (ImpalaException e) {
      String message = e.getMessage();
      throw new TsqlParser.ParseException(message == null ? "Authorization failed" : message);
    }
  }

  private boolean hasUdf(String database, String procedure, String user,
      Privilege privilege) {
    PrivilegeRequest request = new PrivilegeRequestBuilder(
        frontend.getAuthzFactory().getAuthorizableFactory())
        .onFunction(database.toLowerCase(Locale.ROOT), procedure.toLowerCase(Locale.ROOT))
        .allOf(privilege).build();
    try {
      return frontend.getAuthzChecker().hasAccess(new User(user), request);
    } catch (InternalException e) {
      throw new TsqlParser.ParseException(e.getMessage());
    }
  }

  private boolean enabled() {
    return frontend.getAuthzFactory().getAuthorizationConfig().isEnabled();
  }
}
