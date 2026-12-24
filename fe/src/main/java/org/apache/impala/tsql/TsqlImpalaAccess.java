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
import java.util.Objects;

import org.apache.impala.analysis.AnalysisContext;
import org.apache.impala.analysis.StmtMetadataLoader.StmtTableCache;
import org.apache.impala.analysis.TableName;
import org.apache.impala.authorization.AuthorizationException;
import org.apache.impala.authorization.Privilege;
import org.apache.impala.authorization.PrivilegeRequest;
import org.apache.impala.authorization.PrivilegeRequestBuilder;
import org.apache.impala.authorization.User;
import org.apache.impala.catalog.FeDb;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.local.InconsistentMetadataFetchException;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.InternalException;
import org.apache.impala.service.Frontend;
import org.apache.impala.thrift.TQueryCtx;
import org.apache.impala.util.EventSequence;
import org.apache.impala.util.TSessionStateUtil;

import com.google.common.base.Preconditions;
import com.google.common.base.Strings;

/**
 * Procedure privileges on the Hive {@code udf} resource Ranger already has.
 * The service definition does not grow a procedure resource.
 * {@link #auditCreate} is the one audited create check. {@link #canCreate}
 * repeats it without an audit event so a create writes one Ranger event.
 * Execute, drop, and replace go through {@code analyzeAndAuthorize} when a
 * query context is available, which flushes an {@code AuthzAuditEvent} on
 * allow and on deny. The stored owner is sent to Ranger so {@code {OWNER}}
 * policies match. A new procedure uses the database owner.
 * Owners are compared and sent to Ranger as the short user name, the same
 * name Impala stores for a database or a table.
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

  /** True when Impala authorization is turned on. */
  public boolean isEnabled() {
    return frontend.getAuthzFactory().getAuthorizationConfig().isEnabled();
  }

  @Override
  public String shortUser(String name) {
    if (Strings.isNullOrEmpty(name)) return name;
    try {
      return new User(name).getShortName();
    } catch (InternalException e) {
      throw new TsqlParser.ParseException(e.getMessage());
    }
  }

  /**
   * Audited CREATE. Throws {@link AuthorizationException} when the user may
   * not create the procedure. Does nothing when authorization is off.
   * {@code owner} is the stored owner, or null when the procedure is new.
   * One attempt: the caller already sits inside {@code getTExecRequest}'s
   * metadata retry loop.
   */
  public void auditCreate(String database, String procedure, String owner, String user)
      throws ImpalaException {
    if (!isEnabled()) return;
    try {
      if (!checkOnce(database, procedure, owner, user, Privilege.CREATE, true, true,
          false)) {
        throw new AuthorizationException(String.format(
            "User '%s' does not have privileges to CREATE procedure '%s.%s'",
            user, database, procedure));
      }
    } catch (TsqlParser.ParseException e) {
      throw new AnalysisException(e.getMessage());
    }
  }

  @Override
  public boolean canCreate(String database, String procedure, String owner, String user) {
    if (!isEnabled()) return true;
    return checked(database, procedure, owner, user, Privilege.CREATE, false, true, false);
  }

  @Override
  public boolean canReplaceAny(String database, String procedure, String owner,
      String user) {
    // With authorization off hasAccess() is always true, which would let anyone
    // replace a procedure they do not own. The owner check then stands alone.
    if (!isEnabled()) return false;
    return checked(database, procedure, owner, user, Privilege.ALL, true, false, false);
  }

  @Override
  public boolean canExecute(String database, String procedure, String owner, String user) {
    if (!isEnabled()) return true;
    return checked(database, procedure, owner, user, Privilege.SELECT, true, false, false);
  }

  @Override
  public boolean canDrop(String database, String procedure, String owner, String user) {
    return canDrop(database, procedure, owner, user, false);
  }

  @Override
  public boolean canDrop(String database, String procedure, String owner, String user,
      boolean ifExists) {
    if (!isEnabled()) return true;
    return checked(database, procedure, owner, user, Privilege.DROP, true, false, ifExists);
  }

  /**
   * A new procedure has no stored owner. Ranger then sees the database owner,
   * the same owner CREATE TABLE uses. A role-owned database has no user owner.
   */
  private String createOwner(String database, String owner) {
    if (!Strings.isNullOrEmpty(owner)) return owner;
    FeDb db = frontend.getCatalog().getDb(database);
    return db == null ? null : db.getOwnerUser();
  }

  /**
   * Runtime checks retry {@link InconsistentMetadataFetchException}. Each
   * attempt builds a new analysis context from the current catalog.
   */
  private boolean checked(String database, String procedure, String owner, String user,
      Privilege privilege, boolean audit, boolean isCreate, boolean ifExists) {
    Frontend.RetryTracker retries = new Frontend.RetryTracker(
        "procedure check " + database + "." + procedure);
    while (true) {
      try {
        return checkOnce(database, procedure, owner, user, privilege, audit, isCreate,
            ifExists);
      } catch (InconsistentMetadataFetchException e) {
        retries.handleRetryOrThrow(e);
      }
    }
  }

  private boolean checkOnce(String database, String procedure, String owner, String user,
      Privilege privilege, boolean audit, boolean isCreate, boolean ifExists) {
    String resolved = isCreate ? createOwner(database, owner) : owner;
    String rangerOwner = shortUser(resolved);
    if (audit && queryCtx != null) {
      return audited(database, procedure, rangerOwner, user, privilege, ifExists);
    }
    return hasUdf(database, procedure, rangerOwner, user, privilege);
  }

  private boolean audited(String database, String procedure, String owner, String user,
      Privilege privilege, boolean ifExists) {
    String sessionUser = TSessionStateUtil.getEffectiveUser(queryCtx.session);
    Preconditions.checkState(Objects.equals(user, sessionUser),
        "Procedure check for '%s' does not match the session user", user);
    try {
      AnalysisContext context = new AnalysisContext(
          queryCtx, frontend.getAuthzFactory(), new EventSequence("procedure-auth"));
      StmtTableCache cache = new StmtTableCache(frontend.getCatalog(),
          new HashSet<String>(), new HashMap<TableName, FeTable>());
      context.analyzeAndAuthorize(
          new ProcedureAccessStmt(database, procedure, Strings.emptyToNull(owner),
              privilege, ifExists),
          cache, frontend.getAuthzChecker(), false);
      return true;
    } catch (AuthorizationException e) {
      return false;
    } catch (ImpalaException e) {
      String message = e.getMessage();
      throw new TsqlParser.ParseException(message == null ? "Authorization failed" : message);
    }
  }

  private boolean hasUdf(String database, String procedure, String owner, String user,
      Privilege privilege) {
    PrivilegeRequest request = new PrivilegeRequestBuilder(
        frontend.getAuthzFactory().getAuthorizableFactory())
        .onFunction(database.toLowerCase(Locale.ROOT), procedure.toLowerCase(Locale.ROOT),
            Strings.emptyToNull(owner))
        .allOf(privilege).build();
    try {
      return frontend.getAuthzChecker().hasAccess(new User(user), request);
    } catch (InternalException e) {
      throw new TsqlParser.ParseException(e.getMessage());
    }
  }
}
