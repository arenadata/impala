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

package org.apache.impala.authorization.ranger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.apache.impala.analysis.AnalysisContext.AnalysisResult;
import org.apache.impala.authorization.AuthorizationChecker;
import org.apache.impala.authorization.AuthorizationConfig;
import org.apache.impala.authorization.AuthorizationContext;
import org.apache.impala.authorization.AuthorizationException;
import org.apache.impala.authorization.AuthorizationFactory;
import org.apache.impala.authorization.AuthorizationPolicy;
import org.apache.impala.authorization.AuthorizationProvider;
import org.apache.impala.authorization.AuthorizationTestBase;
import org.apache.impala.authorization.PrivilegeRequest;
import org.apache.impala.catalog.FeCatalog;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.InternalException;
import org.apache.impala.testutil.TestUtils;
import org.apache.impala.thrift.TPrivilege;
import org.apache.impala.thrift.TPrivilegeLevel;
import org.apache.impala.thrift.TQueryCtx;
import org.apache.impala.tsql.TsqlFrontend;
import org.apache.impala.tsql.TsqlImpalaAccess;
import org.apache.impala.tsql.TsqlRuntime;
import org.apache.impala.util.EventSequence;
import org.apache.ranger.audit.model.AuthzAuditEvent;
import org.junit.Test;

import com.google.common.base.Preconditions;

/**
 * Ranger events for procedure CREATE, CALL/EXEC, DROP, replace, and
 * SHOW PROCEDURES. Needs Ranger admin on localhost:6080, same as
 * {@link RangerAuditLogTest}.
 */
public class RangerProcedureAuditTest extends AuthorizationTestBase {
  private static final String DB = "default";
  private static final String PROC = "ranger_p";
  private static RangerAuthorizationCheckerSpy authzChecker_ = null;

  private static class RangerAuthorizationCheckerSpy extends RangerAuthorizationChecker {
    private final List<AuthzAuditEvent> events = new ArrayList<>();
    private final List<String> owners = new ArrayList<>();
    private int flushes;

    public RangerAuthorizationCheckerSpy(AuthorizationConfig authzConfig) {
      super(authzConfig);
    }

    @Override
    public void authorize(AuthorizationContext authzCtx, AnalysisResult analysisResult,
        FeCatalog catalog) throws AuthorizationException, InternalException {
      if (analysisResult.getAnalyzer() != null) {
        for (PrivilegeRequest request : analysisResult.getAnalyzer().getPrivilegeReqs()) {
          owners.add(request.getAuthorizable().getOwnerUser());
        }
      }
      super.authorize(authzCtx, analysisResult, catalog);
    }

    @Override
    public void postAuthorize(AuthorizationContext authzCtx, boolean authzOk,
        boolean analysisOk) {
      super.postAuthorize(authzCtx, authzOk, analysisOk);
      flushes++;
      if (authzCtx instanceof RangerAuthorizationContext) {
        RangerBufferAuditHandler handler =
            ((RangerAuthorizationContext) authzCtx).getAuditHandler();
        if (handler != null) events.addAll(handler.getAuthzEvents());
      }
    }

    void reset() {
      events.clear();
      owners.clear();
      flushes = 0;
    }
  }

  public RangerProcedureAuditTest() throws ImpalaException {
    super(AuthorizationProvider.RANGER);
  }

  @Test
  public void createProcedureWritesOneEvent() throws Exception {
    String sql = "TSQL\nCREATE PROCEDURE ranger_p AS BEGIN SELECT 1 AS result; END\n";
    withGrants(() -> {
      TQueryCtx queryCtx = queryCtx(sql);
      Preconditions.checkNotNull(TsqlFrontend.tryExecRequest(
          authzFrontend_, queryCtx, new EventSequence("procedure-auth"), false));
      assertEquals(1, authzChecker_.flushes);
      assertEvent(0, "@udf", "create", DB + "/" + PROC, 1, sql);
      TsqlRuntime.Step step = runtime(sql, queryCtx, new TsqlRuntime.MemoryStore()).next(null);
      assertEquals(step.errorMessage, TsqlRuntime.Kind.FINISHED, step.kind);
      assertEquals(1, authzChecker_.flushes);
      assertEquals(1, authzChecker_.events.size());
    }, onUdf(DB, PROC, TPrivilegeLevel.CREATE));
  }

  @Test
  public void createDeniedWritesADeniedEvent() throws Exception {
    String sql = "TSQL\nCREATE PROCEDURE ranger_p AS BEGIN SELECT 1 AS result; END\n";
    withGrants(() -> {
      try {
        TsqlFrontend.tryExecRequest(
            authzFrontend_, queryCtx(sql), new EventSequence("procedure-auth"), false);
        fail("create should be denied");
      } catch (AuthorizationException expected) {
        assertEquals(1, authzChecker_.flushes);
        assertEvent(0, "@udf", "create", DB + "/" + PROC, 0, sql);
      }
    });
  }

  @Test
  public void callWritesSelectEvent() throws Exception {
    String sql = "TSQL\nEXEC ranger_p;\n";
    withGrants(() -> {
      TsqlRuntime.MemoryStore store = new TsqlRuntime.MemoryStore();
      store.upsert(DB, PROC, user_.getName(),
          "TSQL\nCREATE PROCEDURE ranger_p AS BEGIN SELECT 1 AS result; END\n");
      TsqlRuntime.Step step = runtime(sql, queryCtx(sql), store).next(null);
      assertEquals(step.errorMessage, TsqlRuntime.Kind.CLIENT_RESULT, step.kind);
      assertEquals(1, authzChecker_.flushes);
      assertEvent(0, "@udf", "select", DB + "/" + PROC, 1, sql);
    }, onUdf(DB, PROC, TPrivilegeLevel.SELECT));
  }

  @Test
  public void nestedCallWritesAnEventPerProcedure() throws Exception {
    String sql = "TSQL\nEXEC outer_p;\n";
    withGrants(() -> {
      TsqlRuntime.MemoryStore store = new TsqlRuntime.MemoryStore();
      store.upsert(DB, "outer_p", user_.getName(),
          "TSQL\nCREATE PROCEDURE outer_p AS BEGIN EXEC inner_p; END\n");
      store.upsert(DB, "inner_p", user_.getName(),
          "TSQL\nCREATE PROCEDURE inner_p AS BEGIN SELECT 1 AS result; END\n");
      TsqlRuntime.Step step = runtime(sql, queryCtx(sql), store).next(null);
      assertEquals(step.errorMessage, TsqlRuntime.Kind.CLIENT_RESULT, step.kind);
      assertEquals(2, authzChecker_.flushes);
      assertEvent(0, "@udf", "select", DB + "/outer_p", 1, sql);
      assertEvent(1, "@udf", "select", DB + "/inner_p", 1, sql);
    }, onUdf(DB, "outer_p", TPrivilegeLevel.SELECT),
        onUdf(DB, "inner_p", TPrivilegeLevel.SELECT));
  }

  @Test
  public void dropByOwnerWritesDrop() throws Exception {
    String sql = "TSQL\nDROP PROCEDURE ranger_p;\n";
    withGrants(() -> {
      TsqlRuntime.MemoryStore store = new TsqlRuntime.MemoryStore();
      store.upsert(DB, PROC, user_.getName(),
          "TSQL\nCREATE PROCEDURE ranger_p AS BEGIN SELECT 1 AS result; END\n");
      TsqlRuntime.Step step = runtime(sql, queryCtx(sql), store).next(null);
      assertEquals(step.errorMessage, TsqlRuntime.Kind.FINISHED, step.kind);
      assertEquals(1, authzChecker_.flushes);
      assertEvent(0, "@udf", "drop", DB + "/" + PROC, 1, sql);
    }, onUdf(DB, PROC, TPrivilegeLevel.DROP));
  }

  @Test
  public void dropByOtherUserWritesDropAndAll() throws Exception {
    String sql = "TSQL\nDROP PROCEDURE ranger_p;\n";
    withGrants(() -> {
      TsqlRuntime.MemoryStore store = new TsqlRuntime.MemoryStore();
      store.upsert(DB, PROC, "alice",
          "TSQL\nCREATE PROCEDURE ranger_p AS BEGIN SELECT 1 AS result; END\n");
      TsqlRuntime.Step step = runtime(sql, queryCtx(sql), store).next(null);
      assertEquals(step.errorMessage, TsqlRuntime.Kind.FINISHED, step.kind);
      assertEquals(2, authzChecker_.flushes);
      assertEvent(0, "@udf", "drop", DB + "/" + PROC, 1, sql);
      assertEvent(1, "@udf", "all", DB + "/" + PROC, 1, sql);
    }, onUdf(DB, PROC, TPrivilegeLevel.DROP, TPrivilegeLevel.ALL));
  }

  @Test
  public void replaceWritesCreateAndAll() throws Exception {
    String sql = "TSQL\nCREATE OR ALTER PROCEDURE ranger_p AS BEGIN SELECT 2 AS result; END\n";
    withGrants(() -> {
      TsqlRuntime.MemoryStore store = new TsqlRuntime.MemoryStore();
      store.upsert(DB, PROC, "alice",
          "TSQL\nCREATE PROCEDURE ranger_p AS BEGIN SELECT 1 AS result; END\n");
      TQueryCtx queryCtx = queryCtx(sql);
      Preconditions.checkNotNull(TsqlFrontend.tryExecRequest(
          authzFrontend_, queryCtx, new EventSequence("procedure-auth"), false, store));
      TsqlRuntime.Step step = runtime(sql, queryCtx, store).next(null);
      assertEquals(step.errorMessage, TsqlRuntime.Kind.FINISHED, step.kind);
      assertEquals(2, authzChecker_.flushes);
      assertEvent(0, "@udf", "create", DB + "/" + PROC, 1, sql);
      assertEvent(1, "@udf", "all", DB + "/" + PROC, 1, sql);
      assertEquals("owners: " + authzChecker_.owners, 2, authzChecker_.owners.size());
      assertEquals("alice", authzChecker_.owners.get(0));
      assertEquals("alice", authzChecker_.owners.get(1));
    }, onUdf(DB, PROC, TPrivilegeLevel.CREATE, TPrivilegeLevel.ALL));
  }

  @Test
  public void dropIfExistsMissingDatabase() throws Exception {
    String sql = "TSQL\nDROP PROCEDURE IF EXISTS nosuchdb10156.p;\n";
    withGrants(() -> {
      TsqlRuntime.Step step = runtime(sql, queryCtx(sql), new TsqlRuntime.MemoryStore())
          .next(null);
      assertEquals(step.errorMessage, TsqlRuntime.Kind.FINISHED, step.kind);
      assertEquals(1, authzChecker_.flushes);
      assertEvent(0, "@udf", "drop", "nosuchdb10156/p", 1, sql);
    }, onUdf("nosuchdb10156", "p", TPrivilegeLevel.DROP));
  }

  @Test
  public void showProceduresWritesDatabaseEvent() throws Exception {
    String sql = "SHOW PROCEDURES IN default";
    withGrants(() -> {
      Preconditions.checkNotNull(TsqlFrontend.tryExecRequest(
          authzFrontend_, queryCtx(sql), new EventSequence("procedure-auth"), false));
      assertEquals(1, authzChecker_.flushes);
      // Ranger records Privilege.ANY as the access type _ANY.
      assertEvent(0, "@database", "_ANY", DB, 1, sql);
    }, onDatabase(DB, TPrivilegeLevel.SELECT));
  }

  @Test
  public void callDeniedWritesADeniedEvent() throws Exception {
    String sql = "TSQL\nEXEC ranger_p;\n";
    withGrants(() -> {
      TsqlRuntime.MemoryStore store = new TsqlRuntime.MemoryStore();
      store.upsert(DB, PROC, "alice",
          "TSQL\nCREATE PROCEDURE ranger_p AS BEGIN SELECT 1 AS result; END\n");
      TsqlRuntime.Step step = runtime(sql, queryCtx(sql), store).next(null);
      assertEquals(TsqlRuntime.Kind.FAILED, step.kind);
      assertTrue(step.errorMessage, step.errorMessage.startsWith("AuthorizationException"));
      assertEquals(1, authzChecker_.flushes);
      assertEvent(0, "@udf", "select", DB + "/" + PROC, 0, sql);
    });
  }

  @Test
  public void ownerCallsWithoutGrant() throws Exception {
    String sql = "TSQL\nEXEC ranger_p;\n";
    String source = "TSQL\nCREATE PROCEDURE ranger_p AS BEGIN SELECT 1 AS result; END\n";
    withGrants(() -> {
      TsqlRuntime.MemoryStore store = new TsqlRuntime.MemoryStore();
      store.upsert(DB, PROC, user_.getName(), source);
      TsqlRuntime.Step step = runtime(sql, queryCtx(sql), store).next(null);
      assertEquals(step.errorMessage, TsqlRuntime.Kind.CLIENT_RESULT, step.kind);
      assertEquals(1, authzChecker_.flushes);
      assertEvent(0, "@udf", "select", DB + "/" + PROC, 1, sql);
    });
  }

  @Test
  public void ownerReplacesWithoutGrant() throws Exception {
    String sql = "TSQL\nCREATE OR ALTER PROCEDURE ranger_p AS BEGIN SELECT 2 AS result; END\n";
    withGrants(() -> {
      TsqlRuntime.MemoryStore store = new TsqlRuntime.MemoryStore();
      store.upsert(DB, PROC, user_.getName(),
          "TSQL\nCREATE PROCEDURE ranger_p AS BEGIN SELECT 1 AS result; END\n");
      TQueryCtx queryCtx = queryCtx(sql);
      Preconditions.checkNotNull(TsqlFrontend.tryExecRequest(
          authzFrontend_, queryCtx, new EventSequence("procedure-auth"), false, store));
      TsqlRuntime.Step step = runtime(sql, queryCtx, store).next(null);
      assertEquals(step.errorMessage, TsqlRuntime.Kind.FINISHED, step.kind);
      assertEquals(1, authzChecker_.flushes);
      assertEquals(1, authzChecker_.events.size());
      assertEvent(0, "@udf", "create", DB + "/" + PROC, 1, sql);
    });
  }

  @Test
  public void ownerDropsWithoutGrant() throws Exception {
    String sql = "TSQL\nDROP PROCEDURE ranger_p;\n";
    withGrants(() -> {
      TsqlRuntime.MemoryStore store = new TsqlRuntime.MemoryStore();
      store.upsert(DB, PROC, user_.getName(),
          "TSQL\nCREATE PROCEDURE ranger_p AS BEGIN SELECT 1 AS result; END\n");
      TsqlRuntime.Step step = runtime(sql, queryCtx(sql), store).next(null);
      assertEquals(step.errorMessage, TsqlRuntime.Kind.FINISHED, step.kind);
      assertEquals(1, authzChecker_.flushes);
      assertEvent(0, "@udf", "drop", DB + "/" + PROC, 1, sql);
    });
  }

  private TQueryCtx queryCtx(String sql) {
    TQueryCtx queryCtx = TestUtils.createQueryContext(DB, user_.getName());
    queryCtx.client_request.setStmt(sql);
    return queryCtx;
  }

  private TsqlRuntime runtime(String sql, TQueryCtx queryCtx, TsqlRuntime.MemoryStore store) {
    return new TsqlRuntime(sql, DB, user_.getName(), store,
        new TsqlImpalaAccess(authzFrontend_, queryCtx));
  }

  private void assertEvent(int index, String resourceType, String accessType,
      String resourcePath, int accessResult, String requestData) {
    assertTrue("events: " + authzChecker_.events.size(), authzChecker_.events.size() > index);
    AuthzAuditEvent event = authzChecker_.events.get(index);
    assertEquals(resourceType, event.getResourceType());
    assertEquals(accessType, event.getAccessType());
    assertEquals(resourcePath, event.getResourcePath());
    assertEquals(accessResult, event.getAccessResult());
    assertEquals(requestData, event.getRequestData());
    assertEquals("test-cluster", event.getClusterName());
    assertTrue(!event.getClientIP().isEmpty());
  }

  private void withGrants(Attempt attempt, TPrivilege[]... privileges) throws Exception {
    WithRangerUser principal = new WithRangerUser();
    Throwable failure = null;
    try {
      principal.init(privileges);
      authzChecker_.reset();
      attempt.run();
    } catch (Throwable t) {
      failure = t;
      rethrow(t);
    } finally {
      try {
        principal.cleanUp();
      } catch (ImpalaException e) {
        if (failure == null) throw e;
        failure.addSuppressed(e);
      }
    }
  }

  private static void rethrow(Throwable t) throws Exception {
    if (t instanceof Error) throw (Error) t;
    if (t instanceof Exception) throw (Exception) t;
    throw new RuntimeException(t);
  }

  private interface Attempt {
    void run() throws Exception;
  }

  @Override
  protected List<WithPrincipal> buildWithPrincipals() {
    return Collections.singletonList(new WithRangerUser());
  }

  @Override
  protected AuthorizationFactory createAuthorizationFactory(
      AuthorizationProvider authzProvider) {
    return new RangerAuthorizationFactory(authzConfig_) {
      @Override
      public AuthorizationChecker newAuthorizationChecker(
          AuthorizationPolicy authzPolicy) {
        if (authzChecker_ == null) {
          authzChecker_ = new RangerAuthorizationCheckerSpy(authzConfig_);
        }
        return authzChecker_;
      }
    };
  }
}
