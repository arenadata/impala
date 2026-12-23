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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import org.apache.impala.thrift.TAccessEvent;
import org.apache.impala.thrift.TCatalogObjectType;
import org.apache.impala.thrift.TClientRequest;
import org.apache.impala.thrift.TExecRequest;
import org.apache.impala.thrift.TQueryCtx;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.impala.thrift.TSessionState;
import org.apache.impala.thrift.TStmtType;
import org.apache.impala.util.EventSequence;
import org.junit.Test;

/** Audit fields on the TExecRequest for procedure operations. */
public final class TsqlFrontendAuditTest {
  @Test
  public void showProcedures() throws Exception {
    TExecRequest request = exec("SHOW PROCEDURES");
    assertEquals(TStmtType.TSQL, request.stmt_type);
    assertEquals("SHOW_PROCEDURES", request.tsql_request.audit_statement_type);
    assertEquals(1, request.access_events.size());
    assertEvent(request.access_events.get(0), "default", TCatalogObjectType.DATABASE, "ANY");
  }

  @Test
  public void tsqlCreateCallDrop() throws Exception {
    TExecRequest create = exec(
        "TSQL\nCREATE PROCEDURE audit_p AS BEGIN SELECT 1 AS n; END");
    assertEquals("TSQL", create.tsql_request.audit_statement_type);
    assertEquals(1, create.access_events.size());
    assertEvent(create.access_events.get(0), "default.audit_p",
        TCatalogObjectType.FUNCTION, "CREATE");

    TExecRequest call = exec("TSQL\nEXEC audit_p;");
    assertEquals("TSQL", call.tsql_request.audit_statement_type);
    assertEquals(1, call.access_events.size());
    assertEvent(call.access_events.get(0), "default.audit_p",
        TCatalogObjectType.FUNCTION, "SELECT");

    TExecRequest drop = exec("TSQL\nDROP PROCEDURE audit_p;");
    assertEquals("TSQL", drop.tsql_request.audit_statement_type);
    assertEquals(1, drop.access_events.size());
    assertEvent(drop.access_events.get(0), "default.audit_p",
        TCatalogObjectType.FUNCTION, "DROP");
  }

  @Test
  public void lpsqlCreateCallDrop() throws Exception {
    TExecRequest create = exec(
        "LPSQL\nCREATE OR REPLACE PROCEDURE audit_lp() BEGIN END");
    assertEquals("LPSQL", create.tsql_request.audit_statement_type);
    assertEquals(1, create.access_events.size());
    assertEvent(create.access_events.get(0), "default.audit_lp",
        TCatalogObjectType.FUNCTION, "CREATE");

    TExecRequest call = exec("LPSQL\nCALL audit_lp();");
    assertEquals("LPSQL", call.tsql_request.audit_statement_type);
    assertEquals(1, call.access_events.size());
    assertEvent(call.access_events.get(0), "default.audit_lp",
        TCatalogObjectType.FUNCTION, "SELECT");

    TExecRequest drop = exec("LPSQL\nDROP PROCEDURE audit_lp;");
    assertEquals("LPSQL", drop.tsql_request.audit_statement_type);
    assertEquals(1, drop.access_events.size());
    assertEvent(drop.access_events.get(0), "default.audit_lp",
        TCatalogObjectType.FUNCTION, "DROP");
  }

  @Test
  public void qualifiedNameUsesNamedDatabase() throws Exception {
    TExecRequest call = exec("TSQL\nEXEC other_db.audit_p;");
    assertEvent(call.access_events.get(0), "other_db.audit_p",
        TCatalogObjectType.FUNCTION, "SELECT");
  }

  private static TExecRequest exec(String sql) throws Exception {
    TQueryCtx queryCtx = new TQueryCtx();
    TClientRequest client = new TClientRequest();
    client.setStmt(sql);
    client.setQuery_options(new TQueryOptions());
    queryCtx.setClient_request(client);
    TSessionState session = new TSessionState();
    session.setDatabase("default");
    session.setConnected_user("audit_user");
    queryCtx.setSession(session);
    TExecRequest request = TsqlFrontend.tryExecRequest(
        null, queryCtx, new EventSequence("audit-test"), true);
    assertNotNull(sql, request);
    assertTrue(sql, request.isSetTsql_request());
    return request;
  }

  private static void assertEvent(TAccessEvent event, String name,
      TCatalogObjectType type, String privilege) {
    assertEquals(name, event.name);
    assertEquals(type, event.object_type);
    assertEquals(privilege, event.privilege);
  }
}
