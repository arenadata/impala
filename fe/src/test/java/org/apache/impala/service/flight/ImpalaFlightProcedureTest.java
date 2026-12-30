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

package org.apache.impala.service.flight;

import static org.apache.impala.service.flight.FakeHs2.column;
import static org.apache.impala.service.flight.FakeHs2.ints;
import static org.apache.impala.service.flight.FakeHs2.strings;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.CallOptions;
import org.apache.arrow.flight.FlightCallHeaders;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.HeaderCallOption;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.hive.service.rpc.thrift.TTypeId;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * LPSQL / T-SQL procedure batches through the Flight SQL endpoint, against a fake HS2
 * whose procedure runs for a while (GetOperationStatus RUNNING) like Impala's
 * TsqlExecutor: run to the end before the schema is asked for, started at prepare time,
 * not run for GetSchema, cancelled when the caller is gone.
 */
public class ImpalaFlightProcedureTest {
  private static final CallOption ALICE = user("alice");
  private static final String CALL = "LPSQL CALL p(2)";

  private FakeHs2 hs2_;
  private ImpalaFlightSqlServer server_;
  private BufferAllocator allocator_;
  private FlightSqlClient sql_;

  private static CallOption user(String name) {
    FlightCallHeaders headers = new FlightCallHeaders();
    headers.insert(ImpalaFlightAuthenticator.USER_HEADER, name);
    return new HeaderCallOption(headers);
  }

  @Before
  public void setUp() throws Exception {
    hs2_ = new FakeHs2();
    FakeHs2.Script call = hs2_.on(CALL)
        .schema(column("id", TTypeId.INT_TYPE), column("name", TTypeId.STRING_TYPE))
        .page(ints(1, 2), strings("a", "b"));
    call.runMs = 300;
    FlightSqlConfig conf = new FlightSqlConfig();
    conf.bindHost = "127.0.0.1";
    conf.port = 0;
    conf.authMethods = "none";
    conf.loopbackHost = "127.0.0.1";
    conf.loopbackPort = hs2_.port;
    conf.loopbackSsl = false;
    conf.loopbackDoAs = true;
    server_ = ImpalaFlightSqlServer.start(conf);
    allocator_ = new RootAllocator();
    sql_ = ImpalaFlightSqlServerTest.clientFor(allocator_, server_);
  }

  @After
  public void tearDown() throws Exception {
    sql_.close();
    allocator_.close();
    server_.close();
    hs2_.close();
  }

  private List<String> rows(FlightInfo info) throws Exception {
    List<String> out = new ArrayList<>();
    try (FlightStream stream =
             sql_.getStream(info.getEndpoints().get(0).getTicket(), ALICE)) {
      while (stream.next()) {
        for (int r = 0; r < stream.getRoot().getRowCount(); r++) {
          out.add(stream.getRoot().getVector(0).getObject(r) + ":"
              + stream.getRoot().getVector(1).getObject(r));
        }
      }
    }
    return out;
  }

  @Test
  public void testStatementWaitsForTheProcedure() throws Exception {
    long t0 = System.currentTimeMillis();
    FlightInfo info = sql_.execute(CALL, ALICE);
    assertTrue("FlightInfo before the procedure finished",
        System.currentTimeMillis() - t0 >= 300);
    assertEquals(2, info.getSchemaOptional().get().getFields().size());
    assertEquals(Arrays.asList("1:a", "2:b"), rows(info));
    assertEquals(Collections.singletonList(CALL), hs2_.statements);
  }

  /**
   * Prepare runs the procedure (its schema exists only then), so the JDBC driver gets a
   * dataset schema and reads the rows; the first execution takes that run.
   */
  @Test
  public void testPreparedProcedureRunsOnceWithItsSchema() throws Exception {
    FlightSqlClient.PreparedStatement ps = sql_.prepare(CALL, ALICE);
    assertEquals(2, ps.getResultSetSchema().getFields().size());
    assertEquals(1, hs2_.statements.size());
    assertEquals(Arrays.asList("1:a", "2:b"), rows(ps.execute(ALICE)));
    assertEquals(1, hs2_.statements.size());
    // a second execution is a second call
    assertEquals(Arrays.asList("1:a", "2:b"), rows(ps.execute(ALICE)));
    assertEquals(2, hs2_.statements.size());
    ps.close(ALICE);
  }

  /** HS2 ran 'sql' this many times. */
  private long runs(String sql) {
    return hs2_.statements.stream().filter(sql::equals).count();
  }

  /**
   * A prepared procedure executed as an update (executeUpdate): it ran at prepare time,
   * that run is reported, not a second one; a second executeUpdate is a second call.
   */
  @Test
  public void testPreparedProcedureUpdateRunsOnce() throws Exception {
    FlightSqlClient.PreparedStatement ps = sql_.prepare(CALL, ALICE);
    assertEquals(1, runs(CALL));
    ps.executeUpdate(ALICE);
    assertEquals(1, runs(CALL));
    // the session of the prepare-time run went back to the pool
    assertEquals(1, hs2_.opened.size());
    assertEquals(1, hs2_.closedOperations.get());
    ps.executeUpdate(ALICE);
    assertEquals(2, runs(CALL));
    ps.close(ALICE);
  }

  /** Restarts the endpoint with a short kept-result TTL. */
  private void restartWithResultTtl(long ttlMs) throws Exception {
    sql_.close();
    server_.close();
    FlightSqlConfig conf = new FlightSqlConfig();
    conf.bindHost = "127.0.0.1";
    conf.port = 0;
    conf.authMethods = "none";
    conf.loopbackHost = "127.0.0.1";
    conf.loopbackPort = hs2_.port;
    conf.loopbackSsl = false;
    conf.loopbackDoAs = true;
    conf.preparedResultTtlMs = ttlMs;
    server_ = ImpalaFlightSqlServer.start(conf);
    sql_ = ImpalaFlightSqlServerTest.clientFor(allocator_, server_);
  }

  private void awaitDiscarded(int closedOperations) throws Exception {
    long deadline = System.currentTimeMillis() + 10_000;
    while (hs2_.closedOperations.get() < closedOperations
        && System.currentTimeMillis() < deadline) {
      Thread.sleep(50);
    }
    assertEquals(closedOperations, hs2_.closedOperations.get());
  }

  /**
   * The result of a prepared procedure discarded before its execution (TTL): the
   * execution fails instead of running the batch a second time; executing it again
   * after that error is a new call.
   */
  @Test
  public void testExpiredProcedureResultIsNotRunAgain() throws Exception {
    restartWithResultTtl(1000);
    FlightSqlClient.PreparedStatement ps = sql_.prepare(CALL, ALICE);
    assertEquals(1, runs(CALL));
    awaitDiscarded(1);
    try {
      ps.execute(ALICE);
      fail("a discarded procedure result was executed");
    } catch (FlightRuntimeException e) {
      assertEquals(e.getMessage(), FlightStatusCode.NOT_FOUND, e.status().code());
      assertTrue(e.getMessage(), e.getMessage().contains("It was not run again"));
    }
    assertEquals(1, runs(CALL));
    assertEquals(Arrays.asList("1:a", "2:b"), rows(ps.execute(ALICE)));
    assertEquals(2, runs(CALL));
    ps.close(ALICE);
  }

  /** As an update, a procedure whose result was discarded reports its prepare-time run. */
  @Test
  public void testExpiredProcedureUpdateIsNotRunAgain() throws Exception {
    restartWithResultTtl(1000);
    FlightSqlClient.PreparedStatement ps = sql_.prepare(CALL, ALICE);
    awaitDiscarded(1);
    ps.executeUpdate(ALICE);
    assertEquals(1, runs(CALL));
    ps.close(ALICE);
  }

  /**
   * HS2 expires the session while the batch runs: the batch may have run (in part), so
   * it fails and is not repeated on a new session.
   */
  @Test
  public void testSessionExpiredWhileRunningIsNotRetried() {
    String sql = "LPSQL CALL expiring()";
    FakeHs2.Script script = hs2_.on(sql).schema(column("r", TTypeId.STRING_TYPE));
    script.statusError = "Client session expired due to more than 1s of inactivity";
    try {
      sql_.execute(sql, ALICE);
      fail("no error");
    } catch (FlightRuntimeException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("not run again"));
    }
    assertEquals(1, runs(sql));
  }

  /**
   * A query has no effect: when HS2 expires the session after it was started, it is
   * repeated once on a new session, unlike a procedure batch.
   */
  @Test
  public void testQueryRepeatedAfterSessionExpiry() throws Exception {
    String sql = "select id, name from t";
    FakeHs2.Script script = hs2_.on(sql)
        .schema(column("id", TTypeId.INT_TYPE), column("name", TTypeId.STRING_TYPE))
        .page(ints(1, 2), strings("a", "b"));
    script.expiredMetadataCalls = 1;
    assertEquals(Arrays.asList("1:a", "2:b"), rows(sql_.execute(sql, ALICE)));
    assertEquals(2, runs(sql));
    assertEquals(2, hs2_.opened.size());
  }

  /**
   * A BOM before LPSQL (a script saved by an editor) is a procedure batch, as for
   * Impala: started at prepare time, so the driver gets its schema and rows.
   */
  @Test
  public void testBomPrefixedProcedureIsPreparedWithItsSchema() throws Exception {
    String sql = "\uFEFF" + CALL;
    FakeHs2.Script call = hs2_.on(sql)
        .schema(column("id", TTypeId.INT_TYPE), column("name", TTypeId.STRING_TYPE))
        .page(ints(1, 2), strings("a", "b"));
    call.runMs = 300;
    FlightSqlClient.PreparedStatement ps = sql_.prepare(sql, ALICE);
    assertEquals(2, ps.getResultSetSchema().getFields().size());
    assertEquals(1, runs(sql));
    assertEquals(Arrays.asList("1:a", "2:b"), rows(ps.execute(ALICE)));
    assertEquals(1, runs(sql));
    ps.close(ALICE);
  }

  /**
   * A batch that only creates a procedure returns no rows: preparing it does not run
   * it, executeUpdate runs it once (as DDL).
   */
  @Test
  public void testPreparedCreateProcedureRunsWhenExecuted() throws Exception {
    String sql = "TSQL\nCREATE OR ALTER PROCEDURE p @n INT AS\nBEGIN\n  SELECT @n;\nEND";
    hs2_.on(sql).schema(column("result", TTypeId.STRING_TYPE));
    FlightSqlClient.PreparedStatement ps = sql_.prepare(sql, ALICE);
    assertEquals(0, ps.getResultSetSchema().getFields().size());
    assertEquals(0, runs(sql));
    ps.executeUpdate(ALICE);
    assertEquals(1, runs(sql));
    ps.close(ALICE);
  }

  /**
   * The statement finished, then closing it fails (HS2 expired the session): it has
   * run, so the update succeeds (row count unknown) and is not repeated.
   */
  @Test
  public void testCloseFailureAfterFinishIsNotAnError() throws Exception {
    String sql = "insert into t values (1)";
    FakeHs2.Script insert = hs2_.on(sql);
    insert.dmlRows = Collections.singletonMap("", 1L);
    insert.closeError = "Client session expired due to more than 1s of inactivity";
    assertEquals(0, sql_.executeUpdate(sql, ALICE));
    assertEquals(1, runs(sql));
    FlightSqlClient.PreparedStatement ps = sql_.prepare(sql, ALICE);
    assertEquals(0, ps.executeUpdate(ALICE));
    assertEquals(2, runs(sql));
    ps.close(ALICE);
  }

  /** GetSchema must not run it: cancelling a procedure leaves part of its work done. */
  @Test
  public void testGetSchemaDoesNotRunTheProcedure() {
    assertEquals(0, sql_.getExecuteSchema(CALL, ALICE).getSchema().getFields().size());
    assertEquals(Collections.emptyList(), hs2_.statements);
  }

  @Test
  public void testProcedureErrorIsTheClients() {
    hs2_.on("LPSQL CALL missing()").operationError = "Unknown procedure missing";
    try {
      sql_.execute("LPSQL CALL missing()", ALICE);
      fail("no error");
    } catch (FlightRuntimeException e) {
      assertEquals(e.getMessage(), FlightStatusCode.INVALID_ARGUMENT, e.status().code());
      assertTrue(e.getMessage(), e.getMessage().contains("Unknown procedure missing"));
    }
  }

  /**
   * A batch that only drops procedures is an update: its errors (no such procedure, one
   * owned by another user) are the client's there too, through a statement and a
   * prepared statement. An ownership denial is UNAUTHORIZED.
   */
  @Test
  public void testProcedureUpdateErrorIsTheClients() throws Exception {
    String drop = "LPSQL DROP PROCEDURE db.p;";
    hs2_.on(drop).operationError =
        "AuthorizationException: Procedure db.p is owned by 'bob'";
    String missing = "TSQL\nDROP PROCEDURE missing;";
    hs2_.on(missing).operationError = "Unknown procedure missing";
    for (String sql : new String[] {drop, missing}) {
      FlightStatusCode expected = sql.equals(drop)
          ? FlightStatusCode.UNAUTHORIZED : FlightStatusCode.INVALID_ARGUMENT;
      try {
        sql_.executeUpdate(sql, ALICE);
        fail("no error: " + sql);
      } catch (FlightRuntimeException e) {
        assertEquals(e.getMessage(), expected, e.status().code());
      }
      FlightSqlClient.PreparedStatement ps = sql_.prepare(sql, ALICE);
      try {
        ps.executeUpdate(ALICE);
        fail("no error: " + sql);
      } catch (FlightRuntimeException e) {
        assertEquals(e.getMessage(), expected, e.status().code());
      }
      ps.close(ALICE);
    }
    // a failed statement that is not a procedure batch is still INTERNAL
    hs2_.on("insert into t values (1)").operationError = "Memory limit exceeded";
    try {
      sql_.executeUpdate("insert into t values (1)", ALICE);
      fail("no error");
    } catch (FlightRuntimeException e) {
      assertEquals(e.getMessage(), FlightStatusCode.INTERNAL, e.status().code());
    }
  }

  /** A client that gives up (deadline) cancels the procedure: no orphan keeps running. */
  @Test
  public void testCallerTimeoutCancelsTheProcedure() throws Exception {
    hs2_.on("LPSQL CALL slow()").schema(column("r", TTypeId.STRING_TYPE)).runMs = 60_000;
    try {
      sql_.execute("LPSQL CALL slow()", ALICE, CallOptions.timeout(1, TimeUnit.SECONDS));
      fail("returned before the procedure finished");
    } catch (FlightRuntimeException e) {
      assertEquals(e.getMessage(), FlightStatusCode.TIMED_OUT, e.status().code());
    }
    long deadline = System.currentTimeMillis() + 10_000;
    while (hs2_.cancelledOperations.get() == 0 && System.currentTimeMillis() < deadline) {
      Thread.sleep(50);
    }
    assertTrue(hs2_.cancelledOperations.get() >= 1);
    // the endpoint still works, and the session went back to the pool
    assertEquals(Arrays.asList("1:a", "2:b"), rows(sql_.execute(CALL, ALICE)));
    assertEquals(1, hs2_.opened.size());
  }
}
