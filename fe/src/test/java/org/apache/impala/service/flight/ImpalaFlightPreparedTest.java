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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightCallHeaders;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.HeaderCallOption;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.hive.service.rpc.thrift.TTypeId;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Prepared statements through the Flight SQL endpoint, against a fake HS2. */
public class ImpalaFlightPreparedTest {
  private static final CallOption ALICE = user("alice");
  private static final CallOption BOB = user("bob");
  private static final String QUERY = "select id, name from t";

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
    hs2_.on(QUERY)
        .schema(column("id", TTypeId.INT_TYPE), column("name", TTypeId.STRING_TYPE))
        .page(ints(1, 2), strings("a", "b"));
    FlightSqlConfig conf = new FlightSqlConfig();
    conf.bindHost = "127.0.0.1";
    conf.port = 0;
    conf.authMethods = "none";
    conf.loopbackHost = "127.0.0.1";
    conf.loopbackPort = hs2_.port;
    conf.loopbackSsl = false;
    conf.loopbackDoAs = true;
    conf.loopbackMaxSessionsPerUser = 2;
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

  private static void assertCode(FlightStatusCode code, String messagePart,
      Runnable call) {
    try {
      call.run();
      fail("expected " + code);
    } catch (FlightRuntimeException e) {
      assertEquals(e.getMessage(), code, e.status().code());
      if (messagePart != null) {
        assertTrue(e.getMessage(), e.getMessage().contains(messagePart));
      }
    }
  }

  @Test
  public void testQueryRunsOnceForPrepareAndFirstExecution() throws Exception {
    FlightSqlClient.PreparedStatement ps = sql_.prepare(QUERY, ALICE);
    assertEquals(Arrays.asList("id", "name"), Arrays.asList(
        ps.getResultSetSchema().getFields().get(0).getName(),
        ps.getResultSetSchema().getFields().get(1).getName()));
    assertEquals(0, ps.getParameterSchema().getFields().size());
    assertEquals(Collections.singletonList(QUERY), hs2_.statements);
    // first execution: the result started at prepare time
    assertEquals(Arrays.asList("1:a", "2:b"), rows(ps.execute(ALICE)));
    assertEquals(1, hs2_.statements.size());
    // second execution runs again
    assertEquals(Arrays.asList("1:a", "2:b"), rows(ps.execute(ALICE)));
    assertEquals(2, hs2_.statements.size());
    assertEquals(2, ps.fetchSchema(ALICE).getSchema().getFields().size());
    ps.close(ALICE);
    // one session for everything, back in the pool
    assertEquals(1, hs2_.opened.size());
  }

  @Test
  public void testUpdatesRunOnlyWhenExecuted() {
    hs2_.on("insert into t values (1), (2)").dmlRows = Collections.singletonMap("", 2L);
    hs2_.on("create table t (a int)");
    FlightSqlClient.PreparedStatement insert =
        sql_.prepare("insert into t values (1), (2)", ALICE);
    FlightSqlClient.PreparedStatement ddl = sql_.prepare("create table t (a int)", ALICE);
    assertEquals(0, insert.getResultSetSchema().getFields().size());
    assertTrue("nothing runs at prepare", hs2_.statements.isEmpty());
    assertEquals(2, insert.executeUpdate(ALICE));
    assertEquals(0, ddl.executeUpdate(ALICE));
    assertEquals(2, hs2_.statements.size());
    insert.close(ALICE);
    ddl.close(ALICE);
  }

  /**
   * Each execution of a prepared update runs it, through DoPut or GetFlightInfo (the
   * JDBC driver sends no result request after an update; ImpalaFlightJdbcDriverTest).
   */
  @Test
  public void testEachExecutionOfAnUpdateRuns() throws Exception {
    hs2_.on("create table t (a int)");
    FlightSqlClient.PreparedStatement ps = sql_.prepare("create table t (a int)", ALICE);
    assertEquals(0, ps.executeUpdate(ALICE));
    assertEquals(1, hs2_.statements.size());
    FlightInfo info = ps.execute(ALICE);
    assertEquals(0, info.getSchema().getFields().size());
    assertEquals(Collections.emptyList(), rows(info));
    assertEquals(2, hs2_.statements.size());
    ps.close(ALICE);
  }

  /** WITH ... INSERT is an update: not run at prepare, run once by executeUpdate. */
  @Test
  public void testWithInsertRunsOnce() throws Exception {
    String sql = "with a as (select 1 x) insert into t select x from a";
    hs2_.on(sql).dmlRows = Collections.singletonMap("", 1L);
    FlightSqlClient.PreparedStatement ps = sql_.prepare(sql, ALICE);
    assertEquals(0, ps.getResultSetSchema().getFields().size());
    assertTrue("nothing runs at prepare", hs2_.statements.isEmpty());
    assertEquals(1, ps.executeUpdate(ALICE));
    assertEquals(Collections.singletonList(sql), hs2_.statements);
    ps.close(ALICE);
  }

  /**
   * A statement taken for a query that has no result set ran at prepare time: its first
   * execution (update or query) reports that run instead of running it again.
   */
  @Test
  public void testStatementWithoutResultSetRanAtPrepareRunsOnce() throws Exception {
    String sql = "show nothing";
    hs2_.on(sql).dmlRows = Collections.singletonMap("", 3L);
    FlightSqlClient.PreparedStatement ps = sql_.prepare(sql, ALICE);
    assertEquals(0, ps.getResultSetSchema().getFields().size());
    assertEquals(1, hs2_.statements.size());
    assertEquals(3, ps.executeUpdate(ALICE));
    assertEquals(1, hs2_.statements.size());
    // a second execution runs it
    assertEquals(Collections.emptyList(), rows(ps.execute(ALICE)));
    assertEquals(2, hs2_.statements.size());
    ps.close(ALICE);

    FlightSqlClient.PreparedStatement other = sql_.prepare(sql, ALICE);
    assertEquals(3, hs2_.statements.size());
    // its first execution reports the run at prepare time
    assertEquals(Collections.emptyList(), rows(other.execute(ALICE)));
    assertEquals(3, hs2_.statements.size());
    other.close(ALICE);
  }

  /**
   * Prepared but unexecuted queries hold sessions: with none left, the oldest result is
   * stopped (that statement runs again when executed) instead of failing the call.
   */
  @Test
  public void testOldestPreparedResultMakesRoomForANewCall() throws Exception {
    FlightSqlClient.PreparedStatement first = sql_.prepare(QUERY, ALICE);
    Thread.sleep(5);
    FlightSqlClient.PreparedStatement second = sql_.prepare(QUERY, ALICE);
    // both sessions are held by the prepared results: this call frees the first
    sql_.executeUpdate("drop table t", ALICE);
    assertEquals(1, hs2_.cancelledOperations.get());
    assertEquals(2, hs2_.opened.size());
    assertEquals(3, hs2_.statements.size());
    // the second still has its result, the first runs again
    assertEquals(Arrays.asList("1:a", "2:b"), rows(second.execute(ALICE)));
    assertEquals(3, hs2_.statements.size());
    assertEquals(Arrays.asList("1:a", "2:b"), rows(first.execute(ALICE)));
    assertEquals(4, hs2_.statements.size());
    first.close(ALICE);
    second.close(ALICE);
  }

  @Test
  public void testQueryThroughTheUpdatePath() {
    FlightSqlClient.PreparedStatement ps = sql_.prepare(QUERY, ALICE);
    // the prepare-time result is discarded, the statement runs as an update
    assertEquals(0, ps.executeUpdate(ALICE));
    assertEquals(1, hs2_.cancelledOperations.get());
    assertEquals(2, hs2_.statements.size());
    ps.close(ALICE);
  }

  @Test
  public void testParametersAreRejected() {
    FlightSqlClient.PreparedStatement ps = sql_.prepare(QUERY, ALICE);
    try (IntVector p = new IntVector("p", allocator_)) {
      p.allocateNew(1);
      p.set(0, 1);
      p.setValueCount(1);
      try (VectorSchemaRoot params = VectorSchemaRoot.of(p)) {
        params.setRowCount(1);
        ps.setParameters(params);
        assertCode(FlightStatusCode.INVALID_ARGUMENT, "parameters are not supported",
            () -> ps.execute(ALICE));
        ps.clearParameters();
      }
      ps.close(ALICE);
    }
  }

  @Test
  public void testHandleBelongsToItsOwner() {
    FlightSqlClient.PreparedStatement ps = sql_.prepare(QUERY, ALICE);
    assertCode(FlightStatusCode.NOT_FOUND, "Unknown or expired",
        () -> ps.execute(BOB));
    assertCode(FlightStatusCode.NOT_FOUND, null, () -> ps.executeUpdate(BOB));
    ps.close(ALICE);
  }

  @Test
  public void testCloseDiscardsTheUnusedResult() {
    FlightSqlClient.PreparedStatement ps = sql_.prepare(QUERY, ALICE);
    ps.close(ALICE);
    assertEquals(1, hs2_.cancelledOperations.get());
    assertEquals(1, hs2_.closedOperations.get());
    // the session went back: the next statement does not open another one
    sql_.executeUpdate("drop table t", ALICE);
    assertEquals(1, hs2_.opened.size());
  }

  @Test
  public void testPrepareErrorsAreMapped() {
    hs2_.on("select * from missing").executeError =
        "AnalysisException: Could not resolve table reference: 'missing'";
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "Could not resolve table reference",
        () -> sql_.prepare("select * from missing", ALICE));
  }

  @Test
  public void testRegistryExpiry() {
    AtomicInteger discarded = new AtomicInteger();
    // a running result (an operation): kept for the first execution
    StartedStatement started = new StartedStatement(null,
        new org.apache.hive.service.rpc.thrift.TOperationHandle(), null);
    try (PreparedRegistry registry =
             new PreparedRegistry(s -> discarded.incrementAndGet(), 1000, 10000)) {
      String id = registry.register("alice", "select 1", true, null, started);
      assertNull(registry.get(id, "bob"));
      long now = System.currentTimeMillis();
      assertEquals(0, registry.expire(now));
      // cached result too old: discarded, statement kept
      assertEquals(1, registry.expire(now + 2000));
      assertEquals(1, discarded.get());
      assertNull(registry.get(id, "alice").takePending().cached);
      // idle handle dropped
      assertEquals(1, registry.expire(System.currentTimeMillis() + 20000));
      assertEquals(0, registry.size());
    }
  }

  /**
   * A procedure batch whose kept result is discarded (TTL, no session left) is EXPIRED:
   * its execution fails instead of running it again; a query is run again.
   */
  @Test
  public void testRegistryExpiredProcedureIsNotRunAgain() {
    AtomicInteger discarded = new AtomicInteger();
    StartedStatement call = new StartedStatement(null,
        new org.apache.hive.service.rpc.thrift.TOperationHandle(), null);
    StartedStatement query = new StartedStatement(null,
        new org.apache.hive.service.rpc.thrift.TOperationHandle(), null);
    try (PreparedRegistry registry =
             new PreparedRegistry(s -> discarded.incrementAndGet(), 1000, 60_000)) {
      String p = registry.register("alice", "LPSQL CALL p()", true, null, call);
      String q = registry.register("alice", "select 1", true, null, query);
      assertEquals(2, registry.expire(System.currentTimeMillis() + 2000));
      assertEquals(2, discarded.get());
      assertEquals(PreparedRegistry.Execution.RESULT_EXPIRED,
          PreparedRegistry.nextExecution(registry.get(p, "alice").takePending()));
      assertEquals(PreparedRegistry.Execution.RUN,
          PreparedRegistry.nextExecution(registry.get(q, "alice").takePending()));
      // after that error an execution is a new call
      assertEquals(PreparedRegistry.Execution.RUN,
          PreparedRegistry.nextExecution(registry.get(p, "alice").takePending()));
      // no session left: a query result goes first, even a newer one
      String p2 = registry.register("alice", "TSQL EXEC p", true, null, call);
      String q2 = registry.register("alice", "select 2", true, null, query);
      assertTrue(registry.discardOldestCached("alice"));
      assertEquals(PreparedRegistry.Execution.RUN,
          PreparedRegistry.nextExecution(registry.get(q2, "alice").takePending()));
      // then the procedure result: its execution fails
      assertTrue(registry.discardOldestCached("alice"));
      assertEquals(PreparedRegistry.Execution.RESULT_EXPIRED,
          PreparedRegistry.nextExecution(registry.get(p2, "alice").takePending()));
      assertFalse(registry.discardOldestCached("alice"));
    }
  }

  /**
   * At most maxPerUser statements per user: past it the one unused longest is dropped
   * (with its kept result); other users are not affected, closed ones free their place.
   */
  @Test
  public void testRegistryLimitPerUser() throws Exception {
    AtomicInteger discarded = new AtomicInteger();
    StartedStatement started = new StartedStatement(null,
        new org.apache.hive.service.rpc.thrift.TOperationHandle(), null);
    try (PreparedRegistry registry =
             new PreparedRegistry(s -> discarded.incrementAndGet(), 60_000, 60_000, 3)) {
      String a = registry.register("alice", "select 1", true, null, null);
      Thread.sleep(5);
      String b = registry.register("alice", "select 2", true, null, started);
      Thread.sleep(5);
      String c = registry.register("alice", "select 3", true, null, null);
      String x = registry.register("bob", "select 9", true, null, null);
      Thread.sleep(5);
      registry.get(a, "alice"); // used: now b is the one unused longest
      Thread.sleep(5);
      String d = registry.register("alice", "select 4", true, null, null);
      assertNull("b dropped", registry.get(b, "alice"));
      assertEquals("its kept result discarded", 1, discarded.get());
      for (String id : new String[] {a, c, d}) assertTrue(registry.get(id, "alice") != null);
      assertTrue(registry.get(x, "bob") != null);
      assertEquals(4, registry.size());
      // a closed statement frees its place
      assertTrue(registry.close(c, "alice"));
      String e = registry.register("alice", "select 5", true, null, null);
      assertEquals(4, registry.size());
      for (String id : new String[] {a, d, e}) assertTrue(registry.get(id, "alice") != null);
      // the limit is per user
      registry.register("bob", "select 10", true, null, null);
      registry.register("bob", "select 11", true, null, null);
      assertEquals(6, registry.size());
    }
  }

  @Test
  public void testNextExecutionRule() {
    long now = 1_000_000;
    StartedStatement started = new StartedStatement(null, null, null);
    assertEquals(PreparedRegistry.Execution.USE_CACHED, PreparedRegistry.nextExecution(
        PreparedRegistry.Pending.cached(started, now)));
    // ran when it was prepared: not again for its first execution
    assertEquals(PreparedRegistry.Execution.EMPTY_RESULT, PreparedRegistry.nextExecution(
        PreparedRegistry.Pending.ranAtPrepare(2, now)));
    // anything else (also after an update through DoPut) runs
    assertEquals(PreparedRegistry.Execution.RUN,
        PreparedRegistry.nextExecution(PreparedRegistry.Pending.NONE));
  }
}
