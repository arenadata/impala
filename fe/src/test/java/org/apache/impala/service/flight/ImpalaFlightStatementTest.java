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
import static org.apache.impala.service.flight.FakeHs2.strings;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.CancelFlightInfoRequest;
import org.apache.arrow.flight.CancelStatus;
import org.apache.arrow.flight.FlightCallHeaders;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.FlightServerMiddleware;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.HeaderCallOption;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.flight.sql.impl.FlightSql.TicketStatementQuery;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.hive.service.rpc.thrift.TColumn;
import org.apache.hive.service.rpc.thrift.TI32Column;
import org.apache.hive.service.rpc.thrift.TOperationHandle;
import org.apache.hive.service.rpc.thrift.TTypeId;
import org.apache.impala.shaded.flight.com.google.protobuf.ByteString;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Statements through the Flight SQL endpoint, against a fake HS2. */
public class ImpalaFlightStatementTest {
  private static final CallOption ALICE = user("alice");
  private static final CallOption BOB = user("bob");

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
    FlightSqlConfig conf = new FlightSqlConfig();
    conf.bindHost = "127.0.0.1";
    conf.port = 0;
    conf.authMethods = "none";
    conf.fetchRows = 2;
    conf.clientWaitMs = 1000;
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

  private static TColumn ints(Integer... values) {
    return TColumn.i32Val(new TI32Column(Arrays.asList(values),
        java.nio.ByteBuffer.wrap(new byte[1])));
  }

  /** All rows of a statement as "id:name" strings; counts the batches in 'batches'. */
  private List<String> rows(FlightInfo info, CallOption option, int[] batches)
      throws Exception {
    List<String> out = new ArrayList<>();
    try (FlightStream stream =
             sql_.getStream(info.getEndpoints().get(0).getTicket(), option)) {
      while (stream.next()) {
        if (batches != null && stream.getRoot().getRowCount() > 0) batches[0]++;
        for (int r = 0; r < stream.getRoot().getRowCount(); r++) {
          out.add(stream.getRoot().getVector(0).getObject(r) + ":"
              + stream.getRoot().getVector(1).getObject(r));
        }
      }
    }
    return out;
  }

  private void assertCode(FlightStatusCode code, String messagePart, Runnable call) {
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
  public void testQueryStreamsAllPagesAsBatches() throws Exception {
    hs2_.on("select id, name from t")
        .schema(column("id", TTypeId.INT_TYPE), column("name", TTypeId.STRING_TYPE))
        .page(ints(1, 2), strings("a", "b"))
        .page(ints(3), strings((String) null));
    FlightInfo info = sql_.execute("select id, name from t", ALICE);
    assertEquals(new ArrowType.Int(32, true),
        info.getSchema().getFields().get(0).getType());
    assertEquals("name", info.getSchema().getFields().get(1).getName());
    int[] batches = {0};
    assertEquals(Arrays.asList("1:a", "2:b", "3:null"), rows(info, ALICE, batches));
    assertEquals(2, batches[0]);
    // the statement ran as alice; its operation was closed, the session reused next time
    assertEquals("alice", hs2_.opened.get(0).getConfiguration().get("impala.doas.user"));
    assertEquals(1, hs2_.closedOperations.get());
    rows(sql_.execute("select id, name from t", ALICE), ALICE, null);
    assertEquals(1, hs2_.opened.size());
  }

  /**
   * Impala returns no rows with more to come when the coordinator has none within
   * fetch_rows_timeout_ms (a slow query): the stream must go on.
   */
  /**
   * Wide rows go out in batches of about batchBytes, so a page larger than the memory
   * limit still streams, and the next fetch asks for fewer rows.
   */
  @Test
  public void testWideRowsAreSplitIntoBatches() throws Exception {
    char[] chars = new char[1_000_000];
    Arrays.fill(chars, 'x');
    String wide = new String(chars);
    try (FakeHs2 hs2 = new FakeHs2()) {
      hs2.on("select id, doc from wide")
          .schema(column("id", TTypeId.INT_TYPE), column("doc", TTypeId.STRING_TYPE))
          .page(ints(1, 2, 3, 4), strings(wide, wide, wide, wide))
          .page(ints(5, 6, 7, 8), strings(wide, wide, wide, wide));
      FlightSqlConfig conf = new FlightSqlConfig();
      conf.bindHost = "127.0.0.1";
      conf.port = 0;
      conf.authMethods = "none";
      conf.loopbackHost = "127.0.0.1";
      conf.loopbackPort = hs2.port;
      conf.loopbackSsl = false;
      conf.loopbackDoAs = true;
      // one page (4 MB) does not fit in the limit, one row does
      conf.memoryLimitBytes = 3L << 20;
      conf.fetchRows = 100;
      conf.batchBytes = 1L << 20;
      conf.fetchBytes = 2L << 20;
      try (ImpalaFlightSqlServer server = ImpalaFlightSqlServer.start(conf);
           FlightSqlClient sql =
               ImpalaFlightSqlServerTest.clientFor(allocator_, server)) {
        FlightInfo info = sql.execute("select id, doc from wide", ALICE);
        int[] batches = {0};
        List<Integer> ids = new ArrayList<>();
        try (FlightStream stream =
                 sql.getStream(info.getEndpoints().get(0).getTicket(), ALICE)) {
          while (stream.next()) {
            if (stream.getRoot().getRowCount() > 0) batches[0]++;
            for (int r = 0; r < stream.getRoot().getRowCount(); r++) {
              ids.add((Integer) stream.getRoot().getVector(0).getObject(r));
              assertEquals(wide.length(),
                  stream.getRoot().getVector(1).getObject(r).toString().length());
            }
          }
        }
        assertEquals(Arrays.asList(1, 2, 3, 4, 5, 6, 7, 8), ids);
        assertEquals(8, batches[0]);
        // ~1 MB rows: the second fetch asks for 2 MB of them
        assertEquals(Arrays.asList(100, 2), hs2.fetchSizes);
      }
    }
  }

  @Test
  public void testNextFetchRows() {
    // narrow rows: the configured maximum
    assertEquals(10000, ImpalaFlightSqlProducer.nextFetchRows(1000, 10, 32 << 20, 10000));
    // 1 MB rows, 32 MB per fetch
    assertEquals(32,
        ImpalaFlightSqlProducer.nextFetchRows(4L << 20, 4, 32 << 20, 10000));
    // a row larger than a whole fetch: still one
    assertEquals(1,
        ImpalaFlightSqlProducer.nextFetchRows(64L << 20, 1, 32 << 20, 10000));
  }

  @Test
  public void testEmptyFetchWithMoreRowsDoesNotEndTheStream() throws Exception {
    hs2_.on("select id, name from slow")
        .schema(column("id", TTypeId.INT_TYPE), column("name", TTypeId.STRING_TYPE))
        .page(FakeHs2.ints(1), strings("a"))
        .page(FakeHs2.ints(), strings())
        .page(FakeHs2.ints(2), strings("b"));
    assertEquals(Arrays.asList("1:a", "2:b"),
        rows(sql_.execute("select id, name from slow", ALICE), ALICE, null));
  }

  /**
   * A client that stops reading gets an error, never a cut-off "complete" result. The
   * producer is called directly with a listener that never becomes ready (over the
   * network the Arrow client buffers the stream, so the server would not wait).
   */
  @Test
  public void testSlowReaderGetsAnError() throws Exception {
    hs2_.on("select id, name from t")
        .schema(column("id", TTypeId.INT_TYPE), column("name", TTypeId.STRING_TYPE))
        .page(FakeHs2.ints(1), strings("a"))
        .page(FakeHs2.ints(2), strings("b"));
    List<String> calls = new ArrayList<>();
    Throwable[] error = {null};
    FlightProducer.ServerStreamListener listener = (FlightProducer.ServerStreamListener)
        Proxy.newProxyInstance(getClass().getClassLoader(),
            new Class<?>[] {FlightProducer.ServerStreamListener.class},
            (proxy, method, args) -> {
              calls.add(method.getName());
              if (method.getName().equals("error")) error[0] = (Throwable) args[0];
              // never ready, never cancelled
              return method.getReturnType() == boolean.class ? Boolean.FALSE : null;
            });
    try (LoopbackSessions sessions =
             LoopbackSessions.create(new LoopbackConfig(loopbackConf()));
         QueryRegistry queries = new QueryRegistry(sessions, 60_000, 0);
         PreparedRegistry prepared = new PreparedRegistry(s -> {}, 60_000, 60_000);
         BufferAllocator allocator = new RootAllocator()) {
      ImpalaFlightSqlProducer producer = new ImpalaFlightSqlProducer("test", sessions,
          queries, prepared, allocator, 2, 8L << 20, 32L << 20, 200,
          new ClientStates(3600, 1000));
      LoopbackSession session = sessions.borrow("alice");
      TOperationHandle op = session.execute("select id, name from t");
      String id = queries.register("alice", session, op,
          HiveRowSetConverter.arrowSchema(session.resultSchema(op)));
      producer.getStreamStatement(TicketStatementQuery.newBuilder()
          .setStatementHandle(ByteString.copyFromUtf8(id)).build(),
          context("alice"), listener);
    }
    assertTrue(calls.toString(), calls.contains("error"));
    assertTrue(calls.toString(), !calls.contains("completed"));
    assertTrue(calls.toString(), !calls.contains("putNext"));
    assertEquals(FlightStatusCode.TIMED_OUT,
        ((FlightRuntimeException) error[0]).status().code());
    assertEquals(1, hs2_.cancelledOperations.get());
  }

  private static FlightProducer.CallContext context(String user) {
    return new FlightProducer.CallContext() {
      @Override public String peerIdentity() { return user; }
      @Override public boolean isCancelled() { return false; }
      @Override public <T extends FlightServerMiddleware> T getMiddleware(
          FlightServerMiddleware.Key<T> key) {
        return null;
      }
      @Override public Map<FlightServerMiddleware.Key<?>, FlightServerMiddleware>
          getMiddleware() {
        return Collections.emptyMap();
      }
    };
  }

  /** A client that goes away while the query runs: the query is cancelled. */
  @Test
  public void testClientCancelStopsARunningQuery() throws Exception {
    FakeHs2.Script slow = hs2_.on("select slow").schema(column("x", TTypeId.STRING_TYPE))
        .page(strings("never"));
    slow.stillExecutingFetches = Integer.MAX_VALUE;
    slow.fetchDelayMs = 20;
    FlightInfo info = sql_.execute("select slow", ALICE);
    FlightStream stream = sql_.getStream(info.getEndpoints().get(0).getTicket(), ALICE);
    Thread.sleep(200);
    stream.cancel("client gone", null);
    closeQuietly(stream);
    waitFor(() -> hs2_.cancelledOperations.get() == 1);
    // the operation was closed and the session went back to the pool
    waitFor(() -> hs2_.closedOperations.get() == 1);
  }

  private static void closeQuietly(FlightStream stream) {
    try {
      stream.close();
    } catch (Exception e) {
      // cancelled or failed streams may fail to close
    }
  }

  private static void waitFor(java.util.function.BooleanSupplier condition)
      throws InterruptedException {
    long deadline = System.currentTimeMillis() + 10_000;
    while (!condition.getAsBoolean()) {
      assertTrue("condition not met within 10 s", System.currentTimeMillis() < deadline);
      Thread.sleep(20);
    }
  }

  /**
   * A client that does not send its bearer token back (this one sends x-user-name with
   * every call) has no session state: its USE / SET / UNSET are rejected.
   */
  @Test
  public void testSessionStatementsNeedAClientSession() {
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "USE needs a Flight SQL session",
        () -> sql_.execute("use db2", ALICE));
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "SET needs a Flight SQL session",
        () -> sql_.executeUpdate("set mem_limit=1g", ALICE));
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "UNSET needs a Flight SQL session",
        () -> sql_.getExecuteSchema("unset mem_limit", ALICE));
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "db.table",
        () -> sql_.prepare(" /* c */ USE db2", ALICE));
    assertTrue(hs2_.statements.isEmpty());
  }

  @Test
  public void testColumnMetadataInFlightInfoAndStream() throws Exception {
    hs2_.on("select id, name from t")
        .schema(column("id", TTypeId.INT_TYPE), column("name", TTypeId.STRING_TYPE))
        .page(ints(1), strings("a"));
    FlightInfo info = sql_.execute("select id, name from t", ALICE);
    assertEquals("INT", info.getSchema().getFields().get(0).getMetadata()
        .get("ARROW:FLIGHT:SQL:TYPE_NAME"));
    assertEquals(String.valueOf(Integer.MAX_VALUE), info.getSchema().getFields().get(1)
        .getMetadata().get("ARROW:FLIGHT:SQL:PRECISION"));
    try (FlightStream stream =
             sql_.getStream(info.getEndpoints().get(0).getTicket(), ALICE)) {
      while (stream.next()) {
        // drain
      }
      assertEquals(info.getSchema(), stream.getSchema());
    }
  }

  @Test
  public void testTicketIsUsableOnceAndOnlyByItsOwner() throws Exception {
    FlightInfo info = sql_.execute("select user(), effective_user()", ALICE);
    assertCode(FlightStatusCode.NOT_FOUND, "Unknown, expired or already fetched",
        () -> drain(info, BOB));
    assertEquals(Collections.singletonList("impala/host@REALM:alice"),
        rows(info, ALICE, null));
    assertCode(FlightStatusCode.NOT_FOUND, null, () -> drain(info, ALICE));
  }

  private void drain(FlightInfo info, CallOption option) {
    try {
      rows(info, option, null);
    } catch (FlightRuntimeException e) {
      throw e;
    } catch (Exception e) {
      throw new AssertionError(e);
    }
  }

  @Test
  public void testStatementWithoutResultSet() throws Exception {
    hs2_.on("create table t (a int)");
    FlightInfo info = sql_.execute("create table t (a int)", ALICE);
    assertEquals(0, info.getSchema().getFields().size());
    assertEquals(Collections.emptyList(), rows(info, ALICE, null));
    assertEquals(Collections.singletonList("create table t (a int)"), hs2_.statements);
  }

  @Test
  public void testUpdateCounts() {
    hs2_.on("insert into t values (1), (2)").dmlRows =
        Collections.singletonMap("", 2L);
    hs2_.on("drop table t");
    assertEquals(2, sql_.executeUpdate("insert into t values (1), (2)", ALICE));
    assertEquals(0, sql_.executeUpdate("drop table t", ALICE));
    assertEquals(1, hs2_.opened.size());
  }

  @Test
  public void testErrorsAreMapped() {
    hs2_.on("select * from missing").executeError =
        "AnalysisException: Could not resolve table reference: 'missing'";
    hs2_.on("select * from secret").executeError =
        "AuthorizationException: User 'alice' does not have privileges to access: secret";
    hs2_.on("select boom").schema(column("x", TTypeId.STRING_TYPE)).fetchError =
        "Query 1 failed: something went wrong";
    hs2_.on("select * from ambiguous").executeError =
        "Query 1 failed:\nAnalysisException: Column/field reference is ambiguous";
    // exception and status names inside a message do not count
    hs2_.on("select * from cancelled_orders").executeError =
        "Failed to open hdfs://nn/wh/Cancelled_orders/1.parq: no AnalysisException here";
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "Could not resolve table reference",
        () -> sql_.execute("select * from missing", ALICE));
    assertCode(FlightStatusCode.UNAUTHORIZED, "does not have privileges",
        () -> sql_.execute("select * from secret", ALICE));
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "is ambiguous",
        () -> sql_.execute("select * from ambiguous", ALICE));
    assertCode(FlightStatusCode.INTERNAL, "Cancelled_orders",
        () -> sql_.execute("select * from cancelled_orders", ALICE));
    FlightInfo info = sql_.execute("select boom", ALICE);
    assertCode(FlightStatusCode.INTERNAL, "something went wrong",
        () -> drain(info, ALICE));
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "Could not resolve table reference",
        () -> sql_.executeUpdate("select * from missing", ALICE));
    // failed statements gave their session back: still one session
    sql_.executeUpdate("drop table t", ALICE);
    assertEquals(1, hs2_.opened.size());
  }

  @Test
  public void testSchemaOnlyRunsQueries() {
    hs2_.on("select id, name from t")
        .schema(column("id", TTypeId.INT_TYPE), column("name", TTypeId.STRING_TYPE));
    assertEquals(2, sql_.getExecuteSchema("select id, name from t", ALICE).getSchema()
        .getFields().size());
    assertEquals(1, hs2_.cancelledOperations.get());
    assertEquals(0, sql_.getExecuteSchema("drop table t", ALICE).getSchema()
        .getFields().size());
    assertEquals(Collections.singletonList("select id, name from t"), hs2_.statements);
  }

  @Test
  public void testCancelBeforeFetch() throws Exception {
    FlightInfo info = sql_.execute("select user(), effective_user()", ALICE);
    assertEquals(CancelStatus.CANCELLED,
        sql_.cancelFlightInfo(new CancelFlightInfoRequest(info), ALICE).getStatus());
    assertEquals(1, hs2_.cancelledOperations.get());
    assertCode(FlightStatusCode.NOT_FOUND, null, () -> drain(info, ALICE));
    assertEquals(CancelStatus.NOT_CANCELLABLE,
        sql_.cancelFlightInfo(new CancelFlightInfoRequest(info), ALICE).getStatus());
  }

  /**
   * The first fetch of a statement asks for few rows (their width is unknown), not
   * fetchRows: wide rows never come 10000 at a time onto the heap.
   */
  @Test
  public void testFirstFetchIsSmall() throws Exception {
    FlightSqlConfig conf = new FlightSqlConfig();
    conf.bindHost = "127.0.0.1";
    conf.port = 0;
    conf.authMethods = "none";
    conf.loopbackHost = "127.0.0.1";
    conf.loopbackPort = hs2_.port;
    conf.loopbackSsl = false;
    conf.loopbackDoAs = true;
    assertEquals(10000, conf.fetchRows);
    try (ImpalaFlightSqlServer server = ImpalaFlightSqlServer.start(conf);
         FlightSqlClient sql = ImpalaFlightSqlServerTest.clientFor(allocator_, server)) {
      FlightInfo info = sql.execute("select user(), effective_user()", ALICE);
      try (FlightStream stream =
               sql.getStream(info.getEndpoints().get(0).getTicket(), ALICE)) {
        while (stream.next()) {}
      }
    }
    assertEquals(Integer.valueOf(ImpalaFlightSqlProducer.FIRST_FETCH_ROWS),
        hs2_.fetchSizes.get(0));
  }

  /** Every statement is sent with fetch_rows_timeout_ms of at most 10 s. */
  @Test
  public void testFetchTimeoutIsSent() throws Exception {
    rows(sql_.execute("select user(), effective_user()", ALICE), ALICE, null);
    assertEquals("10000", hs2_.fetchTimeouts.get(0));
  }

  /**
   * After an idle period HS2 may have expired all pooled sessions of a user: the retry
   * runs on a new session, not on the next expired one.
   */
  @Test
  public void testAllExpiredIdleSessionsAreReplaced() throws Exception {
    // three idle sessions: three prepared queries hold one each, then give them back
    List<FlightSqlClient.PreparedStatement> held = new ArrayList<>();
    for (int i = 0; i < 3; i++) {
      held.add(sql_.prepare("select user(), effective_user()", ALICE));
    }
    for (FlightSqlClient.PreparedStatement p : held) p.close(ALICE);
    assertEquals(3, hs2_.opened.size());
    hs2_.expireSessions();
    assertEquals(Collections.singletonList("impala/host@REALM:alice"),
        rows(sql_.execute("select user(), effective_user()", ALICE), ALICE, null));
    assertEquals(4, hs2_.opened.size());
  }

  @Test
  public void testUnfetchedStatementsExpire() throws Exception {
    try (LoopbackSessions sessions =
             LoopbackSessions.create(new LoopbackConfig(loopbackConf()));
         QueryRegistry registry = new QueryRegistry(sessions, 1000, 0)) {
      LoopbackSession s = sessions.borrow("alice");
      registry.register("alice", s, s.execute("select 1"), null);
      assertEquals(0, registry.expire(System.currentTimeMillis()));
      assertEquals(1, registry.expire(System.currentTimeMillis() + 2000));
      assertEquals(0, registry.size());
      assertEquals(1, hs2_.cancelledOperations.get());
      assertEquals(1, hs2_.closedOperations.get());
      assertEquals(1, sessions.idleSessions("alice"));
    }
  }

  /**
   * At a session limit, only statements not fetched for the reclaim time are given up,
   * oldest first, and only the user's own unless the total limit was hit.
   */
  @Test
  public void testDiscardOldestUnfetched() throws Exception {
    try (LoopbackSessions sessions =
             LoopbackSessions.create(new LoopbackConfig(loopbackConf()));
         QueryRegistry registry = new QueryRegistry(sessions, 600_000, 30_000)) {
      LoopbackSession a = sessions.borrow("alice");
      String old = registry.register("alice", a, a.execute("select 1"), null);
      LoopbackSession b = sessions.borrow("bob");
      String bobs = registry.register("bob", b, b.execute("select 1"), null);
      long now = System.currentTimeMillis();
      // too recent to give up
      assertFalse(registry.discardOldest("alice", now));
      assertFalse(registry.discardOldest(null, now));
      // nothing of carol's to give up
      assertFalse(registry.discardOldest("carol", now + 60_000));
      assertTrue(registry.discardOldest("alice", now + 60_000));
      assertNull(registry.take(old, "alice"));
      assertEquals(1, hs2_.cancelledOperations.get());
      assertEquals(1, sessions.idleSessions("alice"));
      // at the total limit anyone's
      assertTrue(registry.discardOldest(null, now + 60_000));
      assertNull(registry.take(bobs, "bob"));
      assertEquals(1, sessions.idleSessions("bob"));
      assertFalse(registry.discardOldest(null, now + 60_000));
    }
  }

  /**
   * A user whose sessions are all held by statements nobody fetches is not locked out:
   * the oldest is given up for the next call (DBeaver, clients failing before DoGet).
   */
  @Test
  public void testUnfetchedStatementsDoNotLockOutTheUser() throws Exception {
    FlightSqlConfig conf = new FlightSqlConfig();
    conf.bindHost = "127.0.0.1";
    conf.port = 0;
    conf.authMethods = "none";
    conf.loopbackHost = "127.0.0.1";
    conf.loopbackPort = hs2_.port;
    conf.loopbackSsl = false;
    conf.loopbackDoAs = true;
    conf.loopbackMaxSessionsPerUser = 2;
    conf.ticketReclaimMs = 0;
    try (ImpalaFlightSqlServer server = ImpalaFlightSqlServer.start(conf);
         FlightSqlClient sql = ImpalaFlightSqlServerTest.clientFor(allocator_, server)) {
      FlightInfo first = sql.execute("select id, name from t", ALICE);
      FlightInfo second = sql.execute("select id, name from t", ALICE);
      // both sessions held: the first statement is given up for the third
      FlightInfo third = sql.execute("select id, name from t", ALICE);
      assertEquals(1, hs2_.cancelledOperations.get());
      assertCode(FlightStatusCode.NOT_FOUND, "Unknown, expired or already fetched",
          () -> {
            try (FlightStream stream =
                     sql.getStream(first.getEndpoints().get(0).getTicket(), ALICE)) {
              stream.next();
            } catch (Exception e) {
              throw e instanceof RuntimeException ? (RuntimeException) e
                                                  : new RuntimeException(e);
            }
          });
      for (FlightInfo info : new FlightInfo[] {second, third}) {
        try (FlightStream stream =
                 sql.getStream(info.getEndpoints().get(0).getTicket(), ALICE)) {
          while (stream.next()) {}
        }
      }
    }
  }

  /**
   * CancelFlightInfo while the DoGet streams the statement: the stream stops with
   * CANCELLED and the query is cancelled; another user cannot cancel it.
   */
  @Test
  public void testCancelFlightInfoStopsAStreamingQuery() throws Exception {
    FakeHs2.Script slow = hs2_.on("select slow").schema(column("x", TTypeId.STRING_TYPE))
        .page(strings("never"));
    slow.stillExecutingFetches = Integer.MAX_VALUE;
    slow.fetchDelayMs = 20;
    FlightInfo info = sql_.execute("select slow", ALICE);
    FlightStream stream = sql_.getStream(info.getEndpoints().get(0).getTicket(), ALICE);
    try {
      // the DoGet is fetching
      waitFor(() -> hs2_.fetchSizes.size() > 1);
      assertEquals(CancelStatus.NOT_CANCELLABLE,
          sql_.cancelFlightInfo(new CancelFlightInfoRequest(info), BOB).getStatus());
      assertEquals(CancelStatus.CANCELLING,
          sql_.cancelFlightInfo(new CancelFlightInfoRequest(info), ALICE).getStatus());
      assertCode(FlightStatusCode.CANCELLED, null, () -> {
        while (stream.next()) {}
      });
    } finally {
      closeQuietly(stream);
    }
    waitFor(() -> hs2_.cancelledOperations.get() == 1);
    waitFor(() -> hs2_.closedOperations.get() == 1);
    // finished: nothing left to cancel
    assertEquals(CancelStatus.NOT_CANCELLABLE,
        sql_.cancelFlightInfo(new CancelFlightInfoRequest(info), ALICE).getStatus());
  }

  /**
   * PollFlightInfo is final at once: the statement runs once, the answer has no
   * descriptor to poll again and progress 1.0, and its ticket returns the rows.
   */
  @Test
  public void testPollFlightInfoIsCompleteAtOnce() throws Exception {
    try (org.apache.arrow.flight.FlightClient client =
             org.apache.arrow.flight.FlightClient.builder(allocator_,
                 org.apache.arrow.flight.Location.forGrpcInsecure(
                     "127.0.0.1", server_.getPort())).build()) {
      byte[] command = org.apache.impala.shaded.flight.com.google.protobuf.Any.pack(
          org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementQuery.newBuilder()
              .setQuery("select user(), effective_user()").build()).toByteArray();
      org.apache.arrow.flight.PollInfo poll = client.pollInfo(
          org.apache.arrow.flight.FlightDescriptor.command(command), ALICE);
      assertFalse(poll.getFlightDescriptor().isPresent());
      assertEquals(Double.valueOf(1.0), poll.getProgress().orElse(null));
      assertEquals(1, hs2_.statements.size());
      List<String> rows = rows(poll.getFlightInfo(), ALICE, null);
      assertEquals(Collections.singletonList("impala/host@REALM:alice"), rows);
      assertEquals(1, hs2_.statements.size());
    }
  }

  /** SqlInfo ids without a value are left out (they made SqlInfoBuilder fail). */
  @Test
  public void testUnknownSqlInfoIdsAreLeftOut() throws Exception {
    int unknown = 999_999;
    assertEquals(1, sqlInfoRows(new int[] {
        org.apache.arrow.flight.sql.impl.FlightSql.SqlInfo.FLIGHT_SQL_SERVER_NAME_VALUE,
        unknown}));
    assertEquals(0, sqlInfoRows(new int[] {unknown}));
    // all ids: none fails
    assertTrue(sqlInfoRows(new int[0]) > 10);
  }

  /**
   * What ODBC tools check: without these the Arrow Flight SQL ODBC driver reports "not
   * supported" (Microsoft Query: "doesn't support table name correlation").
   */
  @Test
  public void testSqlInfoForOdbcTools() throws Exception {
    org.apache.arrow.flight.sql.impl.FlightSql.SqlInfo[] infos = {
        org.apache.arrow.flight.sql.impl.FlightSql.SqlInfo
            .SQL_SUPPORTS_TABLE_CORRELATION_NAMES,
        org.apache.arrow.flight.sql.impl.FlightSql.SqlInfo
            .SQL_SUPPORTS_DIFFERENT_TABLE_CORRELATION_NAMES,
        org.apache.arrow.flight.sql.impl.FlightSql.SqlInfo.SQL_OUTER_JOINS_SUPPORT_LEVEL,
        org.apache.arrow.flight.sql.impl.FlightSql.SqlInfo.SQL_SUPPORTED_GROUP_BY,
        org.apache.arrow.flight.sql.impl.FlightSql.SqlInfo.SQL_SUPPORTED_SUBQUERIES,
        org.apache.arrow.flight.sql.impl.FlightSql.SqlInfo.SQL_SUPPORTED_UNIONS,
        org.apache.arrow.flight.sql.impl.FlightSql.SqlInfo
            .SQL_SUPPORTS_ORDER_BY_UNRELATED,
        org.apache.arrow.flight.sql.impl.FlightSql.SqlInfo.SQL_DB_SCHEMA_NAME_LENGTH};
    int[] ids = new int[infos.length];
    for (int i = 0; i < infos.length; i++) ids[i] = infos[i].getNumber();
    java.util.Map<Integer, Object> values = new java.util.HashMap<>();
    FlightInfo info = sql_.getSqlInfo(ids, ALICE);
    try (FlightStream stream =
             sql_.getStream(info.getEndpoints().get(0).getTicket(), ALICE)) {
      while (stream.next()) {
        for (int r = 0; r < stream.getRoot().getRowCount(); r++) {
          values.put(((Number) stream.getRoot().getVector(0).getObject(r)).intValue(),
              stream.getRoot().getVector(1).getObject(r));
        }
      }
    }
    assertEquals(Boolean.TRUE, values.get(ids[0]));
    assertEquals(Boolean.FALSE, values.get(ids[1]));
    // bitmasks of the enum values: full outer joins (2), group by unrelated (0),
    // subqueries in comparisons, EXISTS, IN (0, 1, 2), UNION and UNION ALL (0, 1)
    assertEquals(1 << 2, values.get(ids[2]));
    assertEquals(1, values.get(ids[3]));
    assertEquals(0b111, values.get(ids[4]));
    assertEquals(0b11, values.get(ids[5]));
    assertEquals(Boolean.TRUE, values.get(ids[6]));
    // 0 would mean "no schemas" to ODBC 2 tools: they would leave the database out
    assertEquals(128L, values.get(ids[7]));
  }

  private int sqlInfoRows(int[] ids) throws Exception {
    FlightInfo info = sql_.getSqlInfo(ids, ALICE);
    int rows = 0;
    try (FlightStream stream =
             sql_.getStream(info.getEndpoints().get(0).getTicket(), ALICE)) {
      while (stream.next()) rows += stream.getRoot().getRowCount();
    }
    return rows;
  }

  /** Metadata comes in batches as it is fetched, not as one batch of everything. */
  @Test
  public void testMetadataIsStreamedInBatches() throws Exception {
    FakeHs2.Script types = hs2_.onMetadata("GetTableTypes")
        .schema(column("TABLE_TYPE", TTypeId.STRING_TYPE));
    int pages = 3;
    int perPage = 1000;
    for (int p = 0; p < pages; p++) {
      String[] values = new String[perPage];
      for (int i = 0; i < perPage; i++) values[i] = "type" + (p * perPage + i);
      types.page(strings(values));
    }
    FlightInfo info = sql_.getTableTypes(ALICE);
    List<Integer> batches = new ArrayList<>();
    try (FlightStream stream =
             sql_.getStream(info.getEndpoints().get(0).getTicket(), ALICE)) {
      while (stream.next()) batches.add(stream.getRoot().getRowCount());
    }
    int batch = ImpalaFlightSqlProducer.METADATA_BATCH_ROWS;
    assertEquals(Arrays.asList(batch, batch, pages * perPage - 2 * batch), batches);
  }

  /** Client session states are bounded like the bearer tokens. */
  @Test
  public void testClientStatesAreBounded() {
    ClientStates states = new ClientStates(3600, 2);
    for (int i = 0; i < 10; i++) states.get("token-" + i).setDatabase("db" + i);
    assertTrue(String.valueOf(states.size()), states.size() <= 2);
  }

  private FlightSqlConfig loopbackConf() {
    FlightSqlConfig conf = new FlightSqlConfig();
    conf.loopbackHost = "127.0.0.1";
    conf.loopbackPort = hs2_.port;
    conf.loopbackSsl = false;
    conf.loopbackDoAs = true;
    return conf;
  }
}
