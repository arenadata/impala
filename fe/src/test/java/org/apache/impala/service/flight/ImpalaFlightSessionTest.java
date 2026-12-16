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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightCallHeaders;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.HeaderCallOption;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.auth2.ClientBearerHeaderHandler;
import org.apache.arrow.flight.auth2.ClientIncomingAuthHeaderMiddleware;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Session state (USE, SET, UNSET) per Flight SQL client, against a fake HS2. Each client
 * logs in once and sends its bearer token, as the JDBC driver and ADBC do. One loopback
 * session per user, so the clients of a user share it: their states must not mix.
 */
public class ImpalaFlightSessionTest {
  private FakeHs2 hs2_;
  private ImpalaFlightSqlServer server_;
  private BufferAllocator allocator_;
  private final List<AutoCloseable> clients_ = new ArrayList<>();

  /** A client logged in as one user, sending its bearer token with every call. */
  private final class Client {
    final FlightSqlClient sql;
    final CallOption bearer;

    Client(String user) {
      ClientIncomingAuthHeaderMiddleware.Factory tokens =
          new ClientIncomingAuthHeaderMiddleware.Factory(new ClientBearerHeaderHandler());
      FlightClient client = FlightClient.builder(allocator_,
          Location.forGrpcInsecure("127.0.0.1", server_.getPort()))
          .intercept(tokens).build();
      FlightCallHeaders headers = new FlightCallHeaders();
      headers.insert(ImpalaFlightAuthenticator.USER_HEADER, user);
      client.handshake(new HeaderCallOption(headers));
      bearer = tokens.getCredentialCallOption();
      assertTrue("no bearer token after the login", bearer != null);
      sql = new FlightSqlClient(client);
      clients_.add(sql);
    }

    /** Runs a query, reads its rows; returns the statement and options HS2 got. */
    String query(String q) throws Exception {
      FlightInfo info = sql.execute(q, bearer);
      try (FlightStream stream =
               sql.getStream(info.getEndpoints().get(0).getTicket(), bearer)) {
        while (stream.next()) {
          // drain
        }
      }
      return lastStatement();
    }

    long update(String q) { return sql.executeUpdate(q, bearer); }
  }

  @Before
  public void setUp() throws Exception {
    hs2_ = new FakeHs2();
    FlightSqlConfig conf = new FlightSqlConfig();
    conf.bindHost = "127.0.0.1";
    conf.port = 0;
    conf.authMethods = "none";
    conf.loopbackHost = "127.0.0.1";
    conf.loopbackPort = hs2_.port;
    conf.loopbackSsl = false;
    conf.loopbackDoAs = true;
    // the clients of a user share one HS2 session
    conf.loopbackMaxSessionsPerUser = 1;
    server_ = ImpalaFlightSqlServer.start(conf);
    allocator_ = new RootAllocator();
  }

  @After
  public void tearDown() throws Exception {
    for (AutoCloseable c : clients_) c.close();
    allocator_.close();
    server_.close();
    hs2_.close();
  }

  /** The last statement HS2 ran with its options, e.g. "select 1 {mem_limit=1g}". */
  private String lastStatement() {
    int last = hs2_.statements.size() - 1;
    return hs2_.statements.get(last) + " " + hs2_.overlays.get(last);
  }

  /** The statements HS2 ran from index 'from' on. */
  private List<String> statementsFrom(int from) {
    return new ArrayList<>(hs2_.statements.subList(from, hs2_.statements.size()));
  }

  private static void assertCode(FlightStatusCode code, String messagePart,
      Runnable call) {
    try {
      call.run();
      fail("expected " + code);
    } catch (FlightRuntimeException e) {
      assertEquals(e.getMessage(), code, e.status().code());
      assertTrue(e.getMessage(), e.getMessage().contains(messagePart));
    }
  }

  /** Two connections of one user on one HS2 session: each keeps its own state. */
  @Test
  public void testStateIsPerClient() throws Exception {
    Client a = new Client("alice");
    Client b = new Client("alice");
    a.update("use db2");
    a.update("set mem_limit=1g");
    // USE ran on the session (Impala checks the database), SET was checked with SET
    assertEquals(Arrays.asList("use `db2`", "set"), statementsFrom(0));
    assertEquals(Collections.singletonMap("mem_limit", "1g"), hs2_.overlays.get(1));

    int n = hs2_.statements.size();
    assertEquals("select 1 from t {mem_limit=1g}", a.query("select 1 from t"));
    // the session is already in db2: no USE
    assertEquals(n + 1, hs2_.statements.size());

    // b: back to default, without a's options
    n = hs2_.statements.size();
    assertEquals("select 2 {}", b.query("select 2"));
    assertEquals(Arrays.asList("use `default`", "select 2"), statementsFrom(n));

    // a again: its database is restored on the shared session
    n = hs2_.statements.size();
    assertEquals("select 3 {mem_limit=1g}", a.query("select 3"));
    assertEquals(Arrays.asList("use `db2`", "select 3"), statementsFrom(n));
    assertEquals(1, hs2_.opened.size());
  }

  @Test
  public void testUnsetAndReset() throws Exception {
    Client a = new Client("alice");
    a.update("set mem_limit=1g");
    a.update("set num_nodes=1");
    a.update("unset mem_limit");
    assertEquals("select 1 {num_nodes=1}", a.query("select 1"));
    a.update("set num_nodes=''");
    assertEquals("select 1 {}", a.query("select 1"));
    a.update("set mem_limit=1g");
    a.update("unset all");
    assertEquals("select 1 {}", a.query("select 1"));
  }

  /** Rejected USE / SET leave the state as it was. */
  @Test
  public void testRejectedChangesKeepTheState() throws Exception {
    hs2_.on("use `missing`").executeError =
        "AnalysisException: Database does not exist: missing";
    hs2_.invalidOption = "bad_option";
    Client a = new Client("alice");
    a.update("set mem_limit=1g");
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "Database does not exist",
        () -> a.update("use missing"));
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "Invalid query option: bad_option",
        () -> a.update("set bad_option=1"));
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "Cannot read this USE",
        () -> a.update("use a b"));
    int n = hs2_.statements.size();
    assertEquals("select 1 {mem_limit=1g}", a.query("select 1"));
    assertEquals(n + 1, hs2_.statements.size());
  }

  /** SET alone lists the options: it runs on HS2 with the client's options. */
  @Test
  public void testSetListsOptions() throws Exception {
    Client a = new Client("alice");
    a.update("set mem_limit=1g");
    assertEquals("set {mem_limit=1g}", a.query("set"));
  }

  /**
   * DBeaver runs everything as prepared statements: USE / SET run when executed (not
   * when prepared).
   */
  @Test
  public void testPreparedSessionStatements() throws Exception {
    Client a = new Client("alice");
    FlightSqlClient.PreparedStatement use = a.sql.prepare("use db2", a.bearer);
    assertTrue("nothing runs at prepare", hs2_.statements.isEmpty());
    assertEquals(0, use.executeUpdate(a.bearer));
    use.close(a.bearer);
    FlightSqlClient.PreparedStatement set = a.sql.prepare("set mem_limit=1g", a.bearer);
    set.executeUpdate(a.bearer);
    set.close(a.bearer);
    assertEquals(Arrays.asList("use `db2`", "set"), statementsFrom(0));
    assertEquals("select 1 {mem_limit=1g}", a.query("select 1"));
  }

  /**
   * A prepared procedure batch ran at prepare time: a USE / SET before its execution
   * does not run it again (a prepared query is), the execution gets the prepare-time run.
   */
  @Test
  public void testPreparedProcedureNotRunAgainAfterUse() throws Exception {
    // the kept procedure result holds one session, USE / SET need another
    server_.close();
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
    String call = "LPSQL CALL p()";
    Client a = new Client("alice");
    FlightSqlClient.PreparedStatement ps = a.sql.prepare(call, a.bearer);
    a.update("use db2");
    a.update("set mem_limit=1g");
    drain(ps.execute(a.bearer), a.bearer, a.sql);
    assertEquals(1, hs2_.statements.stream().filter(call::equals).count());
    ps.close(a.bearer);
  }

  /** Each user has its own sessions and states. */
  @Test
  public void testStatesOfUsersAreSeparate() throws Exception {
    Client a = new Client("alice");
    Client b = new Client("bob");
    a.update("use db2");
    a.update("set mem_limit=1g");
    assertEquals("select 1 {}", b.query("select 1"));
    assertEquals(2, hs2_.opened.size());
    Map<String, String> bob = hs2_.opened.get(1).getConfiguration();
    assertEquals("bob", bob.get(LoopbackSession.DOAS_KEY));
  }

  private void drain(FlightInfo info, CallOption bearer, FlightSqlClient sql)
      throws Exception {
    try (FlightStream stream =
             sql.getStream(info.getEndpoints().get(0).getTicket(), bearer)) {
      while (stream.next()) {
        // drain
      }
    }
  }

  /**
   * A dropped current database: USE still switches away from it, and a client whose
   * database is gone gets one error and is back in default (not locked out).
   */
  @Test
  public void testDroppedDatabase() throws Exception {
    Client a = new Client("alice");
    Client b = new Client("alice");
    a.update("use db1");
    b.update("use db1");
    hs2_.on("use `db1`").executeError = "AnalysisException: Database does not exist: db1";
    int n = hs2_.statements.size();
    a.update("use db2");
    assertEquals(Collections.singletonList("use `db2`"), statementsFrom(n));
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "back in default",
        () -> b.update("select 1"));
    assertEquals("select 2 {}", b.query("select 2"));
    assertEquals("select 3 {}", a.query("select 3"));
  }

  /** A pooled session HS2 has expired is replaced; the statement runs on a new one. */
  @Test
  public void testExpiredSessionIsReplaced() throws Exception {
    Client a = new Client("alice");
    a.update("use db2");
    a.query("select 1");
    hs2_.expireSessions();
    int n = hs2_.statements.size();
    assertEquals("select 2 {}", a.query("select 2"));
    assertEquals(2, hs2_.opened.size());
    // the new session was brought to the client's database first
    assertEquals(Arrays.asList("use `db2`", "select 2"), statementsFrom(n));
    // the expired one was dropped from the pool: no third session for the next call
    a.query("select 3");
    assertEquals(2, hs2_.opened.size());
  }

  @Test
  public void testBacktickInDatabaseNameIsRejected() {
    Client a = new Client("alice");
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "Cannot read this USE",
        () -> a.update("use `a\\`b`"));
    assertTrue(hs2_.statements.isEmpty());
  }

  /** A USE that fails while running closes its operation and keeps the state. */
  @Test
  public void testFailedUseClosesItsOperation() throws Exception {
    hs2_.on("use `broken`").operationError = "boom";
    Client a = new Client("alice");
    int closed = hs2_.closedOperations.get();
    assertCode(FlightStatusCode.INVALID_ARGUMENT, "boom", () -> a.update("use broken"));
    assertEquals(closed + 1, hs2_.closedOperations.get());
    int n = hs2_.statements.size();
    assertEquals("select 1 {}", a.query("select 1"));
    assertEquals(n + 1, hs2_.statements.size());
  }

  @Test
  public void testSetValueIsKeptAsWritten() throws Exception {
    Client a = new Client("alice");
    a.update("set query_name=my report");
    assertEquals("select 1 {query_name=my report}", a.query("select 1"));
  }

  /** A prepared query's kept result is stale after USE / SET: it runs again. */
  @Test
  public void testPreparedQueryRunsAgainAfterAStateChange() throws Exception {
    Client a = new Client("alice");
    FlightSqlClient.PreparedStatement stale = a.sql.prepare("select 5", a.bearer);
    assertEquals(1, hs2_.statements.size());
    // a state change without HS2 (the one session holds the prepared result)
    a.update("unset all");
    drain(stale.execute(a.bearer), a.bearer, a.sql);
    assertEquals(Arrays.asList("select 5", "select 5"), statementsFrom(0));
    assertEquals(1, hs2_.cancelledOperations.get());
    stale.close(a.bearer);
    // no change since the prepare: the kept result is used
    FlightSqlClient.PreparedStatement fresh = a.sql.prepare("select 6", a.bearer);
    int n = hs2_.statements.size();
    drain(fresh.execute(a.bearer), a.bearer, a.sql);
    assertEquals(n, hs2_.statements.size());
    fresh.close(a.bearer);
  }

  /**
   * Other errors switching to the current database (catalog, authorization) fail the
   * call but keep the database: falling back to default would run unqualified names
   * against other tables.
   */
  @Test
  public void testOtherDatabaseErrorsKeepTheDatabase() throws Exception {
    Client a = new Client("alice");
    Client b = new Client("alice");
    a.update("use db1");
    b.query("select 1"); // the shared session is back in default
    FakeHs2.Script use = hs2_.on("use `db1`");
    use.executeError = "AuthorizationException: User 'alice' does not have privileges";
    assertCode(FlightStatusCode.UNAUTHORIZED, "does not have privileges",
        () -> a.update("select 2"));
    // the error goes away: a is still in db1
    use.executeError = null;
    int n = hs2_.statements.size();
    assertEquals("select 3 {}", a.query("select 3"));
    assertEquals(Arrays.asList("use `db1`", "select 3"), statementsFrom(n));
  }
}
