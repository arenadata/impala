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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import org.apache.hive.service.rpc.thrift.TOpenSessionReq;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** HS2 loopback sessions against a fake HS2 ({@link FakeHs2}, plain socket, no SASL). */
public class LoopbackSessionsTest {

  private FakeHs2 hs2_;

  @Before
  public void setUp() throws Exception { hs2_ = new FakeHs2(); }

  @After
  public void tearDown() { hs2_.close(); }

  private FlightSqlConfig conf(String impersonation) {
    FlightSqlConfig conf = new FlightSqlConfig();
    conf.loopbackHost = "127.0.0.1";
    conf.loopbackPort = hs2_.port;
    conf.loopbackSsl = false;
    conf.loopbackDoAs = "doas".equals(impersonation);
    conf.loopbackMaxSessionsPerUser = 2;
    return conf;
  }

  private LoopbackSessions sessions(String impersonation) throws Exception {
    return LoopbackSessions.create(
        new LoopbackConfig(conf(impersonation)));
  }

  @Test
  public void testDoAsUserIsSentAtOpenSession() throws Exception {
    try (LoopbackSessions sessions = sessions("doas")) {
      LoopbackSession s = sessions.borrow("alice");
      s.closeOperation(s.execute("select user(), effective_user()"));
      sessions.release(s);
      TOpenSessionReq req = hs2_.opened.get(0);
      assertEquals("alice", req.getConfiguration().get(LoopbackSession.DOAS_KEY));
      assertFalse(req.isSetUsername());
      assertEquals("select user(), effective_user()", hs2_.statements.get(0));
    }
  }

  @Test
  public void testUsernameModeWithoutKerberos() throws Exception {
    // the default without a principal
    FlightSqlConfig conf = conf("doas");
    conf.loopbackDoAs = null;
    LoopbackConfig config = new LoopbackConfig(conf);
    assertFalse(config.doAs);
    try (LoopbackSessions sessions = LoopbackSessions.create(config)) {
      LoopbackSession s = sessions.borrow("bob");
      sessions.release(s);
      TOpenSessionReq req = hs2_.opened.get(0);
      assertEquals("bob", req.getUsername());
      assertNull(req.getConfiguration().get(LoopbackSession.DOAS_KEY));
    }
  }

  /**
   * At the total limit an idle session of another user makes room; with none idle the
   * call is refused.
   */
  @Test
  public void testTotalLimit() throws Exception {
    FlightSqlConfig conf = conf("doas");
    conf.loopbackMaxSessions = 2;
    try (LoopbackSessions sessions = LoopbackSessions.create(new LoopbackConfig(conf))) {
      LoopbackSession a = sessions.borrow("alice");
      LoopbackSession b = sessions.borrow("bob");
      try {
        sessions.borrow("carol");
        fail("over the total limit");
      } catch (LoopbackSessions.TooManySessionsException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("limit 2 HS2 sessions"));
      }
      sessions.release(a);
      // alice's idle session is closed for carol
      LoopbackSession c = sessions.borrow("carol");
      assertEquals(2, sessions.totalSessions());
      assertEquals(0, sessions.openSessions("alice"));
      assertEquals(1, hs2_.closedSessions.get());
      sessions.release(b);
      sessions.release(c);
    }
  }

  /** Loopback sessions carry their own HS2 idle timeout, above the pool's. */
  @Test
  public void testSessionIdleTimeoutOutlivesThePool() throws Exception {
    try (LoopbackSessions sessions = sessions("doas")) {
      sessions.release(sessions.borrow("alice"));
      assertEquals(String.valueOf(300 + 60), hs2_.opened.get(0).getConfiguration()
          .get(LoopbackSession.IDLE_SESSION_TIMEOUT));
    }
  }

  /** Every statement fetches with at most 10 s per call, whatever the client set. */
  @Test
  public void testFetchTimeoutIsCapped() {
    java.util.Map<String, String> none = java.util.Collections.emptyMap();
    assertEquals("10000", LoopbackSession.withFetchTimeout(none)
        .get(LoopbackSession.FETCH_ROWS_TIMEOUT));
    for (String v : new String[] {"0", "-1", "600000"}) {
      assertEquals("10000", LoopbackSession.withFetchTimeout(java.util.Collections
          .singletonMap(LoopbackSession.FETCH_ROWS_TIMEOUT, v))
          .get(LoopbackSession.FETCH_ROWS_TIMEOUT));
    }
    assertEquals("5000", LoopbackSession.withFetchTimeout(java.util.Collections
        .singletonMap(LoopbackSession.FETCH_ROWS_TIMEOUT, "5000"))
        .get(LoopbackSession.FETCH_ROWS_TIMEOUT));
  }

  @Test
  public void testSessionsAreReusedPerUser() throws Exception {
    try (LoopbackSessions sessions = sessions("doas")) {
      LoopbackSession a1 = sessions.borrow("alice");
      sessions.release(a1);
      LoopbackSession a2 = sessions.borrow("alice");
      assertTrue("idle session reused", a1 == a2);
      LoopbackSession b = sessions.borrow("bob");
      assertTrue(a2 != b);
      sessions.release(a2);
      sessions.release(b);
      assertEquals(2, hs2_.opened.size());
      assertEquals(1, sessions.openSessions("alice"));
      assertEquals(1, sessions.idleSessions("bob"));
    }
    // close() closes the idle sessions
    assertEquals(2, hs2_.closedSessions.get());
  }

  @Test
  public void testLimitPerUser() throws Exception {
    try (LoopbackSessions sessions = sessions("doas")) {
      LoopbackSession s1 = sessions.borrow("alice");
      LoopbackSession s2 = sessions.borrow("alice");
      try {
        sessions.borrow("alice");
        fail("third concurrent session should be refused");
      } catch (LoopbackSessions.TooManySessionsException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("limit 2"));
      }
      // other users are not affected
      sessions.release(sessions.borrow("bob"));
      sessions.release(s1);
      sessions.release(sessions.borrow("alice"));
      sessions.release(s2);
      assertEquals(2, sessions.openSessions("alice"));
    }
  }

  @Test
  public void testIdleSessionsAreClosed() throws Exception {
    try (LoopbackSessions sessions = sessions("doas")) {
      sessions.release(sessions.borrow("alice"));
      assertEquals(0, sessions.reapIdle(System.currentTimeMillis()));
      assertEquals(1, sessions.reapIdle(System.currentTimeMillis() + 600_000));
      assertEquals(0, sessions.openSessions("alice"));
      assertEquals(1, hs2_.closedSessions.get());
    }
  }

  @Test
  public void testOpenSessionErrorIsReported() throws Exception {
    hs2_.openError = "User 'impala' is not authorized to delegate to 'carol'.";
    try (LoopbackSessions sessions = sessions("doas")) {
      try {
        sessions.borrow("carol");
        fail("OpenSession error should be raised");
      } catch (LoopbackException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("not authorized to delegate"));
        assertFalse(e.isBroken());
      }
      assertEquals(0, sessions.openSessions("carol"));
    }
  }

  /**
   * A session given back twice is pooled once: otherwise two later borrows would get the
   * same HS2 session, and a broken one would be counted off twice.
   */
  @Test
  public void testReleaseTwiceIsIgnored() throws Exception {
    try (LoopbackSessions sessions = sessions("doas")) {
      LoopbackSession s = sessions.borrow("alice");
      sessions.release(s);
      sessions.release(s);
      assertEquals(1, sessions.idleSessions("alice"));
      assertEquals(1, sessions.openSessions("alice"));
      LoopbackSession a = sessions.borrow("alice");
      LoopbackSession b = sessions.borrow("alice");
      assertTrue("one HS2 session for two callers", a != b);
      // borrowed again: it can be given back again
      sessions.release(a);
      sessions.release(b);
      assertEquals(2, sessions.idleSessions("alice"));

      LoopbackSession broken = sessions.borrow("alice");
      try {
        broken.execute("break");
        fail("call on a dead connection should fail");
      } catch (LoopbackException e) {
        assertTrue(e.isBroken());
      }
      sessions.release(broken);
      sessions.release(broken);
      assertEquals(1, sessions.openSessions("alice"));
      assertEquals(1, sessions.idleSessions("alice"));
    }
  }

  /**
   * Closing a finished statement fails (LoopbackException, or a RuntimeException): the
   * row count is unknown (-1), nothing escapes (so onSession does not release the
   * session again) and the session is pooled once.
   */
  @Test
  public void testCloseFinishedFailureReleasesOnce() throws Exception {
    try (LoopbackSessions sessions = sessions("doas")) {
      LoopbackSession s = sessions.borrow("alice");
      assertEquals(-1, ImpalaFlightSqlProducer.closeFinished(sessions, s, () -> {
        throw new IllegalStateException("close failed");
      }));
      assertEquals(1, sessions.idleSessions("alice"));
      assertEquals(1, sessions.openSessions("alice"));

      s = sessions.borrow("alice");
      assertEquals(-1, ImpalaFlightSqlProducer.closeFinished(sessions, s, () -> {
        throw new LoopbackException("Client session expired");
      }));
      assertEquals(1, sessions.idleSessions("alice"));
      assertEquals(1, sessions.openSessions("alice"));

      s = sessions.borrow("alice");
      assertEquals(7, ImpalaFlightSqlProducer.closeFinished(sessions, s, () -> 7));
      assertEquals(1, sessions.idleSessions("alice"));
      // two borrows get two sessions: none was pooled twice
      LoopbackSession a = sessions.borrow("alice");
      LoopbackSession b = sessions.borrow("alice");
      assertTrue(a != b);
      sessions.release(a);
      sessions.release(b);
    }
  }

  @Test
  public void testBrokenSessionIsDiscarded() throws Exception {
    try (LoopbackSessions sessions = sessions("doas")) {
      LoopbackSession s = sessions.borrow("alice");
      try {
        s.execute("break");
        fail("call on a dead connection should fail");
      } catch (LoopbackException e) {
        assertTrue(e.isBroken());
      }
      sessions.release(s);
      assertEquals(0, sessions.openSessions("alice"));
      assertEquals(0, sessions.idleSessions("alice"));
    }
  }
}
