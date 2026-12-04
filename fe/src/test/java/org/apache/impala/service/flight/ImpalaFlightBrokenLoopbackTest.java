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
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;

import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.hive.service.rpc.thrift.TTypeId;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * A loopback connection that breaks while its statement is open (here: a fetch past the
 * socket timeout). Impala keeps a session whose connections are all gone, with its
 * queries in flight, for --disconnected_session_timeout (15 minutes): the endpoint must
 * close the session over a new connection, not just drop the broken one.
 */
public class ImpalaFlightBrokenLoopbackTest {
  private FakeHs2 hs2_;
  private ImpalaFlightSqlServer server_;
  private BufferAllocator allocator_;
  private FlightSqlClient sql_;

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
    conf.loopbackSocketTimeoutMs = 500;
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

  @Test
  public void testBrokenSessionIsClosedOverANewConnection() throws Exception {
    hs2_.on("select slow").schema(column("x", TTypeId.INT_TYPE)).page(ints(1))
        .fetchDelayMs = 1500;
    FlightInfo info = sql_.execute("select slow");
    try (FlightStream stream = sql_.getStream(info.getEndpoints().get(0).getTicket())) {
      while (stream.next()) {}
      fail("no error from a broken loopback connection");
    } catch (FlightRuntimeException e) {
      // the fetch timed out
    }
    long t0 = System.currentTimeMillis();
    while (hs2_.closedSessions.get() == 0 && System.currentTimeMillis() - t0 < 10_000) {
      Thread.sleep(20);
    }
    assertEquals("CloseSession over a new connection", 1, hs2_.closedSessions.get());
    // no call on the broken connection: its replies are out of step
    assertEquals(0, hs2_.closedOperations.get());
    // the next statement gets a new session
    hs2_.on("select 1").schema(column("x", TTypeId.INT_TYPE)).page(ints(1));
    try (FlightStream stream = sql_.getStream(
             sql_.execute("select 1").getEndpoints().get(0).getTicket())) {
      int rows = 0;
      while (stream.next()) rows += stream.getRoot().getRowCount();
      assertEquals(1, rows);
    }
    assertEquals(2, hs2_.opened.size());
  }
}
