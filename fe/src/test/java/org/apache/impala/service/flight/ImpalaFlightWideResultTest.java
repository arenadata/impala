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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;

import org.apache.arrow.flight.CallOptions;
import org.apache.arrow.flight.CancelFlightInfoRequest;
import org.apache.arrow.flight.CancelStatus;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.hive.service.rpc.thrift.TTypeId;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * Results of rows of 1 MiB each, more than gRPC's outbound readiness threshold: DoGet
 * must deliver all of them, never wait for the client until the client wait expires
 * (a reported hang from ~13-15 MiB on: no TLS, no authentication).
 */
public class ImpalaFlightWideResultTest {
  private static final int MIB = 1 << 20;
  /** Client wait of the endpoint: a hang shows as TIMED_OUT after it. */
  private static final long CLIENT_WAIT_MS = 20_000;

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
    conf.clientWaitMs = CLIENT_WAIT_MS;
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

  /** A statement of 'rows' rows of 1 MiB; returns its FlightInfo. */
  private FlightInfo start(int rows, String name) {
    String[] values = new String[rows];
    char[] mib = new char[MIB];
    Arrays.fill(mib, 'y');
    Arrays.fill(values, new String(mib));
    String sql = "select repeat('y', 1048576) from " + name;
    hs2_.on(sql).schema(column("s", TTypeId.STRING_TYPE)).page(strings(values));
    return sql_.execute(sql);
  }

  /** Runs 'rows' rows of 1 MiB; returns the characters read. */
  private long read(int rows, long pauseMs) throws Exception {
    FlightInfo info = start(rows, "t" + rows + "_" + pauseMs);
    long chars = 0;
    int n = 0;
    // well past the client wait: a hang fails as TIMED_OUT from the server first
    try (FlightStream stream = sql_.getStream(info.getEndpoints().get(0).getTicket(),
             CallOptions.timeout(3 * CLIENT_WAIT_MS, TimeUnit.MILLISECONDS))) {
      while (stream.next()) {
        for (int r = 0; r < stream.getRoot().getRowCount(); r++) {
          chars += stream.getRoot().getVector(0).getObject(r).toString().length();
          n++;
        }
        if (pauseMs > 0) Thread.sleep(pauseMs);
      }
    }
    assertEquals(rows, n);
    return chars;
  }

  @Test
  public void testWideRows() throws Exception {
    for (int rows : new int[] {12, 15, 20, 40, 60}) {
      long t0 = System.currentTimeMillis();
      assertEquals((long) rows * MIB, read(rows, 0));
      System.out.println("wide rows " + rows + " x 1 MiB: "
          + (System.currentTimeMillis() - t0) + " ms");
    }
  }

  /** A client that reads slowly: the server must wait for it, not give up. */
  @Test
  public void testWideRowsSlowReader() throws Exception {
    for (int rows : new int[] {15, 40}) {
      long t0 = System.currentTimeMillis();
      assertEquals((long) rows * MIB, read(rows, 500));
      System.out.println("wide rows " + rows + " x 1 MiB, slow reader: "
          + (System.currentTimeMillis() - t0) + " ms");
    }
  }

  /**
   * A client that stops reading and then cancels the stream: the server is waiting for
   * it, and must see the cancel at once and cancel the query (not when the client wait
   * runs out, with the query running on in Impala until then).
   */
  @Test
  public void testCancelWhileTheServerWaits() throws Exception {
    FlightInfo info = start(60, "cancelled");
    FlightStream stream = sql_.getStream(info.getEndpoints().get(0).getTicket());
    try {
      cancelWhileTheServerWaits(stream);
    } finally {
      try {
        stream.close();
      } catch (Exception e) {
        // cancelled
      }
    }
  }

  private void cancelWhileTheServerWaits(FlightStream stream) throws Exception {
    assertTrue(stream.next());
    // the client stops reading: the server fills gRPC's buffer and waits
    Thread.sleep(2000);
    assertEquals(0, hs2_.cancelledOperations.get());
    long t0 = System.currentTimeMillis();
    stream.cancel("client cancel", null);
    while (hs2_.cancelledOperations.get() == 0
        && System.currentTimeMillis() - t0 < CLIENT_WAIT_MS * 2) {
      Thread.sleep(20);
    }
    long ms = System.currentTimeMillis() - t0;
    System.out.println("cancel reached HS2 after " + ms + " ms");
    assertEquals(1, hs2_.cancelledOperations.get());
    assertTrue("cancel reached HS2 only after " + ms + " ms", ms < 2000);
  }

  /**
   * CancelFlightInfo (a separate call; the client keeps the stream open) while the server
   * waits for a client that stopped reading: the server must see it at once, not when
   * the client reads again or the client wait runs out.
   */
  @Test
  public void testCancelFlightInfoWhileTheServerWaits() throws Exception {
    FlightInfo info = start(60, "cancel_flight_info");
    FlightStream stream = sql_.getStream(info.getEndpoints().get(0).getTicket());
    try {
      assertTrue(stream.next());
      // the client stops reading: the server fills gRPC's buffer and waits
      Thread.sleep(2000);
      assertEquals(0, hs2_.cancelledOperations.get());
      long t0 = System.currentTimeMillis();
      assertEquals(CancelStatus.CANCELLING,
          sql_.cancelFlightInfo(new CancelFlightInfoRequest(info)).getStatus());
      while (hs2_.cancelledOperations.get() == 0
          && System.currentTimeMillis() - t0 < CLIENT_WAIT_MS * 2) {
        Thread.sleep(20);
      }
      long ms = System.currentTimeMillis() - t0;
      System.out.println("CancelFlightInfo reached HS2 after " + ms + " ms");
      assertEquals(1, hs2_.cancelledOperations.get());
      assertTrue("CancelFlightInfo reached HS2 only after " + ms + " ms", ms < 2000);
      // the rest of the stream: what was buffered, then CANCELLED
      try {
        while (stream.next()) {}
        fail("the stream completed after CancelFlightInfo");
      } catch (FlightRuntimeException e) {
        assertEquals(e.getMessage(), FlightStatusCode.CANCELLED, e.status().code());
      }
    } finally {
      try {
        stream.close();
      } catch (Exception e) {
        // cancelled
      }
    }
  }
}
