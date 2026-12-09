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

import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;

import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.CancelFlightInfoRequest;
import org.apache.arrow.flight.CancelStatus;
import org.apache.arrow.flight.FlightCallHeaders;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.HeaderCallOption;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.grpc.CredentialCallOption;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.flight.sql.FlightSqlUtils;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionClosePreparedStatementRequest;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandPreparedStatementQuery;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.impala.shaded.flight.com.google.protobuf.Any;
import org.apache.impala.shaded.flight.com.google.protobuf.ByteString;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * What a client must not be able to do on an endpoint with LDAP: pick its user with the
 * x-user-name header, use or cancel another user's statements, or call anything with a
 * made-up bearer token.
 */
public class ImpalaFlightAuthNegativeTest {
  private static final String USER = "Test1Ldap";
  private static final String OTHER = "Test2Ldap";
  private static final String WHO = "select user(), effective_user()";

  private static FlightSqlTestServer server_;
  private static BufferAllocator allocator_;
  private static FlightClient client_;
  private static FlightSqlClient sql_;
  private static CredentialCallOption user_;
  private static CredentialCallOption other_;

  @BeforeClass
  public static void setUp() throws Exception {
    server_ = new FlightSqlTestServer();
    server_.start("ldap", false,
        Files.createTempDirectory("flight-auth-test").toFile());
    allocator_ = new RootAllocator();
    client_ = FlightClient.builder(allocator_,
        Location.forGrpcInsecure("127.0.0.1", server_.port())).build();
    sql_ = new FlightSqlClient(client_);
    user_ = client_.authenticateBasicToken(USER,
        FlightSqlTestServer.LDAP_USERS.get(USER)).get();
    other_ = client_.authenticateBasicToken(OTHER,
        FlightSqlTestServer.LDAP_USERS.get(OTHER)).get();
  }

  @AfterClass
  public static void tearDown() throws Exception {
    sql_.close();
    allocator_.close();
    server_.close();
  }

  private static CallOption header(String name, String value) {
    FlightCallHeaders headers = new FlightCallHeaders();
    headers.insert(name, value);
    return new HeaderCallOption(headers);
  }

  private static final CallOption GARBAGE_TOKEN =
      header("authorization", "Bearer bm90LWEtdG9rZW4=");

  private static void assertCode(FlightStatusCode code, Runnable call) {
    try {
      call.run();
      fail("expected " + code);
    } catch (FlightRuntimeException e) {
      assertEquals(e.getMessage(), code, e.status().code());
    }
  }

  /** The rows of 'info' as "col0:col1". */
  private static List<String> rows(FlightInfo info, CallOption... options)
      throws Exception {
    List<String> out = new ArrayList<>();
    try (FlightStream stream =
             sql_.getStream(info.getEndpoints().get(0).getTicket(), options)) {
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
  public void testUserHeaderIsIgnoredWithLdap() throws Exception {
    CallOption asOther = header(ImpalaFlightAuthenticator.USER_HEADER, OTHER);
    // alone it is no login
    assertCode(FlightStatusCode.UNAUTHENTICATED, () -> sql_.execute(WHO, asOther));
    // with a login the statement runs as the logged-in user
    FlightInfo info = sql_.execute(WHO, user_, asOther);
    List<String> rows = rows(info, user_, asOther);
    assertEquals(1, rows.size());
    assertTrue(rows.get(0), rows.get(0).endsWith(":" + USER));
  }

  @Test
  public void testGarbageTokenIsRejectedEverywhere() throws Exception {
    FlightInfo info = sql_.execute(WHO, user_);
    assertCode(FlightStatusCode.UNAUTHENTICATED,
        () -> sql_.execute(WHO, GARBAGE_TOKEN));
    assertCode(FlightStatusCode.UNAUTHENTICATED, () -> {
      try (FlightStream s =
               sql_.getStream(info.getEndpoints().get(0).getTicket(), GARBAGE_TOKEN)) {
        while (s.next()) {}
      } catch (FlightRuntimeException e) {
        throw e;
      } catch (Exception e) {
        throw new AssertionError(e);
      }
    });
    assertCode(FlightStatusCode.UNAUTHENTICATED,
        () -> sql_.executeUpdate(FlightTestData.INSERT, GARBAGE_TOKEN));
    assertCode(FlightStatusCode.UNAUTHENTICATED,
        () -> sql_.cancelFlightInfo(new CancelFlightInfoRequest(info), GARBAGE_TOKEN));
    // the statement is untouched: its owner still gets it
    assertEquals(1, rows(info, user_).size());
  }

  @Test
  public void testOtherUsersStatementsAreOutOfReach() throws Exception {
    // a ticket: not cancellable nor readable by the other user
    FlightInfo info = sql_.execute(WHO, user_);
    assertEquals(CancelStatus.NOT_CANCELLABLE,
        sql_.cancelFlightInfo(new CancelFlightInfoRequest(info), other_).getStatus());
    assertCode(FlightStatusCode.NOT_FOUND, () -> {
      try {
        rows(info, other_);
      } catch (FlightRuntimeException e) {
        throw e;
      } catch (Exception e) {
        throw new AssertionError(e);
      }
    });
    assertEquals(1, rows(info, user_).size());

    // a prepared statement: the other user can neither execute nor close it
    FlightSqlClient.PreparedStatement prepared = sql_.prepare(WHO, user_);
    try {
      ByteString handle = preparedHandle(prepared);
      byte[] query = Any.pack(CommandPreparedStatementQuery.newBuilder()
          .setPreparedStatementHandle(handle).build()).toByteArray();
      assertCode(FlightStatusCode.NOT_FOUND,
          () -> client_.getInfo(FlightDescriptor.command(query), other_));
      Action close = new Action(FlightSqlUtils.FLIGHT_SQL_CLOSE_PREPARED_STATEMENT.getType(),
          Any.pack(ActionClosePreparedStatementRequest.newBuilder()
              .setPreparedStatementHandle(handle).build()).toByteArray());
      Iterator<Result> results = client_.doAction(close, other_);
      while (results.hasNext()) results.next();
      // still there for its owner
      assertEquals(1, rows(prepared.execute(user_), user_).size());
    } finally {
      prepared.close(user_);
    }
  }

  /** The handle of a prepared statement (FlightSqlClient keeps it private). */
  private static ByteString preparedHandle(FlightSqlClient.PreparedStatement prepared)
      throws Exception {
    java.lang.reflect.Field f = FlightSqlClient.PreparedStatement.class
        .getDeclaredField("preparedStatementResult");
    f.setAccessible(true);
    Object result = f.get(prepared);
    return (ByteString) result.getClass().getMethod("getPreparedStatementHandle")
        .invoke(result);
  }
}
