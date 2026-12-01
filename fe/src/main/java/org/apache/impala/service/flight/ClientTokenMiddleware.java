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

import org.apache.arrow.flight.CallHeaders;
import org.apache.arrow.flight.CallInfo;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightServerMiddleware;
import org.apache.arrow.flight.RequestContext;
import org.apache.arrow.flight.auth2.Auth2Constants;
import org.apache.arrow.flight.auth2.AuthUtilities;

/**
 * Makes the bearer token and user agent a call came with available to the producer
 * ({@code context.getMiddleware(KEY)}): it identifies the Flight SQL client (one token
 * per login, and JDBC and ADBC log in once per connection) for {@link ClientStates}.
 * The token is already validated by the authenticator when the producer runs.
 */
final class ClientTokenMiddleware implements FlightServerMiddleware {
  static final Key<ClientTokenMiddleware> KEY = Key.of("impala-flight-sql-client-token");

  /**
   * The bearer token of the call, or null (a login call, or a client sending its
   * credentials with every call).
   */
  final String bearerToken;

  /** The client's gRPC user agent (e.g. grpc-java-netty/1.63.0), or null. */
  final String userAgent;

  private ClientTokenMiddleware(String bearerToken, String userAgent) {
    this.bearerToken = bearerToken;
    this.userAgent = userAgent;
  }

  static final class Factory
      implements FlightServerMiddleware.Factory<ClientTokenMiddleware> {
    @Override
    public ClientTokenMiddleware onCallStarted(CallInfo info, CallHeaders incomingHeaders,
        RequestContext context) {
      return new ClientTokenMiddleware(
          AuthUtilities.getValueFromAuthHeader(
              incomingHeaders, Auth2Constants.BEARER_PREFIX),
          incomingHeaders.get("user-agent"));
    }
  }

  @Override
  public void onBeforeSendingHeaders(CallHeaders outgoingHeaders) {}

  @Override
  public void onCallCompleted(CallStatus status) {}

  @Override
  public void onCallErrored(Throwable err) {}
}
