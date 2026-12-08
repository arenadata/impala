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

import java.io.IOException;

import org.apache.hadoop.security.SecurityUtil;

import com.google.common.base.Preconditions;

/**
 * Settings of the HS2 loopback: the connection from the Flight SQL endpoint to the
 * coordinator's own HiveServer2 port, where statements run as the Flight user.
 *
 * With a Kerberos principal (impalad's --principal) the loopback logs in from
 * --keytab_file and asks HS2 to delegate the session to the Flight user
 * ({@code impala.doas.user}; impalad's --authorized_proxy_user_config must allow the
 * principal's short name). Without one, it connects without SASL and sends the Flight
 * user as the session user name.
 */
final class LoopbackConfig {
  final String host;
  final int port;
  final boolean ssl;
  final String caCertificate;
  /** caCertificate is a system CA bundle: the JVM truststore is trusted too. */
  final boolean trustJvmToo;
  /** HS2's certificate (--ssl_server_certificate), trusted too: it may be self-signed. */
  final String serverCertificate;
  /** Kerberos principal with _HOST resolved; empty: no SASL. */
  final String principal;
  final String keytab;
  final int connectTimeoutMs;
  final int socketTimeoutMs;
  /** Read timeout of ExecuteStatement, which returns only once Impala has planned. */
  final int executeTimeoutMs;
  final long idleTimeoutMs;
  /**
   * HS2 idle_session_timeout of loopback sessions (seconds): above idleTimeoutMs, so the
   * pool closes an idle session before HS2 expires it, whatever impalad's
   * --idle_session_timeout is (that still applies to other clients).
   */
  final long hs2IdleTimeoutS;
  final int maxSessionsPerUser;
  /** Sessions of all users together. */
  final int maxSessions;
  /** True: impala.doas.user; false: the Flight user is sent as the session user name. */
  final boolean doAs;

  LoopbackConfig(FlightSqlConfig config) throws IOException {
    host = config.loopbackHost;
    port = config.loopbackPort;
    ssl = config.loopbackSsl;
    caCertificate = config.loopbackCaCertificate;
    trustJvmToo = config.loopbackTrustJvmToo;
    serverCertificate = config.loopbackSsl ? config.sslCertificate : "";
    String p = config.loopbackPrincipal;
    principal = p.isEmpty() ? "" : SecurityUtil.getServerPrincipal(p, host);
    keytab = config.loopbackKeytab;
    connectTimeoutMs = config.loopbackConnectTimeoutMs;
    socketTimeoutMs = config.loopbackSocketTimeoutMs;
    executeTimeoutMs = config.loopbackExecuteTimeoutMs;
    idleTimeoutMs = config.loopbackIdleTimeoutMs;
    hs2IdleTimeoutS = idleTimeoutMs / 1000 + 60;
    maxSessionsPerUser = config.loopbackMaxSessionsPerUser;
    maxSessions = config.loopbackMaxSessions;
    doAs = config.loopbackDoAs != null ? config.loopbackDoAs : kerberos();
    Preconditions.checkArgument(port > 0, "--hs2_port must be set for Flight SQL");
    // HS2 with LDAP wants SASL PLAIN with the user's password, which the loopback does
    // not have; with --principal it logs in with Kerberos (HS2 accepts both)
    Preconditions.checkArgument(!config.loopbackHs2Ldap || kerberos(),
        "Flight SQL needs --principal and --keytab_file when HS2 uses LDAP "
            + "(--enable_ldap_auth): its HS2 loopback logs in with Kerberos");
    Preconditions.checkArgument(maxSessionsPerUser > 0,
        "loopback sessions per user must be positive");
  }

  boolean kerberos() { return !principal.isEmpty(); }

  /** Service name of the principal (impala for impala/host@REALM). */
  String serviceName() { return principal.split("[/@]", 2)[0]; }

  /** Host part of the principal (the SASL server name). */
  String principalHost() {
    String[] parts = principal.split("[/@]");
    return parts.length >= 3 ? parts[1] : host;
  }
}
