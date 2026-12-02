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

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.concurrent.TimeUnit;

import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.base.Preconditions;

/**
 * Arrow Flight SQL endpoint of a coordinator, running in the impalad JVM. Settings:
 * {@link FlightSqlConfig} (impalad's --flight_sql_* flags and the HS2 TLS, Kerberos
 * and LDAP flags). Authentication is required: see {@link ImpalaFlightAuthenticator}.
 */
public class ImpalaFlightSqlServer implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(ImpalaFlightSqlServer.class);

  // The endpoint started by startIfConfigured(), closed by the shutdown hook.
  private static ImpalaFlightSqlServer instance_;

  private final BufferAllocator allocator_;
  private final LoopbackSessions sessions_;
  private final QueryRegistry queries_;
  private final PreparedRegistry prepared_;
  private final FlightServer server_;
  private final boolean tls_;
  /** The user the loopback probe opens a session for. */
  private final String probeUser_;

  /**
   * Starts the endpoint when --flight_sql_port is set. Never throws: impalad keeps
   * running without the endpoint if it cannot start (the error is logged), also for
   * errors such as ExceptionInInitializerError from Arrow; only VirtualMachineErrors
   * (out of memory) are passed on.
   */
  public static synchronized void startIfConfigured(FlightSqlConfig config) {
    if (instance_ != null) return;
    if (config.port <= 0) return;
    try {
      instance_ = start(config);
      Runtime.getRuntime().addShutdownHook(
          new Thread(ImpalaFlightSqlServer::stopRunning, "flight-sql-shutdown"));
      LOG.info("Flight SQL endpoint listening on {}:{} ({}, authentication: {}, bearer "
          + "tokens valid {} min after last use, at most {})", config.bindHost,
          instance_.getPort(), instance_.tls_ ? "TLS" : "plaintext", config.authMethods,
          config.tokenTtlMinutes, config.maxTokens);
      startProbe(instance_.sessions_, instance_.probeUser_);
      if (config.authMethods.trim().equalsIgnoreCase("none")) {
        LOG.warn("Flight SQL endpoint has NO AUTHENTICATION ({}=none): any client can "
            + "run statements as any user, impala included. Test clusters only.",
            FlightSqlConfig.AUTH_METHODS_FLAG);
      } else if (!instance_.tls_) {
        LOG.warn("Flight SQL endpoint without TLS: logins and the bearer tokens issued "
            + "after them travel in clear text and can be replayed by anyone who sees "
            + "them. Test clusters only; set --ssl_server_certificate and "
            + "--ssl_private_key otherwise.");
      }
    } catch (VirtualMachineError e) {
      throw e;
    } catch (Throwable e) {
      LOG.error("Failed to start the Flight SQL endpoint on port " + config.port, e);
    }
  }

  /** How long the probe waits for HS2 to accept connections after impalad starts. */
  static final long PROBE_TIMEOUT_MS = 10 * 60_000L;
  static final long PROBE_RETRY_MS = 5_000L;

  /**
   * Checks the HS2 loopback in the background (HS2 is not listening yet when the
   * endpoint starts): opens one session as 'user' the way statements do, and logs an
   * error if that fails, e.g. impalad may not delegate (--authorized_proxy_user_config)
   * or does not trust HS2's certificate. The endpoint keeps running either way.
   */
  private static void startProbe(LoopbackSessions sessions, String user) {
    Thread t = new Thread(() -> {
      try {
        LoopbackException e = probe(sessions::openUnpooled, user, PROBE_RETRY_MS,
            PROBE_TIMEOUT_MS);
        if (e == null) {
          LOG.info("Flight SQL HS2 loopback works (session opened for {})", user);
        } else {
          LOG.error(probeError(e, user), e);
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }, "flight-sql-loopback-probe");
    t.setDaemon(true);
    t.start();
  }

  /**
   * Opens and closes one session of 'user' with 'opener'; null if that works, else the
   * error. Connection failures (HS2 not listening yet) are retried every 'retryMs' for
   * at most 'timeoutMs'; errors HS2 reports are final.
   */
  static LoopbackException probe(LoopbackSessions.Opener opener, String user,
      long retryMs, long timeoutMs) throws InterruptedException {
    long deadline = System.currentTimeMillis() + timeoutMs;
    while (true) {
      try {
        opener.open(user).close();
        return null;
      } catch (LoopbackException e) {
        if (!e.isBroken() || System.currentTimeMillis() + retryMs > deadline) return e;
        Thread.sleep(retryMs);
      }
    }
  }

  /** The error to log for a failed probe. */
  static String probeError(LoopbackException e, String user) {
    String message = e.getMessage() == null ? e.toString() : e.getMessage();
    StringBuilder sb = new StringBuilder("Flight SQL endpoint cannot run statements: "
        + "its HS2 loopback session for ").append(user).append(" failed: ")
        .append(message);
    if (message.contains("not authorized to delegate")) {
      sb.append(". Statements run as the Flight user through impala.doas.user: set "
          + "--authorized_proxy_user_config so that impalad's principal may delegate "
          + "to Flight users, e.g. impala=*");
    } else if (e.isBroken()) {
      sb.append(". Check that HS2 listens on --hs2_port and, with TLS, that its "
          + "certificate is trusted and matches the host name");
    }
    return sb.toString();
  }

  /** The endpoint started by startIfConfigured(), or null. */
  public static synchronized ImpalaFlightSqlServer running() { return instance_; }

  static synchronized void stopRunning() {
    if (instance_ == null) return;
    try {
      instance_.close();
    } catch (Exception e) {
      LOG.warn("Failed to stop the Flight SQL endpoint", e);
    } finally {
      instance_ = null;
    }
  }

  /**
   * Starts an endpoint; port 0 picks a free port (see getPort()).
   */
  public static ImpalaFlightSqlServer start(FlightSqlConfig config) throws IOException {
    return new ImpalaFlightSqlServer(config);
  }

  private ImpalaFlightSqlServer(FlightSqlConfig config) throws IOException {
    tls_ = config.tls();
    probeUser_ = probeUser(config);
    File certificate = tls_
        ? requiredFile(config.sslCertificate, "--ssl_server_certificate") : null;
    File privateKey = tls_
        ? requiredFile(config.sslPrivateKey, "--ssl_private_key") : null;
    // PKCS#1 keys converted, encrypted or unreadable ones rejected before anything starts
    byte[] keyPkcs8 = tls_ ? TlsUtil.serverKeyPkcs8(privateKey) : null;
    // misconfigured authentication fails here, before anything listens
    CallHeaderAuthenticator authenticator = ImpalaFlightAuthenticator.create(config);
    // everything started is closed again if a later step fails (reaper threads too)
    LoopbackSessions sessions = null;
    BufferAllocator allocator = null;
    QueryRegistry queries = null;
    PreparedRegistry prepared = null;
    try {
      sessions = LoopbackSessions.create(new LoopbackConfig(config));
      allocator = new RootAllocator(config.memoryLimitBytes);
      queries = new QueryRegistry(sessions, config.ticketTtlMs,
          config.ticketReclaimMs);
      LoopbackSessions s = sessions;
      // a query started at prepare time holds a session until it is executed
      prepared = new PreparedRegistry(st -> ImpalaFlightSqlProducer.discard(s, st),
          config.preparedResultTtlMs, config.preparedIdleMs);
      Location location = tls_ ? Location.forGrpcTls(config.bindHost, config.port)
                               : Location.forGrpcInsecure(config.bindHost, config.port);
      FlightServer.Builder builder = FlightServer.builder(
          allocator, location, new ImpalaFlightSqlProducer(impalaVersion(), sessions,
          queries, prepared, allocator, config.fetchRows, config.batchBytes,
          config.fetchBytes, config.clientWaitMs,
          new ClientStates(config.tokenTtlMinutes, config.maxTokens)))
          .headerAuthenticator(authenticator)
          .middleware(ClientTokenMiddleware.KEY, new ClientTokenMiddleware.Factory());
      if (tls_) {
        // read when the server is built: in memory, nothing to close
        builder.useTls(new ByteArrayInputStream(Files.readAllBytes(certificate.toPath())),
            new ByteArrayInputStream(keyPkcs8));
      }
      server_ = builder.build().start();
    } catch (IOException | RuntimeException e) {
      closeAll(e, prepared, queries, sessions, allocator);
      throw e;
    }
    sessions_ = sessions;
    allocator_ = allocator;
    queries_ = queries;
    prepared_ = prepared;
  }

  /** Closes the non-null 'resources' in order; their failures are added to 'cause'. */
  private static void closeAll(Exception cause, AutoCloseable... resources) {
    for (AutoCloseable r : resources) {
      if (r == null) continue;
      try {
        r.close();
      } catch (Exception e) {
        cause.addSuppressed(e);
      }
    }
  }

  /**
   * The probe's user: impalad's own short name with Kerberos (the delegation check
   * applies to it as to any user), else "impala".
   */
  static String probeUser(FlightSqlConfig config) {
    String p = config.loopbackPrincipal.trim();
    return p.isEmpty() ? "impala" : p.split("[/@]", 2)[0];
  }

  /** A file of the TLS pair: both or neither of the flags must be set. */
  private static File requiredFile(String path, String flag) {
    Preconditions.checkArgument(!path.isEmpty(),
        "%s must be set for TLS (--ssl_server_certificate and --ssl_private_key go "
            + "together)", flag);
    File file = new File(path);
    Preconditions.checkArgument(file.canRead(), "%s: cannot read %s", flag, path);
    return file;
  }

  /** Version of the frontend jar (Implementation-Version), e.g. 4.5.0.4-4.5.0-0. */
  static String impalaVersion() {
    String version = ImpalaFlightSqlServer.class.getPackage().getImplementationVersion();
    return version != null ? version : "unknown";
  }

  public int getPort() { return server_.getPort(); }

  @Override
  public void close() throws InterruptedException {
    try {
      server_.shutdown();
      if (!server_.awaitTermination(5, TimeUnit.SECONDS)) {
        LOG.warn("Flight SQL endpoint did not stop within 5 s, closing it");
      }
      server_.close();
    } finally {
      prepared_.close();
      queries_.close();
      sessions_.close();
      allocator_.close();
    }
  }
}
