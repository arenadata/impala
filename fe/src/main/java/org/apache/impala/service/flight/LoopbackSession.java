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

import java.net.InetSocketAddress;
import java.net.Socket;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.BooleanSupplier;

import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import javax.security.sasl.Sasl;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.Text;
import org.apache.hive.service.rpc.thrift.TCancelOperationReq;
import org.apache.hive.service.rpc.thrift.TCloseSessionReq;
import org.apache.hive.service.rpc.thrift.TExecuteStatementReq;
import org.apache.hive.service.rpc.thrift.TExecuteStatementResp;
import org.apache.hive.service.rpc.thrift.TFetchOrientation;
import org.apache.hive.service.rpc.thrift.TFetchResultsReq;
import org.apache.hive.service.rpc.thrift.TFetchResultsResp;
import org.apache.hive.service.rpc.thrift.TGetColumnsReq;
import org.apache.hive.service.rpc.thrift.TGetColumnsResp;
import org.apache.hive.service.rpc.thrift.TGetCrossReferenceReq;
import org.apache.hive.service.rpc.thrift.TGetCrossReferenceResp;
import org.apache.hive.service.rpc.thrift.TGetOperationStatusReq;
import org.apache.hive.service.rpc.thrift.TGetOperationStatusResp;
import org.apache.hive.service.rpc.thrift.TGetPrimaryKeysReq;
import org.apache.hive.service.rpc.thrift.TGetPrimaryKeysResp;
import org.apache.hive.service.rpc.thrift.TGetResultSetMetadataReq;
import org.apache.hive.service.rpc.thrift.TGetResultSetMetadataResp;
import org.apache.hive.service.rpc.thrift.TGetSchemasReq;
import org.apache.hive.service.rpc.thrift.TGetSchemasResp;
import org.apache.hive.service.rpc.thrift.TGetTableTypesReq;
import org.apache.hive.service.rpc.thrift.TGetTableTypesResp;
import org.apache.hive.service.rpc.thrift.TGetTablesReq;
import org.apache.hive.service.rpc.thrift.TGetTablesResp;
import org.apache.hive.service.rpc.thrift.TGetTypeInfoReq;
import org.apache.hive.service.rpc.thrift.TGetTypeInfoResp;
import org.apache.hive.service.rpc.thrift.TOpenSessionReq;
import org.apache.hive.service.rpc.thrift.TOpenSessionResp;
import org.apache.hive.service.rpc.thrift.TOperationHandle;
import org.apache.hive.service.rpc.thrift.TOperationState;
import org.apache.hive.service.rpc.thrift.TProtocolVersion;
import org.apache.hive.service.rpc.thrift.TSessionHandle;
import org.apache.hive.service.rpc.thrift.TStatus;
import org.apache.hive.service.rpc.thrift.TStatusCode;
import org.apache.hive.service.rpc.thrift.TTableSchema;
import org.apache.impala.thrift.ImpalaHiveServer2Service;
import org.apache.impala.thrift.TCloseImpalaOperationReq;
import org.apache.impala.thrift.TCloseImpalaOperationResp;
import org.apache.thrift.TException;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.apache.thrift.transport.TSaslClientTransport;
import org.apache.thrift.transport.TSocket;
import org.apache.thrift.transport.TTransport;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One connection to the coordinator's HS2 port with one HS2 session, opened for a Flight
 * user (see {@link LoopbackConfig}). Not thread-safe: used by one call at a time
 * ({@link LoopbackSessions} hands it out exclusively).
 */
final class LoopbackSession implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(LoopbackSession.class);

  static final String DOAS_KEY = "impala.doas.user";
  static final String IDLE_SESSION_TIMEOUT = "idle_session_timeout";
  static final String FETCH_ROWS_TIMEOUT = "fetch_rows_timeout_ms";
  static final long MAX_FETCH_ROWS_TIMEOUT_MS = 10_000;
  /** Error of a statement stopped because its Flight SQL call was cancelled. */
  static final String CANCELLED_BY_CLIENT =
      "Cancelled: the Flight SQL call was cancelled";
  private static final BooleanSupplier NEVER = () -> false;
  static final String DEFAULT_DATABASE = "default";
  private static final int FETCH_ROWS = 1024;

  final String user;
  private final TTransport transport_;
  /** The connection's socket, for per-call read timeouts. */
  private final Socket socket_;
  private final int socketTimeoutMs_;
  private final int executeTimeoutMs_;
  private final ImpalaHiveServer2Service.Client client_;
  private final TSessionHandle session_;
  /** To close the HS2 session over a new connection once this one is broken. */
  private final LoopbackConfig config_;
  private final LoopbackLogin login_;
  private final SSLSocketFactory tls_;
  private volatile boolean broken_;
  /** The session's current database (HS2 starts in "default"); changed by useDatabase. */
  private String database_ = DEFAULT_DATABASE;
  private volatile long lastUsedMs_ = System.currentTimeMillis();
  /**
   * Given back to the pool (LoopbackSessions.release) since it was last borrowed;
   * guarded by the pool.
   */
  boolean released;

  private LoopbackSession(String user, TTransport transport, Socket socket,
      LoopbackConfig config, LoopbackLogin login, SSLSocketFactory tls,
      ImpalaHiveServer2Service.Client client, TSessionHandle session) {
    this.user = user;
    transport_ = transport;
    socket_ = socket;
    socketTimeoutMs_ = config.socketTimeoutMs;
    executeTimeoutMs_ = config.executeTimeoutMs;
    client_ = client;
    session_ = session;
    config_ = config;
    login_ = login;
    tls_ = tls;
  }

  /**
   * Connects (TLS with 'tls' if set, Kerberos SASL with 'login' if the config has a
   * principal) and opens an HS2 session for 'user'.
   */
  static LoopbackSession open(LoopbackConfig config, LoopbackLogin login,
      SSLSocketFactory tls, String user) throws LoopbackException {
    TTransport transport = null;
    try {
      Socket[] socket = new Socket[1];
      transport = connect(config, login, tls, socket);
      ImpalaHiveServer2Service.Client client =
          new ImpalaHiveServer2Service.Client(new TBinaryProtocol(transport));
      TOpenSessionReq req =
          new TOpenSessionReq(TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6);
      Map<String, String> sessionConf = new HashMap<>();
      sessionConf.put(IDLE_SESSION_TIMEOUT, Long.toString(config.hs2IdleTimeoutS));
      if (config.doAs) {
        sessionConf.put(DOAS_KEY, user);
      } else {
        req.setUsername(user);
      }
      req.setConfiguration(sessionConf);
      TOpenSessionResp resp = client.OpenSession(req);
      check(resp.getStatus());
      LOG.debug("HS2 loopback session opened for {}", user);
      return new LoopbackSession(user, transport, socket[0], config, login, tls, client,
          resp.getSessionHandle());
    } catch (LoopbackException e) {
      closeQuietly(transport);
      throw e;
    } catch (Exception e) {
      closeQuietly(transport);
      throw new LoopbackException("Cannot open an HS2 session on " + config.host + ":"
          + config.port + ": " + e, true, e);
    }
  }

  /** Connects; the socket is returned in 'socketOut'. */
  private static TTransport connect(LoopbackConfig config, LoopbackLogin login,
      SSLSocketFactory tls, Socket[] socketOut) throws Exception {
    InetSocketAddress address = new InetSocketAddress(config.host, config.port);
    Socket socket;
    if (tls != null) {
      SSLSocket ssl = (SSLSocket) tls.createSocket();
      ssl.connect(address, config.connectTimeoutMs);
      SSLParameters params = ssl.getSSLParameters();
      // the certificate must match the host name
      params.setEndpointIdentificationAlgorithm("HTTPS");
      ssl.setSSLParameters(params);
      ssl.setSoTimeout(config.socketTimeoutMs);
      ssl.startHandshake();
      socket = ssl;
    } else {
      socket = new Socket();
      socket.connect(address, config.connectTimeoutMs);
    }
    socket.setSoTimeout(config.socketTimeoutMs);
    socketOut[0] = socket;
    TTransport plain = new TSocket(socket);
    if (!config.kerberos()) return plain;
    Map<String, String> props = new HashMap<>();
    props.put(Sasl.QOP, "auth");
    props.put(Sasl.SERVER_AUTH, "true");
    TSaslClientTransport sasl = new TSaslClientTransport("GSSAPI", null,
        config.serviceName(), config.principalHost(), props, null, plain);
    login.doAs(() -> {
      sasl.open();
      return null;
    });
    return sasl;
  }

  boolean isBroken() { return broken_; }
  long lastUsedMs() { return lastUsedMs_; }
  void touch() { lastUsedMs_ = System.currentTimeMillis(); }

  TOperationHandle execute(String sql) throws LoopbackException {
    return execute(sql, Collections.emptyMap());
  }

  /**
   * Starts 'sql' with the query options 'options' (confOverlay: for this statement only,
   * the session keeps none); Impala plans it before returning, so the result schema is
   * known.
   */
  TOperationHandle execute(String sql, Map<String, String> options)
      throws LoopbackException {
    try {
      TExecuteStatementReq req = new TExecuteStatementReq(session_, sql);
      req.setConfOverlay(withFetchTimeout(options));
      TExecuteStatementResp exec;
      // Impala plans the statement before answering: allow far more than for a fetch
      socket_.setSoTimeout(executeTimeoutMs_);
      try {
        exec = client_.ExecuteStatement(req);
      } finally {
        socket_.setSoTimeout(socketTimeoutMs_);
      }
      check(exec.getStatus());
      return exec.getOperationHandle();
    } catch (SessionExpiredException e) {
      broken_ = true;
      throw e;
    } catch (TException e) {
      throw broken(e);
    } catch (java.io.IOException e) {
      // setting the socket timeout failed: the connection is gone
      broken_ = true;
      throw new LoopbackException("HS2 loopback call failed: " + e, true, e);
    } finally {
      touch();
    }
  }

  /** Result schema of a statement with a result set. */
  TTableSchema resultSchema(TOperationHandle op) throws LoopbackException {
    try {
      TGetResultSetMetadataResp resp =
          client_.GetResultSetMetadata(new TGetResultSetMetadataReq(op));
      check(resp.getStatus());
      return resp.getSchema();
    } catch (SessionExpiredException e) {
      broken_ = true;
      throw e;
    } catch (TException e) {
      throw broken(e);
    }
  }

  TFetchResultsResp fetch(TOperationHandle op, int maxRows) throws LoopbackException {
    return fetch(op, maxRows, NEVER);
  }

  /**
   * Next rows (at most 'maxRows'); blocks until the query has a result (Impala answers
   * STILL_EXECUTING after fetch_rows_timeout_ms, then this asks again unless 'cancelled'
   * says the caller is gone: then the operation is cancelled). The result can have no
   * rows while more are coming (hasMoreRows): the coordinator had none within
   * fetch_rows_timeout_ms.
   */
  TFetchResultsResp fetch(TOperationHandle op, int maxRows, BooleanSupplier cancelled)
      throws LoopbackException {
    try {
      while (true) {
        TFetchResultsResp fetch = client_.FetchResults(
            new TFetchResultsReq(op, TFetchOrientation.FETCH_NEXT, maxRows));
        if (fetch.getStatus().getStatusCode() != TStatusCode.STILL_EXECUTING_STATUS) {
          check(fetch.getStatus());
          return fetch;
        }
        stopIfCancelled(op, cancelled);
      }
    } catch (SessionExpiredException e) {
      broken_ = true;
      throw e;
    } catch (TException e) {
      throw broken(e);
    } finally {
      touch();
    }
  }

  void waitForCompletion(TOperationHandle op) throws LoopbackException {
    waitForCompletion(op, NEVER);
  }

  /**
   * Waits until a statement without a result set (DDL, DML) has finished; cancels it
   * when 'cancelled' says the caller is gone.
   */
  void waitForCompletion(TOperationHandle op, BooleanSupplier cancelled)
      throws LoopbackException {
    long sleepMs = 10;
    try {
      while (true) {
        stopIfCancelled(op, cancelled);
        TGetOperationStatusResp status =
            client_.GetOperationStatus(new TGetOperationStatusReq(op));
        check(status.getStatus());
        TOperationState state = status.getOperationState();
        if (state == TOperationState.FINISHED_STATE) return;
        if (state == TOperationState.ERROR_STATE
            || state == TOperationState.CANCELED_STATE
            || state == TOperationState.CLOSED_STATE) {
          throw new LoopbackException(status.isSetErrorMessage()
              ? status.getErrorMessage() : "Statement " + state.name());
        }
        Thread.sleep(sleepMs);
        sleepMs = Math.min(sleepMs * 2, 500);
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new LoopbackException("Interrupted while waiting for the statement");
    } catch (SessionExpiredException e) {
      broken_ = true;
      throw e;
    } catch (TException e) {
      throw broken(e);
    } finally {
      touch();
    }
  }

  /**
   * 'options' with fetch_rows_timeout_ms at most MAX_FETCH_ROWS_TIMEOUT_MS: a fetch then
   * answers within the socket timeout (no rows yet: STILL_EXECUTING or an empty batch,
   * and fetch() asks again), whatever the client or --default_query_options set.
   */
  static Map<String, String> withFetchTimeout(Map<String, String> options) {
    Map<String, String> out = new HashMap<>(options);
    long ms;
    try {
      ms = Long.parseLong(out.getOrDefault(FETCH_ROWS_TIMEOUT, "0").trim());
    } catch (NumberFormatException e) {
      return out; // Impala reports the bad value
    }
    if (ms <= 0 || ms > MAX_FETCH_ROWS_TIMEOUT_MS) {
      out.put(FETCH_ROWS_TIMEOUT, Long.toString(MAX_FETCH_ROWS_TIMEOUT_MS));
    }
    return out;
  }

  /** The session's current database (lower case). */
  String database() { return database_; }

  /**
   * Makes 'database' current (USE; Impala checks it exists and may be used). The name
   * cannot contain a backtick (it is quoted with backticks).
   */
  void useDatabase(String database) throws LoopbackException {
    if (database.indexOf('`') >= 0) {
      throw new LoopbackException("Database name with a backtick: " + database);
    }
    TOperationHandle op = execute("use `" + database + "`");
    try {
      waitForCompletion(op);
    } catch (LoopbackException e) {
      // a failed USE must not leave its operation open on the pooled session
      try {
        closeOperation(op);
      } catch (LoopbackException c) {
        e.addSuppressed(c);
      }
      throw e;
    }
    closeOperation(op);
    database_ = database.toLowerCase(Locale.ROOT);
  }

  /** Makes 'database' current unless it already is (no HS2 call then). */
  void ensureDatabase(String database) throws LoopbackException {
    if (!database.equalsIgnoreCase(database_)) useDatabase(database);
  }

  /** Cancels 'op' and fails with CANCELLED_BY_CLIENT if 'cancelled' says so. */
  private void stopIfCancelled(TOperationHandle op, BooleanSupplier cancelled)
      throws LoopbackException {
    if (!cancelled.getAsBoolean()) return;
    cancel(op);
    throw new LoopbackException(CANCELLED_BY_CLIENT);
  }

  // ----------------------------------------------------------------------- metadata

  /** HS2 metadata request returning an operation handle. */
  interface MetadataCall {
    TOperationHandle start(ImpalaHiveServer2Service.Client client, TSessionHandle session)
        throws TException, LoopbackException;
  }

  static MetadataCall schemas(String schemaPattern) {
    return (client, session) -> {
      TGetSchemasReq req = new TGetSchemasReq(session);
      req.setSchemaName(orAll(lower(schemaPattern)));
      TGetSchemasResp resp = client.GetSchemas(req);
      check(resp.getStatus());
      return resp.getOperationHandle();
    };
  }

  static MetadataCall tables(String schemaPattern, String tablePattern,
      List<String> tableTypes) {
    return (client, session) -> {
      TGetTablesReq req = new TGetTablesReq(session);
      req.setSchemaName(orAll(lower(schemaPattern)));
      req.setTableName(orAll(lower(tablePattern)));
      if (tableTypes != null && !tableTypes.isEmpty()) req.setTableTypes(tableTypes);
      TGetTablesResp resp = client.GetTables(req);
      check(resp.getStatus());
      return resp.getOperationHandle();
    };
  }

  static MetadataCall columns(String schemaPattern, String tablePattern) {
    return (client, session) -> {
      TGetColumnsReq req = new TGetColumnsReq(session);
      req.setSchemaName(orAll(lower(schemaPattern)));
      req.setTableName(orAll(lower(tablePattern)));
      req.setColumnName("%");
      TGetColumnsResp resp = client.GetColumns(req);
      check(resp.getStatus());
      return resp.getOperationHandle();
    };
  }

  static MetadataCall tableTypes() {
    return (client, session) -> {
      TGetTableTypesResp resp = client.GetTableTypes(new TGetTableTypesReq(session));
      check(resp.getStatus());
      return resp.getOperationHandle();
    };
  }

  static MetadataCall typeInfo() {
    return (client, session) -> {
      TGetTypeInfoResp resp = client.GetTypeInfo(new TGetTypeInfoReq(session));
      check(resp.getStatus());
      return resp.getOperationHandle();
    };
  }

  static MetadataCall primaryKeys(String schema, String table) {
    return (client, session) -> {
      TGetPrimaryKeysReq req = new TGetPrimaryKeysReq(session);
      if (schema != null) req.setSchemaName(lower(schema));
      req.setTableName(lower(table));
      TGetPrimaryKeysResp resp = client.GetPrimaryKeys(req);
      check(resp.getStatus());
      return resp.getOperationHandle();
    };
  }

  /** Foreign keys; either side may be null (exported / imported keys). */
  static MetadataCall crossReference(String parentSchema, String parentTable,
      String foreignSchema, String foreignTable) {
    return (client, session) -> {
      TGetCrossReferenceReq req = new TGetCrossReferenceReq(session);
      if (parentSchema != null) req.setParentSchemaName(lower(parentSchema));
      if (parentTable != null) req.setParentTableName(lower(parentTable));
      if (foreignSchema != null) req.setForeignSchemaName(lower(foreignSchema));
      if (foreignTable != null) req.setForeignTableName(lower(foreignTable));
      TGetCrossReferenceResp resp = client.GetCrossReference(req);
      check(resp.getStatus());
      return resp.getOperationHandle();
    };
  }

  /**
   * A database or table name (or pattern) in lower case: Impala keeps them in lower case
   * and matches metadata patterns case-sensitively, while SQL takes them in any case, so
   * a client asking for FLIGHT_T (ODBC tools pass names as typed) would find nothing.
   * Escapes (\_, \%) are not affected.
   */
  private static String lower(String name) {
    return name == null ? null : name.toLowerCase(java.util.Locale.ROOT);
  }

  private static String orAll(String pattern) {
    return pattern == null || pattern.isEmpty() ? "%" : pattern;
  }

  /** Receives metadata rows one at a time. */
  @FunctionalInterface
  interface RowSink {
    void accept(Map<String, Object> row) throws LoopbackException;
  }

  /**
   * Runs a metadata request and returns all rows as lower-case column name -> value
   * (strings as String).
   */
  List<Map<String, Object>> metadata(MetadataCall call, BufferAllocator allocator,
      int fetchRows) throws LoopbackException {
    List<Map<String, Object>> rows = new ArrayList<>();
    metadata(call, allocator, fetchRows, NEVER, rows::add);
    return rows;
  }

  /**
   * Runs a metadata request and hands its rows (lower-case column name -> value, strings
   * as String) to 'sink' page by page, so that only one page is held here. Stops with
   * an error when 'cancelled' says the caller is gone (checked before every page).
   */
  void metadata(MetadataCall call, BufferAllocator allocator, int fetchRows,
      BooleanSupplier cancelled, RowSink sink) throws LoopbackException {
    TOperationHandle op;
    try {
      op = call.start(client_, session_);
    } catch (SessionExpiredException e) {
      broken_ = true;
      throw e;
    } catch (TException e) {
      throw broken(e);
    }
    try {
      Schema schema = HiveRowSetConverter.arrowSchema(resultSchema(op));
      try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
        while (true) {
          stopIfCancelled(op, cancelled);
          TFetchResultsResp fetch = fetch(op, fetchRows, cancelled);
          int n = HiveRowSetConverter.fill(root, fetch.getResults());
          for (int r = 0; r < n; r++) {
            Map<String, Object> row = new HashMap<>();
            for (FieldVector vector : root.getFieldVectors()) {
              Object value = vector.getObject(r);
              row.put(vector.getName().toLowerCase(Locale.ROOT),
                  value instanceof Text ? value.toString() : value);
            }
            sink.accept(row);
          }
          // no rows yet with more coming: fetch again
          if (!fetch.isHasMoreRows()) return;
        }
      }
    } finally {
      try {
        closeOperation(op);
      } catch (LoopbackException e) {
        LOG.debug("Closing an HS2 metadata operation failed: {}", e.getMessage());
      }
    }
  }

  void cancel(TOperationHandle op) {
    // out of step: closing the session (over a new connection) cancels it
    if (broken_) return;
    try {
      client_.CancelOperation(new TCancelOperationReq(op));
    } catch (TException e) {
      broken_ = true;
      LOG.debug("Cancelling an HS2 loopback operation failed: {}", e.toString());
    }
  }

  /**
   * Closes the operation; returns the rows modified by a DML statement (sum over
   * partitions from Impala's CloseImpalaOperation), or -1 when there is none.
   */
  long closeOperation(TOperationHandle op) throws LoopbackException {
    if (broken_) {
      // a call on a broken connection reads a stale reply or waits out the socket
      // timeout; closing the session (over a new connection) closes the operation
      throw new LoopbackException("HS2 loopback connection broken", true, null);
    }
    try {
      TCloseImpalaOperationResp resp =
          client_.CloseImpalaOperation(new TCloseImpalaOperationReq(op));
      check(resp.getStatus());
      if (!resp.isSetDml_result() || !resp.getDml_result().isSetRows_modified()) {
        return -1;
      }
      long rows = 0;
      for (long n : resp.getDml_result().getRows_modified().values()) rows += n;
      return rows;
    } catch (SessionExpiredException e) {
      broken_ = true;
      throw e;
    } catch (TException e) {
      throw broken(e);
    } finally {
      touch();
    }
  }

  private LoopbackException broken(TException e) {
    broken_ = true;
    return new LoopbackException("HS2 loopback call failed: " + e, true, e);
  }

  /**
   * HS2 no longer knows the session (Impala's --idle_session_timeout expired it): the
   * session is broken; nothing ran, so the call can be repeated on a new one.
   */
  static final class SessionExpiredException extends LoopbackException {
    SessionExpiredException(String message) { super(message, true, null); }
  }

  static boolean isExpiredSession(String message) {
    return message.startsWith("Invalid session id")
        || message.contains("Client session expired");
  }

  static void check(TStatus status) throws LoopbackException {
    TStatusCode code = status.getStatusCode();
    if (code == TStatusCode.SUCCESS_STATUS
        || code == TStatusCode.SUCCESS_WITH_INFO_STATUS) {
      return;
    }
    String message = status.isSetErrorMessage() ? status.getErrorMessage() : code.name();
    if (isExpiredSession(message)) throw new SessionExpiredException(message);
    throw new LoopbackException(message);
  }

  @Override
  public void close() {
    try {
      if (!broken_) {
        client_.CloseSession(new TCloseSessionReq(session_));
        return;
      }
    } catch (TException e) {
      LOG.debug("Closing the HS2 loopback session of {} failed: {}", user, e.toString());
    } finally {
      closeQuietly(transport_);
    }
    closeOnNewConnection();
  }

  /**
   * Closes the HS2 session over a new connection (this one is broken or out of step).
   * Impala keeps a session whose connections are all gone, with its queries in flight,
   * for --disconnected_session_timeout (15 minutes by default); CloseSession ends them
   * now. Impala takes a session handle on any connection of the same login.
   */
  private void closeOnNewConnection() {
    TTransport transport = null;
    try {
      transport = connect(config_, login_, tls_, new Socket[1]);
      new ImpalaHiveServer2Service.Client(new TBinaryProtocol(transport))
          .CloseSession(new TCloseSessionReq(session_));
      LOG.debug("Closed the broken HS2 loopback session of {} over a new connection",
          user);
    } catch (Exception e) {
      LOG.info("Cannot close the broken HS2 loopback session of {}; Impala closes it "
          + "after --disconnected_session_timeout: {}", user, e.toString());
    } finally {
      closeQuietly(transport);
    }
  }

  private static void closeQuietly(TTransport transport) {
    if (transport != null) transport.close();
  }
}
