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

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.apache.hive.service.rpc.thrift.TBoolColumn;
import org.apache.hive.service.rpc.thrift.TCancelOperationReq;
import org.apache.hive.service.rpc.thrift.TCancelOperationResp;
import org.apache.hive.service.rpc.thrift.TCloseOperationResp;
import org.apache.hive.service.rpc.thrift.TCloseSessionResp;
import org.apache.hive.service.rpc.thrift.TColumn;
import org.apache.hive.service.rpc.thrift.TColumnDesc;
import org.apache.hive.service.rpc.thrift.TExecuteStatementReq;
import org.apache.hive.service.rpc.thrift.TExecuteStatementResp;
import org.apache.hive.service.rpc.thrift.TFetchResultsReq;
import org.apache.hive.service.rpc.thrift.TFetchResultsResp;
import org.apache.hive.service.rpc.thrift.TGetOperationStatusReq;
import org.apache.hive.service.rpc.thrift.TGetOperationStatusResp;
import org.apache.hive.service.rpc.thrift.TGetResultSetMetadataReq;
import org.apache.hive.service.rpc.thrift.TGetResultSetMetadataResp;
import org.apache.hive.service.rpc.thrift.THandleIdentifier;
import org.apache.hive.service.rpc.thrift.TI32Column;
import org.apache.hive.service.rpc.thrift.TOpenSessionReq;
import org.apache.hive.service.rpc.thrift.TOpenSessionResp;
import org.apache.hive.service.rpc.thrift.TOperationHandle;
import org.apache.hive.service.rpc.thrift.TOperationState;
import org.apache.hive.service.rpc.thrift.TOperationType;
import org.apache.hive.service.rpc.thrift.TPrimitiveTypeEntry;
import org.apache.hive.service.rpc.thrift.TProtocolVersion;
import org.apache.hive.service.rpc.thrift.TRowSet;
import org.apache.hive.service.rpc.thrift.TSessionHandle;
import org.apache.hive.service.rpc.thrift.TStatus;
import org.apache.hive.service.rpc.thrift.TStatusCode;
import org.apache.hive.service.rpc.thrift.TStringColumn;
import org.apache.hive.service.rpc.thrift.TTableSchema;
import org.apache.hive.service.rpc.thrift.TTypeDesc;
import org.apache.hive.service.rpc.thrift.TTypeEntry;
import org.apache.hive.service.rpc.thrift.TTypeId;
import org.apache.impala.thrift.ImpalaHiveServer2Service;
import org.apache.impala.thrift.TCloseImpalaOperationReq;
import org.apache.impala.thrift.TCloseImpalaOperationResp;
import org.apache.impala.thrift.TDmlResult;
import org.apache.thrift.TException;
import org.apache.thrift.server.TServer;
import org.apache.thrift.server.TThreadPoolServer;
import org.apache.thrift.transport.TServerSocket;
import org.apache.thrift.transport.TTransportFactory;

/**
 * Fake coordinator HS2 (ImpalaHiveServer2Service) for the Flight SQL tests: plain socket
 * and no SASL unless given (LoopbackTransportTest). Statements are scripted with on();
 * unknown statements return one string row (user(), effective user) like
 * "select user(), effective_user()" on Impala.
 */
final class FakeHs2 implements AutoCloseable {

  /** Scripted result of a statement. */
  static final class Script {
    TTableSchema schema; // null: no result set
    List<TRowSet> pages = new ArrayList<>();
    String executeError;
    String fetchError;
    /** Error of a statement that fails while running (GetOperationStatus). */
    String operationError;
    /**
     * Error status of GetOperationStatus itself, e.g. HS2 expired the session while the
     * statement ran.
     */
    String statusError;
    /**
     * GetResultSetMetadata calls answered "session expired" (HS2 expired the session
     * after the statement was started).
     */
    volatile int expiredMetadataCalls;
    /** Error of CloseImpalaOperation, after the statement finished (e.g. expiry). */
    String closeError;
    Map<String, Long> dmlRows; // CloseImpalaOperation result for DML
    /** FetchResults calls answered STILL_EXECUTING before the first page. */
    int stillExecutingFetches;
    /** Delay of each FetchResults call (Impala's fetch_rows_timeout_ms). */
    long fetchDelayMs;
    /**
     * Time the statement runs (GetOperationStatus answers RUNNING until then, CANCELED
     * once cancelled), like an LPSQL procedure batch.
     */
    long runMs;

    Script schema(TColumnDesc... columns) {
      schema = new TTableSchema(Arrays.asList(columns));
      return this;
    }

    Script page(TColumn... columns) {
      TRowSet rows = new TRowSet(0, Collections.emptyList());
      rows.setColumns(Arrays.asList(columns));
      pages.add(rows);
      return this;
    }
  }

  private static final class Operation {
    final Script script;
    int nextPage;
    int stillExecuting;
    final long startedMs = System.currentTimeMillis();
    volatile boolean cancelled;
    Operation(Script script) { this.script = script; }
  }

  final List<TOpenSessionReq> opened = new CopyOnWriteArrayList<>();
  final List<String> statements = new CopyOnWriteArrayList<>();
  /**
   * The confOverlay (query options) of each statement, in the order of 'statements',
   * without fetch_rows_timeout_ms (the loopback sends it with every statement).
   */
  final List<Map<String, String>> overlays = new CopyOnWriteArrayList<>();
  /** fetch_rows_timeout_ms of each statement (null: not sent). */
  final List<String> fetchTimeouts = new CopyOnWriteArrayList<>();
  /** Sessions (1-based, in the order opened) HS2 has expired. */
  private final Set<Integer> expired_ = ConcurrentHashMap.newKeySet();
  /** A query option name ExecuteStatement rejects in a confOverlay, like Impala. */
  volatile String invalidOption;
  /** maxRows of each FetchResults call (pages are served whole, whatever it is). */
  final List<Integer> fetchSizes = new CopyOnWriteArrayList<>();
  final AtomicInteger closedSessions = new AtomicInteger();
  final AtomicInteger closedOperations = new AtomicInteger();
  final AtomicInteger cancelledOperations = new AtomicInteger();
  volatile String openError;
  private final Map<String, Script> scripts_ = new ConcurrentHashMap<>();
  /** Metadata method name (GetTables, ...) -> script. */
  private final Map<String, Script> metadata_ = new ConcurrentHashMap<>();
  /** Metadata method name -> script built from the request (filters by its patterns). */
  private final Map<String, Function<Object, Script>> metadataFns_ =
      new ConcurrentHashMap<>();
  /** Metadata requests received, by method name. */
  final Map<String, List<Object>> metadataRequests = new ConcurrentHashMap<>();
  private final Map<Integer, Operation> operations_ = new ConcurrentHashMap<>();
  private final AtomicInteger nextOperation_ = new AtomicInteger();
  private final TServer server_;
  final int port;

  FakeHs2() throws Exception { this(new TServerSocket(0), null); }

  /**
   * Serves on 'socket' (e.g. a TLS server socket) with 'transports' (e.g. SASL; null:
   * plain).
   */
  FakeHs2(TServerSocket socket, TTransportFactory transports) throws Exception {
    ImpalaHiveServer2Service.Iface iface = (ImpalaHiveServer2Service.Iface)
        Proxy.newProxyInstance(getClass().getClassLoader(),
            new Class<?>[] {ImpalaHiveServer2Service.Iface.class},
            (proxy, method, args) -> call(method.getName(), args));
    port = socket.getServerSocket().getLocalPort();
    TThreadPoolServer.Args serverArgs = new TThreadPoolServer.Args(socket)
        .processor(new ImpalaHiveServer2Service.Processor<>(iface)).minWorkerThreads(2);
    if (transports != null) serverArgs.transportFactory(transports);
    server_ = new TThreadPoolServer(serverArgs);
    Thread t = new Thread(server_::serve, "fake-hs2");
    t.setDaemon(true);
    t.start();
    while (!server_.isServing()) Thread.sleep(10);
  }

  /** Expires all sessions opened so far, as Impala's --idle_session_timeout does. */
  void expireSessions() {
    for (int n = 1; n <= opened.size(); n++) expired_.add(n);
  }

  Script on(String sql) {
    Script script = new Script();
    scripts_.put(sql, script);
    return script;
  }

  /** Script for a metadata call (GetSchemas, GetTables, GetColumns, ...). */
  Script onMetadata(String method) {
    Script script = new Script();
    metadata_.put(method, script);
    return script;
  }

  /** Script for a metadata call, built from each request (e.g. to apply its patterns). */
  void onMetadata(String method, Function<Object, Script> fn) {
    metadataFns_.put(method, fn);
  }

  static TColumn ints(Integer... values) {
    byte[] nulls = new byte[(values.length + 7) / 8];
    List<Integer> list = new ArrayList<>();
    for (int i = 0; i < values.length; i++) {
      if (values[i] == null) nulls[i / 8] |= (byte) (1 << (i % 8));
      list.add(values[i] == null ? 0 : values[i]);
    }
    return TColumn.i32Val(new TI32Column(list, ByteBuffer.wrap(nulls)));
  }

  static TColumn bools(Boolean... values) {
    byte[] nulls = new byte[(values.length + 7) / 8];
    List<Boolean> list = new ArrayList<>();
    for (int i = 0; i < values.length; i++) {
      if (values[i] == null) nulls[i / 8] |= (byte) (1 << (i % 8));
      list.add(values[i] != null && values[i]);
    }
    return TColumn.boolVal(new TBoolColumn(list, ByteBuffer.wrap(nulls)));
  }

  static TColumnDesc column(String name, TTypeId type) {
    return new TColumnDesc(name, new TTypeDesc(Collections.singletonList(
        TTypeEntry.primitiveEntry(new TPrimitiveTypeEntry(type)))), 1);
  }

  static TColumn strings(String... values) {
    byte[] nulls = new byte[(values.length + 7) / 8];
    List<String> list = new ArrayList<>();
    for (int i = 0; i < values.length; i++) {
      if (values[i] == null) nulls[i / 8] |= (byte) (1 << (i % 8));
      list.add(values[i] == null ? "" : values[i]);
    }
    return TColumn.stringVal(new TStringColumn(list, ByteBuffer.wrap(nulls)));
  }

  private static TStatus ok() { return new TStatus(TStatusCode.SUCCESS_STATUS); }

  private static TStatus error(String message) {
    TStatus status = new TStatus(TStatusCode.ERROR_STATUS);
    status.setErrorMessage(message);
    return status;
  }

  private static THandleIdentifier id(int n) {
    ByteBuffer guid = ByteBuffer.allocate(16).putInt(0, n);
    return new THandleIdentifier(guid, ByteBuffer.wrap(new byte[16]));
  }

  private Operation operation(TOperationHandle handle) {
    return operations_.get(handle.getOperationId().bufferForGuid().getInt(0));
  }

  /** The OpenSession request of 'handle' (the last session if unknown). */
  private TOpenSessionReq session(TSessionHandle handle) {
    int n = handle == null ? 0 : -handle.getSessionId().bufferForGuid().getInt(0);
    return n >= 1 && n <= opened.size() ? opened.get(n - 1)
        : opened.get(opened.size() - 1);
  }

  private Script scriptFor(String sql, TOpenSessionReq session) {
    Script script = scripts_.get(sql);
    if (script != null) return script;
    // default: one row (connected user, effective user) of the statement's session
    Map<String, String> conf = session.getConfiguration();
    String effective = conf != null && conf.containsKey(LoopbackSession.DOAS_KEY)
        ? conf.get(LoopbackSession.DOAS_KEY) : session.getUsername();
    return new Script().schema(column("user()", TTypeId.STRING_TYPE),
        column("effective_user()", TTypeId.STRING_TYPE))
        .page(strings("impala/host@REALM"), strings(effective));
  }

  private Object call(String method, Object[] args) throws TException {
    switch (method) {
      case "OpenSession": {
        opened.add((TOpenSessionReq) args[0]);
        if (openError != null) {
          return new TOpenSessionResp(
              error(openError), TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6);
        }
        TOpenSessionResp resp =
            new TOpenSessionResp(ok(), TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6);
        // one handle per session (negative, apart from operation handles)
        resp.setSessionHandle(new TSessionHandle(id(-opened.size())));
        return resp;
      }
      case "ExecuteStatement": {
        TExecuteStatementReq req = (TExecuteStatementReq) args[0];
        String sql = req.getStatement();
        if (expired_.contains(-req.getSessionHandle().getSessionId().bufferForGuid()
            .getInt(0))) {
          return new TExecuteStatementResp(error(
              "Client session expired due to more than 1s of inactivity"));
        }
        statements.add(sql);
        Map<String, String> overlay = req.isSetConfOverlay()
            ? new java.util.HashMap<>(req.getConfOverlay())
            : new java.util.HashMap<String, String>();
        String fetchTimeout = overlay.remove(LoopbackSession.FETCH_ROWS_TIMEOUT);
        fetchTimeouts.add(fetchTimeout == null ? "null" : fetchTimeout);
        overlays.add(overlay);
        if (invalidOption != null && overlay.containsKey(invalidOption)) {
          return new TExecuteStatementResp(
              error("Invalid query option: " + invalidOption));
        }
        // the client sees a TApplicationException, like a broken connection
        if ("break".equals(sql)) throw new TException("connection broken");
        Script script = scriptFor(sql, session(req.getSessionHandle()));
        if (script.executeError != null) {
          return new TExecuteStatementResp(error(script.executeError));
        }
        int n = nextOperation_.incrementAndGet();
        operations_.put(n, new Operation(script));
        TExecuteStatementResp exec = new TExecuteStatementResp(ok());
        exec.setOperationHandle(new TOperationHandle(
            id(n), TOperationType.EXECUTE_STATEMENT, script.schema != null));
        return exec;
      }
      case "GetResultSetMetadata": {
        Operation op =
            operation(((TGetResultSetMetadataReq) args[0]).getOperationHandle());
        if (op.script.expiredMetadataCalls > 0) {
          op.script.expiredMetadataCalls--;
          return new TGetResultSetMetadataResp(
              error("Client session expired due to more than 1s of inactivity"));
        }
        TGetResultSetMetadataResp resp = new TGetResultSetMetadataResp(ok());
        resp.setSchema(op.script.schema);
        return resp;
      }
      case "FetchResults": {
        Operation op = operation(((TFetchResultsReq) args[0]).getOperationHandle());
        fetchSizes.add((int) ((TFetchResultsReq) args[0]).getMaxRows());
        if (op.script.fetchDelayMs > 0) {
          try {
            Thread.sleep(op.script.fetchDelayMs);
          } catch (InterruptedException e) {
            throw new TException(e);
          }
        }
        if (op.stillExecuting++ < op.script.stillExecutingFetches) {
          TFetchResultsResp running =
              new TFetchResultsResp(new TStatus(TStatusCode.STILL_EXECUTING_STATUS));
          running.setHasMoreRows(true);
          return running;
        }
        if (op.script.fetchError != null) {
          return new TFetchResultsResp(error(op.script.fetchError));
        }
        TFetchResultsResp fetch = new TFetchResultsResp(ok());
        if (op.nextPage < op.script.pages.size()) {
          fetch.setResults(op.script.pages.get(op.nextPage++));
        } else {
          fetch.setResults(new TRowSet(0, Collections.emptyList()));
        }
        fetch.setHasMoreRows(op.nextPage < op.script.pages.size());
        return fetch;
      }
      case "GetOperationStatus": {
        Operation op =
            operation(((TGetOperationStatusReq) args[0]).getOperationHandle());
        if (op != null && op.script.statusError != null) {
          return new TGetOperationStatusResp(error(op.script.statusError));
        }
        TGetOperationStatusResp resp = new TGetOperationStatusResp(ok());
        if (op != null && op.cancelled) {
          resp.setOperationState(TOperationState.CANCELED_STATE);
        } else if (op != null
            && System.currentTimeMillis() - op.startedMs < op.script.runMs) {
          resp.setOperationState(TOperationState.RUNNING_STATE);
        } else if (op != null && op.script.operationError != null) {
          resp.setOperationState(TOperationState.ERROR_STATE);
          resp.setErrorMessage(op.script.operationError);
        } else {
          resp.setOperationState(TOperationState.FINISHED_STATE);
        }
        return resp;
      }
      case "CancelOperation": {
        cancelledOperations.incrementAndGet();
        Operation op = operation(((TCancelOperationReq) args[0]).getOperationHandle());
        if (op != null) op.cancelled = true;
        return new TCancelOperationResp(ok());
      }
      case "CloseOperation":
        closedOperations.incrementAndGet();
        return new TCloseOperationResp(ok());
      case "CloseImpalaOperation": {
        closedOperations.incrementAndGet();
        Operation op =
            operation(((TCloseImpalaOperationReq) args[0]).getOperationHandle());
        if (op != null && op.script.closeError != null) {
          return new TCloseImpalaOperationResp(error(op.script.closeError));
        }
        TCloseImpalaOperationResp resp = new TCloseImpalaOperationResp(ok());
        if (op != null && op.script.dmlRows != null) {
          resp.setDml_result(new TDmlResult(op.script.dmlRows));
        }
        return resp;
      }
      case "CloseSession":
        closedSessions.incrementAndGet();
        return new TCloseSessionResp(ok());
      case "GetSchemas":
      case "GetTables":
      case "GetColumns":
      case "GetTableTypes":
      case "GetTypeInfo":
      case "GetPrimaryKeys":
      case "GetCrossReference":
        return metadataCall(method, args[0]);
      default:
        throw new TException("fake HS2 does not implement " + method);
    }
  }

  /** Starts a scripted metadata operation; the response type matches the method. */
  private Object metadataCall(String method, Object request) throws TException {
    metadataRequests.computeIfAbsent(method, m -> new CopyOnWriteArrayList<>())
        .add(request);
    Function<Object, Script> fn = metadataFns_.get(method);
    Script script = fn != null ? fn.apply(request) : metadata_.get(method);
    if (script == null) script = new Script().schema(column("X", TTypeId.STRING_TYPE));
    TStatus status = script.executeError != null ? error(script.executeError) : ok();
    TOperationHandle handle = null;
    if (script.executeError == null) {
      int n = nextOperation_.incrementAndGet();
      operations_.put(n, new Operation(script));
      handle = new TOperationHandle(id(n), TOperationType.EXECUTE_STATEMENT, true);
    }
    try {
      Object resp =
          Class.forName("org.apache.hive.service.rpc.thrift.T" + method + "Resp")
              .getConstructor(TStatus.class).newInstance(status);
      if (handle != null) {
        resp.getClass().getMethod("setOperationHandle", TOperationHandle.class)
            .invoke(resp, handle);
      }
      return resp;
    } catch (ReflectiveOperationException e) {
      throw new TException(e);
    }
  }

  @Override
  public void close() { server_.stop(); }
}
