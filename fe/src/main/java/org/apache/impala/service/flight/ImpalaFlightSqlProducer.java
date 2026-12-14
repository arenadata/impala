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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.regex.Pattern;

import org.apache.arrow.flight.BackpressureStrategy;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.CancelFlightInfoRequest;
import org.apache.arrow.flight.CancelStatus;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.PollInfo;
import org.apache.arrow.flight.PutResult;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.SchemaResult;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.sql.NoOpFlightSqlProducer;
import org.apache.arrow.flight.sql.SqlInfoBuilder;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionClosePreparedStatementRequest;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionCreatePreparedStatementRequest;
import org.apache.arrow.flight.sql.impl.FlightSql.ActionCreatePreparedStatementResult;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetCatalogs;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetCrossReference;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetDbSchemas;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetExportedKeys;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetImportedKeys;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetPrimaryKeys;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetSqlInfo;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetTableTypes;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetTables;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetXdbcTypeInfo;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandPreparedStatementQuery;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandPreparedStatementUpdate;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementQuery;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandStatementUpdate;
import org.apache.arrow.flight.sql.impl.FlightSql.DoPutUpdateResult;
import org.apache.arrow.flight.sql.impl.FlightSql.SqlNullOrdering;
import org.apache.arrow.flight.sql.impl.FlightSql.SqlOuterJoinsSupportLevel;
import org.apache.arrow.flight.sql.impl.FlightSql.SqlSupportedCaseSensitivity;
import org.apache.arrow.flight.sql.impl.FlightSql.SqlSupportedGroupBy;
import org.apache.arrow.flight.sql.impl.FlightSql.SqlSupportedSubqueries;
import org.apache.arrow.flight.sql.impl.FlightSql.SqlSupportedTransaction;
import org.apache.arrow.flight.sql.impl.FlightSql.SqlSupportedUnions;
import org.apache.arrow.flight.sql.impl.FlightSql.TicketStatementQuery;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.OutOfMemoryException;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hive.service.rpc.thrift.TFetchResultsResp;
import org.apache.hive.service.rpc.thrift.TOperationHandle;
import org.apache.hive.service.rpc.thrift.TRowSet;
import org.apache.impala.shaded.flight.com.google.protobuf.Any;
import org.apache.impala.shaded.flight.com.google.protobuf.ByteString;
import org.apache.impala.shaded.flight.com.google.protobuf.InvalidProtocolBufferException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.annotations.VisibleForTesting;

/**
 * Flight SQL producer of the coordinator endpoint: GetSqlInfo, statements (queries via
 * GetFlightInfo + DoGet, updates via DoPut), cancel, and metadata (catalogs, schemas,
 * tables with schemas, table types, keys, XDBC type info), run as the caller on the HS2
 * loopback, and parameterless prepared statements.
 *
 * Statements run on pooled HS2 sessions of the caller. Session state (USE, SET, UNSET) is
 * kept per Flight SQL client in {@link ClientStates} and applied to each statement: query
 * options as its confOverlay, the database by bringing the borrowed session to it. So
 * one client's state never reaches another client's statements. Clients without a bearer
 * token have no state: their USE / SET / UNSET are rejected.
 */
public class ImpalaFlightSqlProducer extends NoOpFlightSqlProducer {
  private static final Logger LOG =
      LoggerFactory.getLogger(ImpalaFlightSqlProducer.class);

  /** Arrow version bundled in impala-arrow-flight (java/shaded-deps/arrow-flight). */
  static final String ARROW_VERSION = "16.0.0";
  private static final Schema EMPTY_SCHEMA = new Schema(Collections.emptyList());
  /** Impala keywords beyond SQL-92 (SQL_KEYWORDS). */
  private static final String[] IMPALA_KEYWORDS = {"CACHED", "COMPUTE", "FORMAT",
      "INCREMENTAL", "INVALIDATE", "KUDU", "LOCATION", "METADATA", "OVERWRITE",
      "PARQUET", "PARTITIONED", "REFRESH", "STATS", "STORED", "TBLPROPERTIES",
      "UNCACHED", "UPSERT"};
  // Impala's error messages start with the exception name (possibly after a line such
  // as "Query 1 failed:"); matched at line starts only, so that table names or values
  // in a message (cancelled_orders) do not count
  private static final Pattern CLIENT_ERROR =
      Pattern.compile("^(AnalysisException|ParseException):", Pattern.MULTILINE);
  private static final Pattern AUTHORIZATION_ERROR =
      Pattern.compile("^AuthorizationException:", Pattern.MULTILINE);
  private static final Pattern CANCELLED =
      Pattern.compile("^Cancelled\\b", Pattern.MULTILINE);

  /** Rows of a statement's first HS2 fetch (later fetches: sized by row width). */
  static final int FIRST_FETCH_ROWS = 128;

  private final SqlInfoBuilder sqlInfo_;
  /** Ids sqlInfo_ has values for (null: unknown, not filtered). */
  private final Set<Integer> sqlInfoIds_;
  private final LoopbackSessions sessions_;
  private final QueryRegistry queries_;
  private final PreparedRegistry prepared_;
  private final ClientStates clients_;
  private final BufferAllocator allocator_;
  private final int fetchRows_;
  /** Target size of an Arrow batch and of an HS2 fetch (FlightSqlConfig). */
  private final long batchBytes_;
  private final long fetchBytes_;
  /** Longest wait for a slow client to take the next batch. */
  private final long clientWaitMs_;

  public ImpalaFlightSqlProducer(String impalaVersion, LoopbackSessions sessions,
      QueryRegistry queries, PreparedRegistry prepared, BufferAllocator allocator,
      int fetchRows, long batchBytes, long fetchBytes, long clientWaitMs,
      ClientStates clients) {
    sessions_ = sessions;
    queries_ = queries;
    prepared_ = prepared;
    allocator_ = allocator;
    fetchRows_ = fetchRows;
    batchBytes_ = batchBytes;
    fetchBytes_ = fetchBytes;
    clientWaitMs_ = clientWaitMs;
    clients_ = clients;
    sqlInfo_ = new SqlInfoBuilder()
        .withFlightSqlServerName("Impala")
        .withFlightSqlServerVersion(impalaVersion)
        .withFlightSqlServerArrowVersion(ARROW_VERSION)
        .withFlightSqlServerReadOnly(false)
        .withFlightSqlServerSql(true)
        .withFlightSqlServerSubstrait(false)
        .withFlightSqlServerTransaction(
            SqlSupportedTransaction.SQL_SUPPORTED_TRANSACTION_NONE)
        .withFlightSqlServerCancel(true)
        .withSqlIdentifierQuoteChar("`")
        // Impala lower-cases identifiers, quoted or not, and compares them ignoring case
        .withSqlIdentifierCase(SqlSupportedCaseSensitivity.SQL_CASE_SENSITIVITY_LOWERCASE)
        .withSqlQuotedIdentifierCase(
            SqlSupportedCaseSensitivity.SQL_CASE_SENSITIVITY_CASE_INSENSITIVE)
        // NULLs sort as the largest values (last ascending, first descending)
        .withSqlNullOrdering(SqlNullOrdering.SQL_NULLS_SORTED_HIGH)
        .withSqlDdlCatalog(false)
        .withSqlDdlSchema(true)
        .withSqlDdlTable(true)
        .withSqlAllTablesAreSelectable(false)
        .withSqlSchemaTerm("database")
        .withSqlCatalogTerm("")
        .withSqlProcedureTerm("")
        .withSqlSearchStringEscape("\\")
        .withSqlSupportsColumnAliasing(true)
        .withSqlNullPlusNullIsNull(true)
        .withSqlSupportsExpressionsInOrderBy(true)
        .withSqlSupportsNonNullableColumns(true)
        .withSqlTransactionsSupported(false)
        // What ODBC tools check before they build SQL (joins, GROUP BY and subqueries
        // decide what Power Query and BI tools push down): the Arrow Flight SQL ODBC
        // driver reports "not supported" for each one missing here (Microsoft Query
        // refuses a data source without table correlation names). An alias may equal
        // the table name.
        .withSqlSupportsTableCorrelationNames(true)
        .withSqlSupportsDifferentTableCorrelationNames(false)
        .withSqlOuterJoinSupportLevel(SqlOuterJoinsSupportLevel.SQL_FULL_OUTER_JOINS)
        .withSqlSupportedGroupBy(SqlSupportedGroupBy.SQL_GROUP_BY_UNRELATED)
        .withSqlSubQueriesSupported(SqlSupportedSubqueries.SQL_SUBQUERIES_IN_COMPARISONS,
            SqlSupportedSubqueries.SQL_SUBQUERIES_IN_EXISTS,
            SqlSupportedSubqueries.SQL_SUBQUERIES_IN_INS)
        .withSqlSupportedUnions(
            SqlSupportedUnions.SQL_UNION, SqlSupportedUnions.SQL_UNION_ALL)
        .withSqlSupportsOrderByUnrelated(true)
        // Hive Metastore's identifier limit. Without a schema name length the ODBC driver
        // reports 0, which ODBC 2 tools (Microsoft Query) read as "no schemas" and then
        // leave the database out of the table names they write (Impala: "Could not
        // resolve table reference")
        .withSqlDbSchemaNameLength(MAX_IDENTIFIER_LENGTH)
        .withSqlMaxTableNameLength(MAX_IDENTIFIER_LENGTH)
        .withSqlMaxColumnNameLength(MAX_IDENTIFIER_LENGTH)
        .withSqlKeywords(IMPALA_KEYWORDS);
    sqlInfoIds_ = sqlInfoIds(sqlInfo_);
  }

  // ------------------------------------------------------------------------ SqlInfo

  @Override
  public FlightInfo getFlightInfoSqlInfo(CommandGetSqlInfo request, CallContext context,
      FlightDescriptor descriptor) {
    // The descriptor command is the packed CommandGetSqlInfo; DoGet with it as the
    // ticket is dispatched back to getStreamSqlInfo().
    Ticket ticket = new Ticket(descriptor.getCommand());
    return new FlightInfo(Schemas.GET_SQL_INFO_SCHEMA, descriptor,
        Collections.singletonList(new FlightEndpoint(ticket)), -1, -1);
  }

  @Override
  public void getStreamSqlInfo(CommandGetSqlInfo command, CallContext context,
      ServerStreamListener listener) {
    // SqlInfoBuilder fails with an NPE on ids it has no value for: those are left out,
    // as the protocol allows; an empty list asks for all
    List<Integer> ids = command.getInfoList();
    if (!ids.isEmpty() && sqlInfoIds_ != null) {
      List<Integer> known = new ArrayList<>();
      for (Integer id : ids) {
        if (sqlInfoIds_.contains(id)) known.add(id);
      }
      if (known.isEmpty()) {
        try (BufferAllocator child =
                 allocator_.newChildAllocator("flight-sql-info", 0, Long.MAX_VALUE);
             VectorSchemaRoot root =
                 VectorSchemaRoot.create(Schemas.GET_SQL_INFO_SCHEMA, child)) {
          listener.start(root);
          listener.completed();
        }
        return;
      }
      ids = known;
    }
    sqlInfo_.send(ids, listener);
  }

  /** The SqlInfo ids 'builder' has values for; null if Arrow's class changed. */
  @VisibleForTesting
  @SuppressWarnings("unchecked")
  static Set<Integer> sqlInfoIds(SqlInfoBuilder builder) {
    try {
      java.lang.reflect.Field providers =
          SqlInfoBuilder.class.getDeclaredField("providers");
      providers.setAccessible(true);
      return new HashSet<>(((Map<Integer, ?>) providers.get(builder)).keySet());
    } catch (ReflectiveOperationException | RuntimeException e) {
      LOG.warn("Cannot read the SqlInfo ids of Arrow's SqlInfoBuilder ({}): requests for "
          + "ids without a value fail", e.toString());
      return null;
    }
  }

  /**
   * PollFlightInfo (e.g. ADBC incremental execution): GetFlightInfo returns as soon as
   * the statement is planned, so the first poll is already final. The statement runs
   * once, as with GetFlightInfo, and the answer has no descriptor to poll again
   * ("complete") and progress 1.0. (Arrow's default does the same without progress.)
   */
  @Override
  public PollInfo pollFlightInfo(CallContext context, FlightDescriptor descriptor) {
    return new PollInfo(getFlightInfo(context, descriptor), null, 1.0, null);
  }

  // --------------------------------------------------------------------- statements

  /**
   * Starts the statement and returns its schema with a ticket. Statements without a
   * result set (DDL, DML) run to completion here; their stream is empty.
   */
  @Override
  public FlightInfo getFlightInfoStatement(CommandStatementQuery command,
      CallContext context, FlightDescriptor descriptor) {
    String user = context.peerIdentity();
    return register(user, start(user, clientState(context), command.getQuery(),
        context::isCancelled), descriptor);
  }

  /** The session state of the calling client; null if it has none (no bearer token). */
  private ClientStates.State clientState(CallContext context) {
    ClientTokenMiddleware token = context.getMiddleware(ClientTokenMiddleware.KEY);
    return token == null ? null : clients_.get(token.bearerToken);
  }

  /**
   * The session change 'sql' makes, or null; INVALID_ARGUMENT for one that cannot be
   * read, or (if 'state' is null) for a client without a session.
   */
  private static FlightSqlStatements.SessionStatement sessionStatement(String sql,
      ClientStates.State state) {
    FlightSqlStatements.SessionStatement change;
    try {
      change = FlightSqlStatements.sessionStatement(sql);
    } catch (FlightSqlStatements.SessionSyntaxException e) {
      throw CallStatus.INVALID_ARGUMENT.withDescription(e.getMessage())
          .toRuntimeException();
    }
    if (change != null && state == null) {
      throw CallStatus.INVALID_ARGUMENT
          .withDescription(FlightSqlStatements.needsClientSession(sql))
          .toRuntimeException();
    }
    return change;
  }

  /**
   * Applies a session change to the client's state. USE runs on a loopback session (so
   * Impala checks the database), SET is checked by running SET (which lists the options)
   * with the option; the state changes only if they succeed.
   */
  private void applySessionChange(String user, ClientStates.State state,
      FlightSqlStatements.SessionStatement change) {
    switch (change.kind) {
      case USE:
        try {
          // not in the client's current database first: it may be the one gone
          onSession(user, state, false, session -> {
            session.useDatabase(change.name);
            state.setDatabase(session.database());
            sessions_.release(session);
            return null;
          });
        } catch (LoopbackException e) {
          throw clientError(e);
        }
        break;
      case SET:
        if (change.value.isEmpty()) {
          state.removeOption(change.name);
          break;
        }
        try {
          onSession(user, state, true, session -> {
            // Impala checks the overlay before running anything; SET lists the options
            // (no planning, no admission)
            TOperationHandle op = session.execute("set",
                Collections.singletonMap(change.name, change.value));
            closeQuietly(session, op);
            sessions_.release(session);
            return null;
          });
        } catch (LoopbackException e) {
          throw clientError(e);
        }
        state.setOption(change.name, change.value);
        break;
      case UNSET:
        state.removeOption(change.name);
        break;
      default: // UNSET_ALL
        state.clearOptions();
    }
    LOG.debug("Flight SQL session change of {}: {}", user, change);
  }

  /** A rejected USE / SET is the client's error, unless the loopback broke. */
  private static FlightRuntimeException clientError(LoopbackException e) {
    if (e.isBroken()) return flightError(e);
    FlightRuntimeException mapped = flightError(e);
    if (mapped.status().code() != FlightStatusCode.INTERNAL) {
      return mapped;
    }
    return CallStatus.INVALID_ARGUMENT.withDescription(e.getMessage()).withCause(e)
        .toRuntimeException();
  }

  /**
   * Starts 'sql' as 'user'. With a result set the statement is left running for its
   * DoGet; without one (DDL, DML) it runs to completion (cancelled if 'cancelled' says
   * the caller is gone) and the session is released. A procedure batch (LPSQL / T-SQL)
   * runs to the end first: its result schema is known only then (Impala's
   * GetResultSetMetadata would block that long, past the loopback's socket timeout and
   * without noticing a caller that is gone), and its errors are the client's.
   */
  private StartedStatement start(String user, ClientStates.State state, String sql,
      BooleanSupplier cancelled) {
    FlightSqlStatements.SessionStatement change = sessionStatement(sql, state);
    if (change != null) {
      applySessionChange(user, state, change);
      return StartedStatement.finished(EMPTY_SCHEMA, -1);
    }
    boolean procedure = FlightSqlStatements.isProcedure(sql);
    try {
      return onSession(user, state, true, session -> {
        TOperationHandle op = session.execute(sql, options(state));
        try {
          if (procedure) session.waitForCompletion(op, cancelled);
          if (op.isHasResultSet()) {
            // handed over with the session
            return new StartedStatement(session, op,
                HiveRowSetConverter.arrowSchema(session.resultSchema(op)));
          }
          if (!procedure) session.waitForCompletion(op, cancelled);
        } catch (LoopbackSession.SessionExpiredException e) {
          closeQuietly(session, op);
          // a procedure or a statement without a result set may have run (in part); a
          // query has no effect and is repeated on a new session (onSession)
          if (procedure || !op.isHasResultSet()) throw ranBeforeExpiry(e);
          throw e;
        } catch (LoopbackException | RuntimeException e) {
          closeQuietly(session, op);
          throw e;
        }
        return StartedStatement.finished(EMPTY_SCHEMA, closeFinished(session, op));
      });
    } catch (LoopbackException e) {
      throw procedure ? clientError(e) : flightError(e);
    } catch (RuntimeException e) {
      throw flightError(e);
    }
  }

  /**
   * The error of an update: as in start(), a procedure batch's errors (e.g. "Unknown
   * procedure", a procedure owned by another user) are the client's.
   */
  private static FlightRuntimeException updateError(String sql, Exception e) {
    if (e instanceof LoopbackException && FlightSqlStatements.isProcedure(sql)) {
      return clientError((LoopbackException) e);
    }
    return flightError(e);
  }

  /** Registers a started statement for its DoGet; returns its FlightInfo. */
  private FlightInfo register(String user, StartedStatement s,
      FlightDescriptor descriptor) {
    String id = queries_.register(user, s.session, s.operation, s.schema);
    return new FlightInfo(s.schema, descriptor,
        Collections.singletonList(new FlightEndpoint(ticket(id))), -1, -1);
  }

  /** Runs an update as 'user'; returns the rows modified (-1 for DDL). */
  private long runUpdate(String user, ClientStates.State state, String sql,
      BooleanSupplier cancelled) throws LoopbackException {
    FlightSqlStatements.SessionStatement change = sessionStatement(sql, state);
    if (change != null) {
      applySessionChange(user, state, change);
      return -1;
    }
    return onSession(user, state, true, session -> {
      TOperationHandle op = session.execute(sql, options(state));
      try {
        session.waitForCompletion(op, cancelled);
      } catch (LoopbackSession.SessionExpiredException e) {
        closeQuietly(session, op);
        throw ranBeforeExpiry(e);
      } catch (LoopbackException | RuntimeException e) {
        closeQuietly(session, op);
        throw e;
      }
      return closeFinished(session, op);
    });
  }

  /**
   * HS2 expired the session while the statement ran: it may have run (in part), so it
   * is not repeated on a new session (onSession) but fails.
   */
  private static LoopbackException ranBeforeExpiry(
      LoopbackSession.SessionExpiredException e) {
    return new LoopbackException("The Impala session expired after the statement was "
        + "started, it is not run again: " + e.getMessage(), true, e);
  }

  /**
   * Closes a statement that has finished and releases its session; returns the rows it
   * modified (-1: unknown). The statement has run: a failure here (e.g. HS2 expired the
   * session) only loses its row count, it does not fail the statement.
   */
  private long closeFinished(LoopbackSession session, TOperationHandle op) {
    return closeFinished(sessions_, session, () -> session.closeOperation(op));
  }

  /** Closes a finished statement: its row count, or a failure (LoopbackException). */
  @FunctionalInterface
  interface RowCount {
    long close() throws LoopbackException;
  }

  /**
   * closeFinished with the close call given ('close'): nothing escapes, so the caller
   * (onSession) does not release the session a second time.
   */
  @VisibleForTesting
  static long closeFinished(LoopbackSessions sessions, LoopbackSession session,
      RowCount close) {
    try {
      return close.close();
    } catch (LoopbackException | RuntimeException e) {
      LOG.warn("Closing a finished Flight SQL statement failed, its row count is "
          + "unknown: {}",
          e instanceof LoopbackException ? e.getMessage() : e.toString());
      return -1;
    } finally {
      sessions.release(session);
    }
  }

  /** Cancels and closes an unused started statement and releases its session. */
  static void discard(LoopbackSessions sessions, StartedStatement s) {
    if (s == null || s.session == null) return;
    try {
      if (s.operation != null) {
        s.session.cancel(s.operation);
        s.session.closeOperation(s.operation);
      }
    } catch (LoopbackException e) {
      LOG.debug("Closing an unused Flight SQL statement failed: {}", e.getMessage());
    } finally {
      sessions.release(s.session);
    }
  }

  /**
   * Schema of a query: Impala plans statements only when it runs them, so a query is
   * started and closed again. Other statements are not run (no side effects): empty
   * schema.
   */
  @Override
  public SchemaResult getSchemaStatement(CommandStatementQuery command,
      CallContext context, FlightDescriptor descriptor) {
    ClientStates.State state = clientState(context);
    sessionStatement(command.getQuery(), state); // rejects what cannot run
    if (!FlightSqlStatements.isQuery(command.getQuery())) {
      return new SchemaResult(EMPTY_SCHEMA);
    }
    try {
      return new SchemaResult(onSession(context.peerIdentity(), state, true, session -> {
        TOperationHandle op = session.execute(command.getQuery(), options(state));
        Schema schema;
        try {
          schema = op.isHasResultSet()
              ? HiveRowSetConverter.arrowSchema(session.resultSchema(op))
              : EMPTY_SCHEMA;
          session.cancel(op);
        } finally {
          closeQuietly(session, op);
        }
        sessions_.release(session);
        return schema;
      }));
    } catch (LoopbackException | RuntimeException e) {
      throw flightError(e);
    }
  }

  @Override
  public void getStreamStatement(TicketStatementQuery ticket, CallContext context,
      ServerStreamListener listener) {
    QueryRegistry.Query q =
        queries_.take(ticket.getStatementHandle().toStringUtf8(), context.peerIdentity());
    if (q == null) {
      listener.error(CallStatus.NOT_FOUND
          .withDescription("Unknown, expired or already fetched Flight SQL ticket")
          .toRuntimeException());
      return;
    }
    BackpressureStrategy backpressure =
        new BackpressureStrategy.CallbackBackpressureStrategy();
    backpressure.register(listener);
    try (BufferAllocator child =
             allocator_.newChildAllocator("flight-sql-" + q.id, 0, Long.MAX_VALUE);
         VectorSchemaRoot root = VectorSchemaRoot.create(q.schema, child)) {
      listener.start(root);
      // statements without a result set have no operation: an empty, complete stream
      boolean complete = q.operation == null;
      // the row width is unknown before the first page: start small, so that wide rows
      // (MBs each) never come as fetchRows rows at once onto the JVM heap; the next
      // fetch is sized from the first page (narrow rows: back to fetchRows)
      int maxRows = Math.min(fetchRows_, FIRST_FETCH_ROWS);
      // the client went away, or cancelled the statement with CancelFlightInfo
      BooleanSupplier stop = () -> listener.isCancelled() || q.isCancelRequested();
      while (!complete) {
        if (stop.getAsBoolean()) {
          LOG.info("Flight SQL stream {} of {} cancelled by the client", q.id, q.owner);
          q.session.cancel(q.operation);
          if (!listener.isCancelled()) {
            listener.error(CallStatus.CANCELLED
                .withDescription("Statement cancelled (CancelFlightInfo)")
                .toRuntimeException());
          }
          return;
        }
        TFetchResultsResp fetch = q.session.fetch(q.operation, maxRows, stop);
        TRowSet rowSet = fetch.getResults();
        int rows = HiveRowSetConverter.rowCount(rowSet);
        // wide rows: the page goes out as several batches of about batchBytes_
        long bytes = 0;
        for (int from = 0; from < rows;) {
          int to = HiveRowSetConverter.sliceEnd(rowSet, from, batchBytes_);
          HiveRowSetConverter.fill(root, rowSet, from, to);
          bytes += bufferBytes(root);
          if (!send(q, listener, backpressure)) return;
          from = to;
        }
        // as many rows as fit in fetchBytes_ next time (wide rows: fewer on the heap)
        if (rows > 0) maxRows = nextFetchRows(bytes, rows, fetchBytes_, fetchRows_);
        // a fetch can return no rows while more are coming (fetch_rows_timeout_ms)
        complete = !fetch.isHasMoreRows();
      }
      if (!listener.isCancelled()) listener.completed();
    } catch (OutOfMemoryException e) {
      // even a batch of a few rows does not fit next to the other streams' batches;
      // UNAVAILABLE (retry later): Arrow 16 has no RESOURCE_EXHAUSTED
      if (!listener.isCancelled()) {
        listener.error(CallStatus.UNAVAILABLE.withDescription(
            "The result does not fit in the Flight SQL memory limit ("
                + FlightSqlConfig.MEMORY_LIMIT_FLAG + "): " + e.getMessage())
            .withCause(e).toRuntimeException());
      }
    } catch (LoopbackException | RuntimeException e) {
      if (!listener.isCancelled()) listener.error(flightError(e));
    } finally {
      queries_.finish(q);
    }
  }

  /**
   * Sends the batch in the listener's root once the client is ready. False if the
   * stream stopped instead (client gone, too slow, error): the statement is cancelled
   * and the client, if still there, gets an error, never a complete stream.
   */
  private boolean send(QueryRegistry.Query q, ServerStreamListener listener,
      BackpressureStrategy backpressure) {
    BackpressureStrategy.WaitResult wait =
        awaitReady(listener, backpressure, clientWaitMs_, q::isCancelRequested);
    if (wait == BackpressureStrategy.WaitResult.READY) {
      listener.putNext();
      return true;
    }
    LOG.info("Flight SQL stream {} of {} stopped: {}{}", q.id, q.owner, wait,
        q.isCancelRequested() ? " (CancelFlightInfo)" : "");
    q.session.cancel(q.operation);
    if (listener.isCancelled()) return false;
    if (q.isCancelRequested()) {
      listener.error(CallStatus.CANCELLED
          .withDescription("Statement cancelled (CancelFlightInfo)")
          .toRuntimeException());
    } else if (wait != BackpressureStrategy.WaitResult.CANCELLED) {
      listener.error((wait == BackpressureStrategy.WaitResult.TIMEOUT
          ? CallStatus.TIMED_OUT.withDescription("The client did not read the result for "
              + clientWaitMs_ / 1000 + " s; statement cancelled")
          : CallStatus.INTERNAL.withDescription("Result stream stopped (" + wait
              + "); statement cancelled")).toRuntimeException());
    }
    return false;
  }

  /** How often awaitReady looks at the client's readiness itself. */
  static final long READY_POLL_MS = 50;

  /**
   * Waits until the client can take the next batch (READY), is gone or 'cancelRequested'
   * says the statement was cancelled with CancelFlightInfo (CANCELLED), or has not read
   * for 'timeoutMs' (TIMEOUT). Arrow's waitForListener looks at isReady() again
   * only when gRPC's onReady callback wakes it, but gRPC delivers that callback on the
   * call's serialized executor, behind this very DoGet: a stream whose client fell behind
   * once (more than gRPC's outbound buffer, e.g. a few rows of 1 MiB) then waited out
   * the whole timeout while the client was reading. isReady() itself is the transport's
   * live state, so it is polled as well.
   */
  static BackpressureStrategy.WaitResult awaitReady(ServerStreamListener listener,
      BackpressureStrategy backpressure, long timeoutMs,
      BooleanSupplier cancelRequested) {
    long deadline = System.currentTimeMillis() + timeoutMs;
    while (true) {
      if (listener.isCancelled() || cancelRequested.getAsBoolean()) {
        return BackpressureStrategy.WaitResult.CANCELLED;
      }
      if (listener.isReady()) return BackpressureStrategy.WaitResult.READY;
      long left = deadline - System.currentTimeMillis();
      if (left <= 0) return BackpressureStrategy.WaitResult.TIMEOUT;
      // > 0: waitForListener(0) would wait without a limit
      BackpressureStrategy.WaitResult wait =
          backpressure.waitForListener(Math.max(1, Math.min(left, READY_POLL_MS)));
      if (wait != BackpressureStrategy.WaitResult.TIMEOUT) return wait;
    }
  }

  /** Bytes of the root's current batch. */
  private static long bufferBytes(VectorSchemaRoot root) {
    long bytes = 0;
    for (FieldVector v : root.getFieldVectors()) {
      bytes += v.getBufferSize();
    }
    return bytes;
  }

  /**
   * Rows to ask for next: as many as fit in 'fetchBytes' at the size of the rows just
   * fetched ('bytes' for 'rows'), between 1 and 'maxRows'.
   */
  static int nextFetchRows(long bytes, int rows, long fetchBytes, int maxRows) {
    long perRow = Math.max(1, bytes / Math.max(1, rows));
    return (int) Math.max(1, Math.min(maxRows, fetchBytes / perRow));
  }

  /**
   * Runs an update (DDL / DML) and reports the rows modified (-1 for DDL). The client
   * stream is not read: CommandStatementUpdate carries no parameters, and the Arrow Java
   * client waits for the result without closing its side.
   */
  @Override
  public Runnable acceptPutStatement(CommandStatementUpdate command, CallContext context,
      FlightStream flightStream, StreamListener<PutResult> ackStream) {
    return () -> {
      try {
        sendUpdateCount(ackStream, runUpdate(context.peerIdentity(),
            clientState(context), command.getQuery(), context::isCancelled));
      } catch (LoopbackException | RuntimeException e) {
        ackStream.onError(updateError(command.getQuery(), e));
      }
    };
  }

  /**
   * Cancels a statement: one not fetched yet right away (CANCELLED), one being streamed
   * by its DoGet at its next check, within fetch_rows_timeout_ms (CANCELLING; the stream
   * ends with CANCELLED).
   */
  @Override
  public void cancelFlightInfo(CancelFlightInfoRequest request, CallContext context,
      StreamListener<CancelStatus> listener) {
    try {
      QueryRegistry.CancelResult result = QueryRegistry.CancelResult.NOT_FOUND;
      for (FlightEndpoint endpoint : request.getInfo().getEndpoints()) {
        String id = ticketId(endpoint.getTicket());
        if (id != null) result = queries_.cancel(id, context.peerIdentity());
        if (result != QueryRegistry.CancelResult.NOT_FOUND) break;
      }
      switch (result) {
        case CANCELLED:
          listener.onNext(CancelStatus.CANCELLED);
          break;
        case CANCELLING:
          listener.onNext(CancelStatus.CANCELLING);
          break;
        default:
          listener.onNext(CancelStatus.NOT_CANCELLABLE);
      }
      listener.onCompleted();
    } catch (RuntimeException e) {
      listener.onError(flightError(e));
    }
  }

  // ------------------------------------------------------------ prepared statements
  //
  // The Arrow Flight SQL JDBC driver (DBeaver) runs every statement as a prepared
  // statement and takes the update path when the dataset schema is empty. Impala knows a
  // result schema only once a statement runs, so queries start at prepare time and the
  // first execution gets that result; other statements run only when executed (as in
  // Kyuubi). A procedure batch (LPSQL / T-SQL) is started at prepare time like a query:
  // its schema exists only once it has run, and without one the JDBC driver would take
  // the update path and drop its rows. So preparing a CALL / EXEC / block (alone or with
  // DROP PROCEDURE) runs it, even if the statement is never executed (a client that wants
  // only the schema without running it uses GetSchema). As it has run by then, it is
  // never run again in place of that run: not for an update, not after USE / SET, and not
  // when its kept result was discarded (its first execution fails instead). Each later
  // execution of the prepared statement runs the whole batch again: a DROP PROCEDURE in
  // it then fails, an INSERT in a block adds its rows again. A batch with CREATE
  // PROCEDURE has no other statements (the parser rejects them), and a batch that only
  // drops procedures is an update: neither is run at prepare time, both run on each
  // execution. No parameters.

  @Override
  public void createPreparedStatement(ActionCreatePreparedStatementRequest request,
      CallContext context, StreamListener<Result> listener) {
    try {
      String user = context.peerIdentity();
      String sql = request.getQuery();
      ClientStates.State state = clientState(context);
      // USE / SET / UNSET run when executed; rejected now if they cannot run at all
      sessionStatement(sql, state);
      // before the query starts: a USE / SET after this makes its result stale
      long stateVersion = state == null ? -1 : state.version();
      StartedStatement cached =
          FlightSqlStatements.isQuery(sql) || FlightSqlStatements.runsAtPrepare(sql)
              ? start(user, state, sql, context::isCancelled) : null;
      // a statement without a result set has already run: it is an update from now on,
      // and its next execution reports that run instead of running it again
      boolean isQuery = cached != null && !cached.isFinished();
      Schema schema = cached != null ? cached.schema : EMPTY_SCHEMA;
      String id = prepared_.register(user, sql, isQuery, schema, cached, stateVersion);
      ActionCreatePreparedStatementResult result =
          ActionCreatePreparedStatementResult.newBuilder()
              .setPreparedStatementHandle(ByteString.copyFromUtf8(id))
              .setDatasetSchema(ByteString.copyFrom(schema.serializeAsMessage()))
              .setParameterSchema(ByteString.copyFrom(EMPTY_SCHEMA.serializeAsMessage()))
              .build();
      listener.onNext(new Result(Any.pack(result).toByteArray()));
      listener.onCompleted();
    } catch (RuntimeException e) {
      listener.onError(flightError(e));
    }
  }

  @Override
  public void closePreparedStatement(ActionClosePreparedStatementRequest request,
      CallContext context, StreamListener<Result> listener) {
    // unknown or already closed handles are fine to close
    prepared_.close(request.getPreparedStatementHandle().toStringUtf8(),
        context.peerIdentity());
    listener.onCompleted();
  }

  private PreparedRegistry.Prepared prepared(ByteString handle, CallContext context) {
    PreparedRegistry.Prepared p =
        prepared_.get(handle.toStringUtf8(), context.peerIdentity());
    if (p == null) {
      throw CallStatus.NOT_FOUND
          .withDescription("Unknown or expired Flight SQL prepared statement")
          .toRuntimeException();
    }
    return p;
  }

  @Override
  public FlightInfo getFlightInfoPreparedStatement(CommandPreparedStatementQuery command,
      CallContext context, FlightDescriptor descriptor) {
    PreparedRegistry.Prepared p = prepared(command.getPreparedStatementHandle(), context);
    PreparedRegistry.Pending pending = p.takePending();
    StartedStatement started;
    long now = System.currentTimeMillis();
    switch (PreparedRegistry.nextExecution(pending)) {
      case USE_CACHED: {
        ClientStates.State state = clientState(context);
        if (!p.procedure && state != null && state.version() != p.stateVersion) {
          // USE / SET since the prepare: that result ran with the old state (a procedure
          // batch has run already: its result is taken, it is not run twice)
          discard(sessions_, pending.cached);
          started = start(p.owner, state, p.sql, context::isCancelled);
        } else {
          started = pending.cached;
        }
        break;
      }
      case EMPTY_RESULT:
        // a statement that ran when it was prepared: empty result, not run again
        LOG.info("Flight SQL prepared statement of {} not run again: it ran {} ms ago "
            + "({})", p.owner, now - pending.atMs, pending.kind);
        started = new StartedStatement(null, null, EMPTY_SCHEMA);
        break;
      case RESULT_EXPIRED:
        // running it again would repeat its changes
        LOG.info("Flight SQL prepared procedure of {} not run again: it ran {} ms ago, "
            + "its result was discarded", p.owner, now - pending.atMs);
        throw CallStatus.NOT_FOUND.withDescription("The procedure batch ran when it was "
            + "prepared, but its result was discarded before this execution (not "
            + "executed in time, or no loopback session left). It was not run again; "
            + "executing this statement again runs the batch a second time.")
            .toRuntimeException();
      default:
        started = start(p.owner, clientState(context), p.sql, context::isCancelled);
    }
    return register(p.owner, started, descriptor);
  }

  @Override
  public SchemaResult getSchemaPreparedStatement(CommandPreparedStatementQuery command,
      CallContext context, FlightDescriptor descriptor) {
    return new SchemaResult(
        prepared(command.getPreparedStatementHandle(), context).schema);
  }

  /** Update through a prepared statement (DDL / DML, or a query sent as update). */
  @Override
  public Runnable acceptPutPreparedStatementUpdate(
      CommandPreparedStatementUpdate command, CallContext context,
      FlightStream flightStream, StreamListener<PutResult> ackStream) {
    return () -> {
      String sql = null;
      try {
        // the prepared path completes the client stream: reading it does not block
        rejectParameters(flightStream);
        PreparedRegistry.Prepared p =
            prepared(command.getPreparedStatementHandle(), context);
        sql = p.sql;
        PreparedRegistry.Pending pending = p.takePending();
        long rows;
        if (pending.kind == PreparedRegistry.Pending.Kind.RAN_AT_PREPARE) {
          // it ran when it was prepared: report that run, do not run it twice
          rows = pending.updateCount;
        } else if (p.procedure && pending.kind == PreparedRegistry.Pending.Kind.CACHED) {
          // a procedure batch ran to its end when it was prepared: report that run
          rows = closeFinished(pending.cached.session, pending.cached.operation);
        } else if (pending.kind == PreparedRegistry.Pending.Kind.EXPIRED) {
          // it ran when it was prepared, only its unread result was discarded
          rows = -1;
        } else {
          // a query sent through the update path: its prepare-time result is not needed
          discard(sessions_, pending.cached);
          rows = runUpdate(p.owner, clientState(context), p.sql, context::isCancelled);
        }
        sendUpdateCount(ackStream, rows);
      } catch (LoopbackException | RuntimeException e) {
        ackStream.onError(updateError(sql, e));
      }
    };
  }

  /** Binds parameters: only an empty parameter set is accepted. */
  @Override
  public Runnable acceptPutPreparedStatementQuery(
      CommandPreparedStatementQuery command, CallContext context,
      FlightStream flightStream, StreamListener<PutResult> ackStream) {
    return () -> {
      try {
        rejectParameters(flightStream);
        prepared(command.getPreparedStatementHandle(), context);
        ackStream.onCompleted();
      } catch (RuntimeException e) {
        ackStream.onError(flightError(e));
      }
    };
  }

  private static void rejectParameters(FlightStream stream) {
    while (stream.next()) {
      if (stream.getRoot().getRowCount() > 0) {
        throw CallStatus.INVALID_ARGUMENT
            .withDescription("Query parameters are not supported by Impala's Flight SQL")
            .toRuntimeException();
      }
    }
  }

  // ----------------------------------------------------------------------- metadata

  /** Runs a metadata request on the caller's loopback session, row by row. */
  @FunctionalInterface
  private interface Collector {
    void collect(LoopbackSession session, BufferAllocator allocator,
        BooleanSupplier cancelled, LoopbackSession.RowSink sink) throws LoopbackException;
  }

  private static Collector hs2(LoopbackSession.MetadataCall call, int fetchRows) {
    return (session, allocator, cancelled, sink) ->
        session.metadata(call, allocator, fetchRows, cancelled, sink);
  }

  /**
   * 'typeInfo' plus a DECIMAL row when it has none: Impala's GetTypeInfo leaves DECIMAL
   * out (its default DECIMAL type is the wildcard decimal, which is not "supported"), so
   * JDBC getTypeInfo() would not list it although every DECIMAL column reports it.
   */
  private static Collector withDecimalTypeInfo(Collector typeInfo) {
    return (session, allocator, cancelled, sink) -> {
      boolean[] seen = {false};
      typeInfo.collect(session, allocator, cancelled, row -> {
        if ("DECIMAL".equals(row.get("type_name"))) seen[0] = true;
        sink.accept(row);
      });
      if (!seen[0]) sink.accept(DECIMAL_TYPE_INFO);
    };
  }

  /** Longest database, table and column name in the Hive Metastore. */
  private static final int MAX_IDENTIFIER_LENGTH = 128;

  /** Impala's largest DECIMAL precision and scale (ScalarType.MAX_PRECISION). */
  private static final int MAX_DECIMAL_PRECISION = 38;

  /** The DECIMAL row of the type info, by the HS2 GetTypeInfo column names. */
  private static final Map<String, Object> DECIMAL_TYPE_INFO;
  static {
    Map<String, Object> row = new HashMap<>();
    row.put("type_name", "DECIMAL");
    row.put("data_type", java.sql.Types.DECIMAL);
    row.put("precision", MAX_DECIMAL_PRECISION);
    row.put("create_params", "precision,scale");
    row.put("nullable", java.sql.DatabaseMetaData.typeNullable);
    row.put("case_sensitive", false);
    row.put("searchable", java.sql.DatabaseMetaData.typeSearchable);
    row.put("unsigned_attribute", false);
    row.put("fixed_prec_scale", false);
    row.put("auto_increment", false);
    row.put("minimum_scale", 0);
    row.put("maximum_scale", MAX_DECIMAL_PRECISION);
    row.put("num_prec_radix", 10);
    DECIMAL_TYPE_INFO = Collections.unmodifiableMap(row);
  }

  /** Impala has no catalogs: only no catalog or "" matches. */
  private static boolean otherCatalog(boolean hasCatalog, String catalog) {
    return hasCatalog && !catalog.isEmpty();
  }

  /** Metadata tickets are the packed command itself: DoGet runs it (stateless). */
  private static FlightInfo metadataInfo(Schema schema, FlightDescriptor descriptor) {
    return new FlightInfo(schema, descriptor, Collections.singletonList(
        new FlightEndpoint(new Ticket(descriptor.getCommand()))), -1, -1);
  }

  /** Rows of a metadata batch (catalogs are usually far smaller than one batch). */
  static final int METADATA_BATCH_ROWS = 1024;

  /**
   * Runs 'rows' (and first 'columns' for table schemas, may be null) as the caller and
   * streams the result in batches of METADATA_BATCH_ROWS rows of 'schema', as they come
   * from HS2; stops when the client cancels. 'rows' null: empty result without HS2.
   */
  private void streamMetadata(CallContext context, ServerStreamListener listener,
      Schema schema, FlightMetadata.Sources sources, Collector rows, Collector columns) {
    BackpressureStrategy backpressure =
        new BackpressureStrategy.CallbackBackpressureStrategy();
    backpressure.register(listener);
    try (BufferAllocator child =
             allocator_.newChildAllocator("flight-sql-metadata", 0, Long.MAX_VALUE);
         VectorSchemaRoot root = VectorSchemaRoot.create(schema, child)) {
      listener.start(root);
      if (rows != null) {
        onSession(context.peerIdentity(), clientState(context), true, session -> {
          Map<String, byte[]> tableSchemas = Collections.emptyMap();
          if (columns != null) {
            FlightMetadata.TableSchemas t = new FlightMetadata.TableSchemas();
            columns.collect(session, child, listener::isCancelled, t::add);
            tableSchemas = t.build();
          }
          MetadataBatches batches =
              new MetadataBatches(root, listener, backpressure, sources, tableSchemas);
          try {
            rows.collect(session, child, listener::isCancelled, batches::add);
          } catch (LoopbackSession.SessionExpiredException e) {
            // rows were sent already: not repeated on a new session
            if (batches.sent) throw new LoopbackException(e.getMessage(), true, e);
            throw e;
          }
          batches.flush();
          sessions_.release(session);
          return null;
        });
      }
      if (!listener.isCancelled()) listener.completed();
    } catch (LoopbackException | RuntimeException e) {
      if (!listener.isCancelled()) listener.error(flightError(e));
    }
  }

  /** Metadata rows on their way to the client, METADATA_BATCH_ROWS at a time. */
  private final class MetadataBatches {
    private final VectorSchemaRoot root_;
    private final ServerStreamListener listener_;
    private final BackpressureStrategy backpressure_;
    private final FlightMetadata.Sources sources_;
    private final Map<String, byte[]> tableSchemas_;
    private final List<Map<String, Object>> pending_ = new ArrayList<>();
    boolean sent;

    MetadataBatches(VectorSchemaRoot root, ServerStreamListener listener,
        BackpressureStrategy backpressure, FlightMetadata.Sources sources,
        Map<String, byte[]> tableSchemas) {
      root_ = root;
      listener_ = listener;
      backpressure_ = backpressure;
      sources_ = sources;
      tableSchemas_ = tableSchemas;
    }

    void add(Map<String, Object> row) {
      pending_.add(row);
      if (pending_.size() >= METADATA_BATCH_ROWS) flush();
    }

    /** Sends the pending rows; throws if the client is gone or too slow. */
    void flush() {
      if (pending_.isEmpty()) return;
      FlightMetadata.fill(root_, pending_, sources_, tableSchemas_);
      pending_.clear();
      BackpressureStrategy.WaitResult wait =
          // metadata tickets are not registered: no CancelFlightInfo for them
          awaitReady(listener_, backpressure_, clientWaitMs_, () -> false);
      if (wait != BackpressureStrategy.WaitResult.READY) {
        throw (wait == BackpressureStrategy.WaitResult.TIMEOUT
            ? CallStatus.TIMED_OUT.withDescription("The client did not read the "
                + "metadata for " + clientWaitMs_ / 1000 + " s")
            : CallStatus.CANCELLED.withDescription("Metadata stream stopped (" + wait
                + ")")).toRuntimeException();
      }
      listener_.putNext();
      sent = true;
    }
  }

  @Override
  public FlightInfo getFlightInfoCatalogs(CommandGetCatalogs request, CallContext context,
      FlightDescriptor descriptor) {
    return metadataInfo(Schemas.GET_CATALOGS_SCHEMA, descriptor);
  }

  @Override
  public void getStreamCatalogs(CallContext context, ServerStreamListener listener) {
    // Impala has no catalogs
    streamMetadata(context, listener, Schemas.GET_CATALOGS_SCHEMA,
        new FlightMetadata.Sources(), null, null);
  }

  @Override
  public FlightInfo getFlightInfoSchemas(CommandGetDbSchemas request, CallContext context,
      FlightDescriptor descriptor) {
    return metadataInfo(Schemas.GET_SCHEMAS_SCHEMA, descriptor);
  }

  @Override
  public void getStreamSchemas(CommandGetDbSchemas command, CallContext context,
      ServerStreamListener listener) {
    Collector rows = otherCatalog(command.hasCatalog(), command.getCatalog()) ? null
        : hs2(LoopbackSession.schemas(command.hasDbSchemaFilterPattern()
            ? command.getDbSchemaFilterPattern() : null), fetchRows_);
    streamMetadata(context, listener, Schemas.GET_SCHEMAS_SCHEMA, FlightMetadata.SCHEMAS,
        rows, null);
  }

  @Override
  public FlightInfo getFlightInfoTables(CommandGetTables request, CallContext context,
      FlightDescriptor descriptor) {
    return metadataInfo(request.getIncludeSchema() ? Schemas.GET_TABLES_SCHEMA
        : Schemas.GET_TABLES_SCHEMA_NO_SCHEMA, descriptor);
  }

  @Override
  public void getStreamTables(CommandGetTables command, CallContext context,
      ServerStreamListener listener) {
    String schema = command.hasDbSchemaFilterPattern()
        ? command.getDbSchemaFilterPattern() : null;
    String table = command.hasTableNameFilterPattern()
        ? command.getTableNameFilterPattern() : null;
    boolean other = otherCatalog(command.hasCatalog(), command.getCatalog());
    Collector rows = other ? null : hs2(LoopbackSession.tables(schema, table,
        new ArrayList<>(command.getTableTypesList())), fetchRows_);
    Collector columns = other || !command.getIncludeSchema() ? null
        : hs2(LoopbackSession.columns(schema, table), fetchRows_);
    streamMetadata(context, listener, command.getIncludeSchema()
        ? Schemas.GET_TABLES_SCHEMA : Schemas.GET_TABLES_SCHEMA_NO_SCHEMA,
        FlightMetadata.TABLES, rows, columns);
  }

  @Override
  public FlightInfo getFlightInfoTableTypes(CommandGetTableTypes request,
      CallContext context, FlightDescriptor descriptor) {
    return metadataInfo(Schemas.GET_TABLE_TYPES_SCHEMA, descriptor);
  }

  @Override
  public void getStreamTableTypes(CallContext context, ServerStreamListener listener) {
    streamMetadata(context, listener, Schemas.GET_TABLE_TYPES_SCHEMA,
        FlightMetadata.TABLE_TYPES, hs2(LoopbackSession.tableTypes(), fetchRows_), null);
  }

  @Override
  public FlightInfo getFlightInfoPrimaryKeys(CommandGetPrimaryKeys request,
      CallContext context, FlightDescriptor descriptor) {
    return metadataInfo(Schemas.GET_PRIMARY_KEYS_SCHEMA, descriptor);
  }

  @Override
  public void getStreamPrimaryKeys(CommandGetPrimaryKeys command, CallContext context,
      ServerStreamListener listener) {
    Collector rows = otherCatalog(command.hasCatalog(), command.getCatalog()) ? null
        : hs2(LoopbackSession.primaryKeys(
            command.hasDbSchema() ? command.getDbSchema() : null, command.getTable()),
            fetchRows_);
    streamMetadata(context, listener, Schemas.GET_PRIMARY_KEYS_SCHEMA,
        FlightMetadata.PRIMARY_KEYS, rows, null);
  }

  @Override
  public FlightInfo getFlightInfoExportedKeys(CommandGetExportedKeys request,
      CallContext context, FlightDescriptor descriptor) {
    return metadataInfo(Schemas.GET_EXPORTED_KEYS_SCHEMA, descriptor);
  }

  /** Foreign keys referencing the table: the table is the parent side. */
  @Override
  public void getStreamExportedKeys(CommandGetExportedKeys command, CallContext context,
      ServerStreamListener listener) {
    Collector rows = otherCatalog(command.hasCatalog(), command.getCatalog()) ? null
        : hs2(LoopbackSession.crossReference(
            command.hasDbSchema() ? command.getDbSchema() : null, command.getTable(),
            null, null), fetchRows_);
    streamMetadata(context, listener, Schemas.GET_EXPORTED_KEYS_SCHEMA,
        FlightMetadata.FOREIGN_KEYS, rows, null);
  }

  @Override
  public FlightInfo getFlightInfoImportedKeys(CommandGetImportedKeys request,
      CallContext context, FlightDescriptor descriptor) {
    return metadataInfo(Schemas.GET_IMPORTED_KEYS_SCHEMA, descriptor);
  }

  /** Foreign keys of the table: the table is the foreign side. */
  @Override
  public void getStreamImportedKeys(CommandGetImportedKeys command, CallContext context,
      ServerStreamListener listener) {
    Collector rows = otherCatalog(command.hasCatalog(), command.getCatalog()) ? null
        : hs2(LoopbackSession.crossReference(null, null,
            command.hasDbSchema() ? command.getDbSchema() : null, command.getTable()),
            fetchRows_);
    streamMetadata(context, listener, Schemas.GET_IMPORTED_KEYS_SCHEMA,
        FlightMetadata.FOREIGN_KEYS, rows, null);
  }

  @Override
  public FlightInfo getFlightInfoCrossReference(CommandGetCrossReference request,
      CallContext context, FlightDescriptor descriptor) {
    return metadataInfo(Schemas.GET_CROSS_REFERENCE_SCHEMA, descriptor);
  }

  @Override
  public void getStreamCrossReference(CommandGetCrossReference command,
      CallContext context, ServerStreamListener listener) {
    boolean other = otherCatalog(command.hasPkCatalog(), command.getPkCatalog())
        || otherCatalog(command.hasFkCatalog(), command.getFkCatalog());
    Collector rows = other ? null : hs2(LoopbackSession.crossReference(
        command.hasPkDbSchema() ? command.getPkDbSchema() : null, command.getPkTable(),
        command.hasFkDbSchema() ? command.getFkDbSchema() : null, command.getFkTable()),
        fetchRows_);
    streamMetadata(context, listener, Schemas.GET_CROSS_REFERENCE_SCHEMA,
        FlightMetadata.FOREIGN_KEYS, rows, null);
  }

  @Override
  public FlightInfo getFlightInfoTypeInfo(CommandGetXdbcTypeInfo request,
      CallContext context, FlightDescriptor descriptor) {
    return metadataInfo(Schemas.GET_TYPE_INFO_SCHEMA, descriptor);
  }

  @Override
  public void getStreamTypeInfo(CommandGetXdbcTypeInfo command, CallContext context,
      ServerStreamListener listener) {
    Collector all = withDecimalTypeInfo(hs2(LoopbackSession.typeInfo(), fetchRows_));
    Collector rows = !command.hasDataType() ? all
        : (session, allocator, cancelled, sink) -> all.collect(session, allocator,
            cancelled, row -> {
              Object type = row.get("data_type");
              if (type instanceof Number
                  && ((Number) type).intValue() == command.getDataType()) {
                sink.accept(row);
              }
            });
    streamMetadata(context, listener, Schemas.GET_TYPE_INFO_SCHEMA,
        FlightMetadata.TYPE_INFO, rows, null);
  }

  // ------------------------------------------------------------------------ helpers

  /** Work on a borrowed loopback session; it gives the session back when it succeeds. */
  @FunctionalInterface
  private interface SessionWork<T> {
    T run(LoopbackSession session) throws LoopbackException;
  }

  /**
   * Runs 'work' on a session of 'user' (in the client's database unless
   * 'applyDatabase' is false). HS2 expires idle sessions (--idle_session_timeout): an
   * expired pooled session is dropped and the work repeated once on a new session, as
   * nothing ran on it. 'work' releases (or hands over) the session when it succeeds; if
   * it fails, the session is released here.
   */
  private <T> T onSession(String user, ClientStates.State state, boolean applyDatabase,
      SessionWork<T> work) throws LoopbackException {
    for (int attempt = 0; ; attempt++) {
      LoopbackSession session = borrow(user, state, applyDatabase);
      try {
        return work.run(session);
      } catch (LoopbackSession.SessionExpiredException e) {
        sessions_.release(session);
        if (attempt > 0) throw e;
        dropIdleAfterExpiry(user);
      } catch (LoopbackException | RuntimeException e) {
        sessions_.release(session);
        throw e;
      }
    }
  }

  /**
   * A loopback session of 'user', in the client's database ('state', or "default"
   * without one) if 'applyDatabase'. With none left, sessions are freed oldest first:
   * results kept for unexecuted prepared queries, then started statements whose DoGet
   * has not come for a while (of the user, or of anyone at the total limit). If the
   * client's database cannot be used any more (dropped), the client is back in
   * "default" and this call fails once.
   */
  private LoopbackSession borrow(String user, ClientStates.State state,
      boolean applyDatabase) {
    for (int attempt = 0; ; attempt++) {
      LoopbackSession session = fromPool(user);
      if (!applyDatabase) return session;
      String database = state == null ? null : state.database();
      try {
        session.ensureDatabase(
            database == null ? LoopbackSession.DEFAULT_DATABASE : database);
        return session;
      } catch (LoopbackSession.SessionExpiredException e) {
        sessions_.release(session);
        if (attempt > 0) throw flightError(e);
        dropIdleAfterExpiry(user);
      } catch (LoopbackException e) {
        sessions_.release(session);
        if (database == null || e.isBroken()
            || !e.getMessage().contains("Database does not exist")) {
          // e.g. a catalog or authorization error: the database stays the client's, as
          // falling back would run unqualified names against other tables
          throw flightError(e);
        }
        state.clearDatabase(database);
        throw CallStatus.INVALID_ARGUMENT.withDescription("The current database "
            + database + " does not exist any more, so the session is back in default: "
            + e.getMessage()).withCause(e).toRuntimeException();
      }
    }
  }

  /**
   * HS2 expired a pooled session of 'user': the user's other idle sessions are as old,
   * so they are closed too and the retry gets a new session.
   */
  private void dropIdleAfterExpiry(String user) {
    int closed = sessions_.closeIdle(user);
    LOG.info("HS2 loopback session of {} expired; closed {} more idle, using a new one",
        user, closed);
  }

  private LoopbackSession fromPool(String user) {
    while (true) {
      try {
        return sessions_.borrow(user);
      } catch (LoopbackSessions.TooManySessionsException e) {
        // a kept prepared result is cheaper to give up (it runs again when executed)
        // than an unfetched statement, whose client loses the result
        String owner = e.total ? null : user;
        if (!prepared_.discardOldestCached(owner)
            && !queries_.discardOldest(owner, System.currentTimeMillis())) {
          throw flightError(e);
        }
      } catch (LoopbackException e) {
        throw flightError(e);
      }
    }
  }

  /** Closes 'op' (null: nothing); the session stays borrowed. */
  private static void closeQuietly(LoopbackSession session, TOperationHandle op) {
    if (op == null) return;
    try {
      session.closeOperation(op);
    } catch (LoopbackException e) {
      LOG.debug("Closing a Flight SQL statement failed: {}", e.getMessage());
    }
  }

  /** The client's query options for a statement's confOverlay (none without state). */
  private static Map<String, String> options(ClientStates.State state) {
    return state == null ? Collections.<String, String>emptyMap() : state.options();
  }

  private static Ticket ticket(String id) {
    TicketStatementQuery query = TicketStatementQuery.newBuilder()
        .setStatementHandle(ByteString.copyFromUtf8(id)).build();
    return new Ticket(Any.pack(query).toByteArray());
  }

  private static String ticketId(Ticket ticket) {
    try {
      Any any = Any.parseFrom(ticket.getBytes());
      if (!any.is(TicketStatementQuery.class)) return null;
      return any.unpack(TicketStatementQuery.class).getStatementHandle().toStringUtf8();
    } catch (InvalidProtocolBufferException e) {
      return null;
    }
  }

  /**
   * Sends the update count; an unknown count (-1: DDL, ...) is sent as 0, as JDBC's
   * executeUpdate does for statements that return nothing. The Arrow Flight SQL JDBC
   * driver treats -1 as "a result set follows": it then fails (prepared executeUpdate:
   * NullPointerException) or, since 19.0.0, retries and so runs the statement again.
   */
  private void sendUpdateCount(StreamListener<PutResult> ackStream, long rows) {
    byte[] bytes = DoPutUpdateResult.newBuilder().setRecordCount(Math.max(rows, 0L))
        .build().toByteArray();
    try (ArrowBuf buffer = allocator_.buffer(bytes.length)) {
      buffer.writeBytes(bytes);
      ackStream.onNext(PutResult.metadata(buffer));
    }
    ackStream.onCompleted();
  }

  /**
   * Flight error for a failed call, by Impala's error text: analysis and parse errors are
   * the client's (INVALID_ARGUMENT), authorization errors UNAUTHORIZED, cancelled
   * statements CANCELLED, too many sessions UNAVAILABLE (retry later), others INTERNAL.
   */
  static FlightRuntimeException flightError(Exception e) {
    if (e instanceof FlightRuntimeException) return (FlightRuntimeException) e;
    String message = e.getMessage() == null ? e.toString() : e.getMessage();
    CallStatus status;
    if (e instanceof LoopbackSessions.TooManySessionsException) {
      status = CallStatus.UNAVAILABLE;
    } else if (CLIENT_ERROR.matcher(message).find()) {
      status = CallStatus.INVALID_ARGUMENT;
    } else if (AUTHORIZATION_ERROR.matcher(message).find()) {
      status = CallStatus.UNAUTHORIZED;
    } else if (CANCELLED.matcher(message).find()) {
      status = CallStatus.CANCELLED;
    } else {
      status = CallStatus.INTERNAL;
    }
    return status.withDescription(message).withCause(e).toRuntimeException();
  }
}
