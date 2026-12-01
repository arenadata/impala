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
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.annotations.VisibleForTesting;

/**
 * Prepared statements by random handle. A query is started when it is prepared (Impala
 * knows the result schema only once a statement runs); that first result is kept and
 * handed to the first execution, later executions run the query again (as in Kyuubi).
 * A kept result not used within the cached-result TTL is discarded (the statement stays,
 * its next execution runs the query); handles idle longer than the idle TTL are dropped.
 * A kept result holds a loopback session: when a user has none left, the oldest kept
 * result of that user is discarded ({@link #discardOldestCached}).
 */
final class PreparedRegistry implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(PreparedRegistry.class);

  static final class Prepared {
    final String id;
    final String owner;
    final String sql;
    final boolean isQuery;
    final Schema schema;
    /**
     * The client's session state version when the statement was prepared (-1: no
     * state); a kept result is stale if the state changed since.
     */
    final long stateVersion;
    private Pending pending_;
    private volatile long lastUseMs_ = System.currentTimeMillis();

    Prepared(String id, String owner, String sql, boolean isQuery, Schema schema,
        StartedStatement cached, long stateVersion) {
      this.id = id;
      this.stateVersion = stateVersion;
      this.owner = owner;
      this.sql = sql;
      this.isQuery = isQuery;
      this.schema = schema;
      long now = System.currentTimeMillis();
      if (cached == null) {
        pending_ = Pending.NONE;
      } else if (cached.isFinished()) {
        pending_ = Pending.ranAtPrepare(cached.updateCount, now);
      } else {
        pending_ = Pending.cached(cached, now);
      }
    }

    /** The pending work; reset to none. */
    synchronized Pending takePending() {
      Pending pending = pending_;
      pending_ = Pending.NONE;
      return pending;
    }

    synchronized void setPending(Pending pending) { pending_ = pending; }

    /** Takes a result started at prepare time if it is older than 'cutoffMs'. */
    private synchronized StartedStatement takeCachedOlderThan(long cutoffMs) {
      if (pending_.kind != Pending.Kind.CACHED || pending_.atMs > cutoffMs) return null;
      return takePending().cached;
    }

    /** When the kept result was started, or Long.MAX_VALUE if there is none. */
    private synchronized long cachedSinceMs() {
      return pending_.kind == Pending.Kind.CACHED ? pending_.atMs : Long.MAX_VALUE;
    }

    void touch() { lastUseMs_ = System.currentTimeMillis(); }
  }

  /** Pending work of a prepared statement; taken (and reset to NONE) by an execution. */
  static final class Pending {
    /**
     * CACHED: a query started at prepare time; UPDATE_RAN: an update just ran through
     * DoPut; RAN_AT_PREPARE: a statement taken for a query turned out to have no result
     * set, so it already ran when it was prepared.
     */
    enum Kind { NONE, CACHED, UPDATE_RAN, RAN_AT_PREPARE }

    static final Pending NONE = new Pending(Kind.NONE, null, 0, -1);

    final Kind kind;
    /** The result started at prepare time (CACHED), else null. */
    final StartedStatement cached;
    /** When the result was started, the update ran or the statement was prepared. */
    final long atMs;
    /** RAN_AT_PREPARE: rows the statement modified (-1: unknown). */
    final long updateCount;

    private Pending(Kind kind, StartedStatement cached, long atMs, long updateCount) {
      this.kind = kind;
      this.cached = cached;
      this.atMs = atMs;
      this.updateCount = updateCount;
    }

    static Pending cached(StartedStatement cached, long atMs) {
      return new Pending(Kind.CACHED, cached, atMs, -1);
    }

    static Pending updateRan(long atMs) {
      return new Pending(Kind.UPDATE_RAN, null, atMs, -1);
    }

    static Pending ranAtPrepare(long updateCount, long atMs) {
      return new Pending(Kind.RAN_AT_PREPARE, null, atMs, updateCount);
    }
  }

  /** What GetFlightInfo of a prepared statement does. */
  enum Execution { USE_CACHED, EMPTY_RESULT, RUN }

  /**
   * The Arrow Flight SQL JDBC driver (DBeaver; 19.x) runs an update with DoPut and then
   * also asks for its result with GetFlightInfo, right away, in the same execute(). That
   * request must not run the statement again (DDL would fail, DML would be applied
   * twice). The protocol does not mark it, so only a GetFlightInfo from a gRPC Java
   * client within this window after the update gets an empty result; any other
   * execution runs the statement (ADBC executing an update twice inserts twice).
   */
  static final long UPDATE_RESULT_WINDOW_MS = 2_000;

  static Execution nextExecution(Pending pending, boolean isQuery, boolean javaClient,
      long nowMs) {
    switch (pending.kind) {
      case CACHED:
        return Execution.USE_CACHED;
      case RAN_AT_PREPARE:
        // it already ran: its (empty) result, not a second run
        return Execution.EMPTY_RESULT;
      case UPDATE_RAN:
        return !isQuery && javaClient && nowMs - pending.atMs <= UPDATE_RESULT_WINDOW_MS
            ? Execution.EMPTY_RESULT : Execution.RUN;
      default:
        return Execution.RUN;
    }
  }

  private final Map<String, Prepared> prepared_ = new ConcurrentHashMap<>();
  private final Consumer<StartedStatement> discard_;
  private final long cachedTtlMs_;
  private final long idleTtlMs_;
  private final ScheduledExecutorService reaper_;

  /** 'discard' cancels and closes an unused started statement, releases its session. */
  PreparedRegistry(Consumer<StartedStatement> discard, long cachedTtlMs, long idleTtlMs) {
    discard_ = discard;
    cachedTtlMs_ = cachedTtlMs;
    idleTtlMs_ = idleTtlMs;
    reaper_ = Executors.newSingleThreadScheduledExecutor(r -> {
      Thread t = new Thread(r, "flight-sql-prepared-reaper");
      t.setDaemon(true);
      return t;
    });
    long period = Math.max(1000, Math.min(30000, cachedTtlMs / 4));
    reaper_.scheduleWithFixedDelay(() -> expire(System.currentTimeMillis()), period,
        period, TimeUnit.MILLISECONDS);
  }

  String register(String owner, String sql, boolean isQuery, Schema schema,
      StartedStatement cached) {
    return register(owner, sql, isQuery, schema, cached, -1);
  }

  String register(String owner, String sql, boolean isQuery, Schema schema,
      StartedStatement cached, long stateVersion) {
    String id = UUID.randomUUID().toString();
    prepared_.put(id,
        new Prepared(id, owner, sql, isQuery, schema, cached, stateVersion));
    return id;
  }

  /** Prepared statement 'id' of 'owner', or null (unknown, expired, someone else's). */
  Prepared get(String id, String owner) {
    Prepared p = prepared_.get(id);
    if (p == null || !p.owner.equals(owner)) return null;
    p.touch();
    return p;
  }

  /** Removes a prepared statement, discards its unused result; false if not found. */
  boolean close(String id, String owner) {
    Prepared p = get(id, owner);
    if (p == null || !prepared_.remove(id, p)) return false;
    discardQuietly(p.takePending().cached);
    return true;
  }

  /**
   * Discards the oldest result kept for an unexecuted prepared query of 'owner' (null: of
   * any user), which frees its loopback session; false if there is none.
   */
  boolean discardOldestCached(String owner) {
    while (true) {
      Prepared oldest = null;
      long oldestMs = Long.MAX_VALUE;
      for (Prepared p : prepared_.values()) {
        if (owner != null && !p.owner.equals(owner)) continue;
        long since = p.cachedSinceMs();
        if (since < oldestMs) {
          oldest = p;
          oldestMs = since;
        }
      }
      if (oldest == null) return false;
      // null if an execution took it meanwhile: look again
      StartedStatement s = oldest.takeCachedOlderThan(oldestMs);
      if (s != null) {
        LOG.info("{} has no loopback session left, stopping the result of an unexecuted "
            + "prepared Flight SQL query", owner);
        discardQuietly(s);
        return true;
      }
    }
  }

  /** Discards kept results older than the cached TTL and drops idle handles. */
  @VisibleForTesting
  int expire(long nowMs) {
    int n = 0;
    for (Prepared p : new ArrayList<>(prepared_.values())) {
      if (nowMs - p.lastUseMs_ >= idleTtlMs_ && prepared_.remove(p.id, p)) {
        LOG.info("Flight SQL prepared statement of {} idle, dropping it", p.owner);
        discardQuietly(p.takePending().cached);
        n++;
      } else {
        StartedStatement old = p.takeCachedOlderThan(nowMs - cachedTtlMs_);
        if (old != null) {
          LOG.info("Prepared Flight SQL query of {} not executed within {} s, "
              + "stopping it", p.owner, cachedTtlMs_ / 1000);
          discardQuietly(old);
          n++;
        }
      }
    }
    return n;
  }

  private void discardQuietly(StartedStatement s) {
    if (s == null) return;
    try {
      discard_.accept(s);
    } catch (RuntimeException e) {
      LOG.debug("Discarding a prepared result failed: {}", e.toString());
    }
  }

  @VisibleForTesting
  int size() { return prepared_.size(); }

  @Override
  public void close() {
    reaper_.shutdownNow();
    List<Prepared> all = new ArrayList<>(prepared_.values());
    prepared_.clear();
    for (Prepared p : all) discardQuietly(p.takePending().cached);
  }
}
