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

import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hive.service.rpc.thrift.TOperationHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.annotations.VisibleForTesting;

/**
 * Statements started by GetFlightInfo, by random ticket id, until their DoGet ends. A
 * statement holds its loopback session until it is fetched, cancelled or expires (not
 * fetched within the ticket TTL); then the operation is closed and the session goes back
 * to the pool. When a session limit is hit, a statement not fetched for longer than the
 * reclaim time can be given up earlier ({@link #discardOldest}). A statement whose DoGet
 * is running stays registered (taken), so that CancelFlightInfo can stop it
 * ({@link #cancel}).
 */
final class QueryRegistry implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(QueryRegistry.class);

  static final class Query {
    final String id;
    final String owner;
    /** null for statements that already finished (no result set). */
    final LoopbackSession session;
    final TOperationHandle operation;
    final Schema schema;
    final long createdMs = System.currentTimeMillis();
    /** Creation order (createdMs can be equal for statements started together). */
    final long seq = SEQ.incrementAndGet();
    /** Set by whoever uses the session: DoGet, cancel, expiry or reclaim (only one). */
    private final java.util.concurrent.atomic.AtomicBoolean taken_ =
        new java.util.concurrent.atomic.AtomicBoolean();
    /** CancelFlightInfo during the DoGet: the stream stops at its next check. */
    private volatile boolean cancelRequested_;

    private boolean claim() { return taken_.compareAndSet(false, true); }
    boolean isTaken() { return taken_.get(); }
    boolean isCancelRequested() { return cancelRequested_; }

    Query(String id, String owner, LoopbackSession session, TOperationHandle operation,
        Schema schema) {
      this.id = id;
      this.owner = owner;
      this.session = session;
      this.operation = operation;
      this.schema = schema;
    }
  }

  private static final java.util.concurrent.atomic.AtomicLong SEQ =
      new java.util.concurrent.atomic.AtomicLong();

  private final Map<String, Query> queries_ = new ConcurrentHashMap<>();
  private final LoopbackSessions sessions_;
  private final long ttlMs_;
  private final long reclaimMs_;
  private final ScheduledExecutorService reaper_;

  QueryRegistry(LoopbackSessions sessions, long ttlMs, long reclaimMs) {
    sessions_ = sessions;
    ttlMs_ = ttlMs;
    reclaimMs_ = reclaimMs;
    reaper_ = Executors.newSingleThreadScheduledExecutor(r -> {
      Thread t = new Thread(r, "flight-sql-ticket-reaper");
      t.setDaemon(true);
      return t;
    });
    long period = Math.max(1000, Math.min(30000, ttlMs / 4));
    // an exception escaping a scheduled task would cancel all its later runs
    reaper_.scheduleWithFixedDelay(() -> {
      try {
        expire(System.currentTimeMillis());
      } catch (Throwable t) {
        LOG.warn("Flight SQL ticket cleanup failed, it runs again in {} ms", period, t);
      }
    }, period, period, TimeUnit.MILLISECONDS);
  }

  /** Registers a statement; returns its ticket id. */
  String register(String owner, LoopbackSession session, TOperationHandle operation,
      Schema schema) {
    String id = UUID.randomUUID().toString();
    queries_.put(id, new Query(id, owner, session, operation, schema));
    return id;
  }

  /**
   * Takes the statement for 'id' for its DoGet if it belongs to 'owner'; null otherwise
   * (unknown, expired, already taken, or someone else's - not distinguished). It stays
   * registered until {@link #finish}.
   */
  Query take(String id, String owner) {
    Query q = queries_.get(id);
    if (q == null || !q.owner.equals(owner) || !q.claim()) return null;
    return q;
  }

  /** What {@link #cancel} did. */
  enum CancelResult { NOT_FOUND, CANCELLED, CANCELLING }

  /**
   * Cancels the statement for 'id' of 'owner': one not fetched yet is cancelled and
   * closed (CANCELLED); one being streamed is marked, and its DoGet cancels it at its
   * next check (CANCELLING: it uses the session, which takes one call at a time).
   */
  CancelResult cancel(String id, String owner) {
    Query q = queries_.get(id);
    if (q == null || !q.owner.equals(owner)) return CancelResult.NOT_FOUND;
    if (q.claim()) {
      queries_.remove(id, q);
      cancelAndFinish(q);
      return CancelResult.CANCELLED;
    }
    if (!queries_.containsKey(id)) return CancelResult.NOT_FOUND;
    q.cancelRequested_ = true;
    return CancelResult.CANCELLING;
  }

  /**
   * Unregisters a taken statement, closes its operation and gives its session back.
   */
  void finish(Query q) {
    queries_.remove(q.id, q);
    if (q.session == null) return;
    try {
      if (q.operation != null) q.session.closeOperation(q.operation);
    } catch (LoopbackException e) {
      LOG.debug("Closing Flight SQL statement {} failed: {}", q.id, e.getMessage());
    } finally {
      sessions_.release(q.session);
    }
  }

  /**
   * Gives up the oldest statement of 'owner' (null: of any user) that holds a loopback
   * session and has not been fetched for at least the reclaim time: the query is
   * cancelled and its session goes back to the pool. False if there is none.
   */
  boolean discardOldest(String owner, long nowMs) {
    while (true) {
      Query oldest = null;
      for (Query q : queries_.values()) {
        if (q.session == null || (owner != null && !q.owner.equals(owner))) continue;
        if (q.isTaken() || nowMs - q.createdMs < reclaimMs_) continue;
        if (oldest == null || q.seq < oldest.seq) oldest = q;
      }
      if (oldest == null) return false;
      // taken by its DoGet meanwhile: look again
      if (!oldest.claim()) continue;
      queries_.remove(oldest.id, oldest);
      LOG.info("No loopback session left{}, giving up a Flight SQL statement of {} not "
          + "fetched for {} s", owner == null ? "" : " for " + owner, oldest.owner,
          (nowMs - oldest.createdMs) / 1000);
      cancelAndFinish(oldest);
      return true;
    }
  }

  private void cancelAndFinish(Query q) {
    if (q.session != null && q.operation != null) q.session.cancel(q.operation);
    finish(q);
  }

  /** Finishes statements not fetched within the TTL; returns how many. */
  @VisibleForTesting
  int expire(long nowMs) {
    List<Query> expired = new ArrayList<>();
    for (Query q : queries_.values()) {
      // a statement being streamed is not expired
      if (nowMs - q.createdMs >= ttlMs_ && q.claim()) {
        queries_.remove(q.id, q);
        expired.add(q);
      }
    }
    for (Query q : expired) {
      LOG.info("Flight SQL statement of {} not fetched within {} s, closing it", q.owner,
          ttlMs_ / 1000);
      try {
        cancelAndFinish(q);
      } catch (RuntimeException e) {
        // the next ones still get closed
        LOG.warn("Closing expired Flight SQL statement {} failed", q.id, e);
      }
    }
    return expired.size();
  }

  @VisibleForTesting
  int size() { return queries_.size(); }

  @Override
  public void close() {
    reaper_.shutdownNow();
    List<Query> all = new ArrayList<>(queries_.values());
    queries_.clear();
    // statements being streamed are finished by their DoGet
    for (Query q : all) {
      if (q.claim()) finish(q);
    }
  }
}
