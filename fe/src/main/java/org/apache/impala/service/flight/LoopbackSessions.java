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

import java.io.File;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

import javax.net.ssl.SSLSocketFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.annotations.VisibleForTesting;

/**
 * Pool of HS2 loopback sessions per Flight user. A call borrows a session exclusively
 * and releases it; idle sessions are reused by the same user's later calls and closed
 * after the idle timeout. At most maxSessionsPerUser sessions (idle or in use) per user,
 * and maxSessions in all: at that limit an idle session of another user is closed to
 * make room. With Kerberos, HS2 counts all of them as sessions of impalad's principal
 * (--max_hs2_sessions_per_user applies to that user).
 */
final class LoopbackSessions implements AutoCloseable {
  private static final Logger LOG = LoggerFactory.getLogger(LoopbackSessions.class);

  /** Opens a new session for a user. */
  interface Opener {
    LoopbackSession open(String user) throws LoopbackException;
  }

  /** Over the per-user or total session limit (reported as UNAVAILABLE). */
  static final class TooManySessionsException extends LoopbackException {
    /** True: the limit over all users was hit; false: the user's own limit. */
    final boolean total;
    TooManySessionsException(String message, boolean total) {
      super(message);
      this.total = total;
    }
  }

  private final Opener opener_;
  private final long idleTimeoutMs_;
  private final int maxPerUser_;
  private final int maxTotal_;
  // guarded by this: sessions open (idle or in use) over all users
  private int total_;
  // guarded by this
  private final Map<String, Deque<LoopbackSession>> idle_ = new HashMap<>();
  private final Map<String, Integer> open_ = new HashMap<>();
  private boolean closed_;
  private final ScheduledExecutorService reaper_;

  /** Sessions to the coordinator's HS2 port as configured. */
  static LoopbackSessions create(LoopbackConfig config) throws IOException {
    LoopbackLogin login = config.kerberos() ? new LoopbackLogin(config) : null;
    SSLSocketFactory tls = null;
    String trust = "";
    if (config.ssl) {
      // a system CA bundle together with the JVM truststore (a private CA may be only
      // in one of them), or a CA from --ssl_client_ca_certificate alone; and HS2's own
      // certificate, which may be self-signed (no CA trusts it then)
      List<File> pems = new ArrayList<>();
      if (!config.caCertificate.isEmpty()) pems.add(new File(config.caCertificate));
      if (!config.serverCertificate.isEmpty()) {
        pems.add(new File(config.serverCertificate));
      }
      boolean jvm = config.trustJvmToo || config.caCertificate.isEmpty();
      tls = pems.isEmpty() ? (SSLSocketFactory) SSLSocketFactory.getDefault()
          : TlsUtil.socketFactoryTrusting(pems, "HS2 loopback TLS trust "
              + "(--ssl_client_ca_certificate or the system CA bundle, and "
              + "--ssl_server_certificate)", jvm);
      trust = " trusting " + (pems.isEmpty() ? "" : pems + (jvm ? " and " : ""))
          + (jvm ? "the JVM truststore" : "");
    }
    LOG.info("HS2 loopback: {}:{} ({}{}{}, {})", config.host, config.port,
        tls != null ? "TLS" : "plaintext", trust,
        config.kerberos() ? ", Kerberos as " + config.principal : "",
        config.doAs ? "impala.doas.user" : "session user name");
    SSLSocketFactory socketFactory = tls;
    return new LoopbackSessions(
        user -> LoopbackSession.open(config, login, socketFactory, user),
        config.idleTimeoutMs, config.maxSessionsPerUser, config.maxSessions);
  }

  @VisibleForTesting
  LoopbackSessions(Opener opener, long idleTimeoutMs, int maxPerUser) {
    this(opener, idleTimeoutMs, maxPerUser, Integer.MAX_VALUE);
  }

  @VisibleForTesting
  LoopbackSessions(Opener opener, long idleTimeoutMs, int maxPerUser, int maxTotal) {
    opener_ = opener;
    idleTimeoutMs_ = idleTimeoutMs;
    maxPerUser_ = maxPerUser;
    maxTotal_ = maxTotal;
    reaper_ = Executors.newSingleThreadScheduledExecutor(r -> {
      Thread t = new Thread(r, "flight-sql-loopback-reaper");
      t.setDaemon(true);
      return t;
    });
    long period = Math.max(1000, Math.min(60000, idleTimeoutMs / 2));
    // an exception escaping a scheduled task would cancel all its later runs
    reaper_.scheduleWithFixedDelay(() -> {
      try {
        reapIdle(System.currentTimeMillis());
      } catch (Throwable t) {
        LOG.warn("HS2 loopback session cleanup failed, it runs again in {} ms", period, t);
      }
    }, period, period, TimeUnit.MILLISECONDS);
  }

  /** A new session of 'user' outside the pool (the caller closes it). */
  LoopbackSession openUnpooled(String user) throws LoopbackException {
    return opener_.open(user);
  }

  /** A session of 'user' for exclusive use; give it back with release(). */
  LoopbackSession borrow(String user) throws LoopbackException {
    List<LoopbackSession> broken = new ArrayList<>();
    try {
      synchronized (this) {
        if (closed_) throw new LoopbackException("Flight SQL endpoint is shutting down");
        Deque<LoopbackSession> idle = idle_.get(user);
        while (idle != null && !idle.isEmpty()) {
          LoopbackSession s = idle.pollFirst();
          if (!s.isBroken()) {
            s.released = false;
            return s;
          }
          broken.add(s);
          decrement(user);
        }
        int n = open_.getOrDefault(user, 0);
        if (n >= maxPerUser_) {
          throw new TooManySessionsException("Too many concurrent Flight SQL calls of "
              + user + " (limit " + maxPerUser_ + ")", false);
        }
        if (total_ >= maxTotal_) {
          LoopbackSession evicted = evictOldestIdle();
          if (evicted == null) {
            throw new TooManySessionsException("Too many concurrent Flight SQL calls "
                + "(limit " + maxTotal_ + " HS2 sessions)", true);
          }
          broken.add(evicted); // closed below, outside the lock
        }
        open_.put(user, n + 1);
        total_++;
      }
    } finally {
      broken.forEach(LoopbackSession::close);
    }
    try {
      return opener_.open(user);
    } catch (LoopbackException | RuntimeException e) {
      synchronized (this) { decrement(user); }
      throw e;
    }
  }

  /**
   * Gives a borrowed session back; broken ones (and all after close()) are closed. A
   * second release of a session not borrowed again since is ignored: a guard against a
   * double release on an error path (pooled twice, two callers would share it). It does
   * not detect a release by a caller that no longer owns the session (borrowed by
   * another meanwhile): each caller releases a session once.
   */
  void release(LoopbackSession session) {
    boolean keep;
    synchronized (this) {
      if (session.released) {
        LOG.warn("HS2 loopback session of {} given back twice, ignored", session.user);
        return;
      }
      session.released = true;
      keep = !closed_ && !session.isBroken();
      if (keep) {
        session.touch();
        idle_.computeIfAbsent(session.user, u -> new ArrayDeque<>()).addFirst(session);
      } else {
        decrement(session.user);
      }
    }
    if (!keep) session.close();
  }

  /**
   * Closes all idle sessions of 'user' (HS2 expired one, so the others idle as long are
   * likely gone too); returns how many.
   */
  int closeIdle(String user) {
    List<LoopbackSession> closing = new ArrayList<>();
    synchronized (this) {
      Deque<LoopbackSession> idle = idle_.remove(user);
      if (idle != null) {
        closing.addAll(idle);
        for (int i = 0; i < closing.size(); i++) decrement(user);
      }
    }
    closing.forEach(LoopbackSession::close);
    return closing.size();
  }

  /** Closes sessions idle for longer than the idle timeout; returns how many. */
  @VisibleForTesting
  int reapIdle(long nowMs) {
    List<LoopbackSession> expired = new ArrayList<>();
    synchronized (this) {
      for (Iterator<Map.Entry<String, Deque<LoopbackSession>>> it =
               idle_.entrySet().iterator(); it.hasNext();) {
        Map.Entry<String, Deque<LoopbackSession>> e = it.next();
        for (Iterator<LoopbackSession> s = e.getValue().iterator(); s.hasNext();) {
          LoopbackSession session = s.next();
          if (nowMs - session.lastUsedMs() >= idleTimeoutMs_) {
            s.remove();
            expired.add(session);
            decrement(e.getKey());
          }
        }
        if (e.getValue().isEmpty()) it.remove();
      }
    }
    expired.forEach(LoopbackSession::close);
    if (!expired.isEmpty()) {
      LOG.debug("Closed {} idle HS2 loopback sessions", expired.size());
    }
    return expired.size();
  }

  /** Sessions of 'user', idle or in use. */
  @VisibleForTesting
  synchronized int openSessions(String user) { return open_.getOrDefault(user, 0); }

  @VisibleForTesting
  synchronized int idleSessions(String user) {
    Deque<LoopbackSession> idle = idle_.get(user);
    return idle == null ? 0 : idle.size();
  }

  private void decrement(String user) {
    int n = open_.getOrDefault(user, 0) - 1;
    if (n > 0) open_.put(user, n); else open_.remove(user);
    total_--;
  }

  /** Removes the idle session unused longest (any user) and returns it, or null. */
  private LoopbackSession evictOldestIdle() {
    String owner = null;
    LoopbackSession oldest = null;
    for (Map.Entry<String, Deque<LoopbackSession>> e : idle_.entrySet()) {
      for (LoopbackSession s : e.getValue()) {
        if (oldest == null || s.lastUsedMs() < oldest.lastUsedMs()) {
          oldest = s;
          owner = e.getKey();
        }
      }
    }
    if (oldest == null) return null;
    Deque<LoopbackSession> idle = idle_.get(owner);
    idle.remove(oldest);
    if (idle.isEmpty()) idle_.remove(owner);
    decrement(owner);
    return oldest;
  }

  @VisibleForTesting
  synchronized int totalSessions() { return total_; }

  @Override
  public void close() {
    List<LoopbackSession> all = new ArrayList<>();
    synchronized (this) {
      closed_ = true;
      idle_.values().forEach(all::addAll);
      idle_.clear();
      for (LoopbackSession s : all) decrement(s.user);
    }
    reaper_.shutdownNow();
    all.forEach(LoopbackSession::close);
  }
}
