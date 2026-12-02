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

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.io.BaseEncoding;

/**
 * Session state of Flight SQL clients: the current database (USE) and query options
 * (SET), by client (its bearer token, see {@link ClientTokenMiddleware}). The state is
 * applied to every statement of the client: options as the statement's confOverlay, the
 * database by bringing the borrowed loopback session to it. So the pooled HS2 sessions
 * never keep one client's state for another. A state expires with its token.
 */
final class ClientStates {
  /** The state of one client. Thread-safe. */
  static final class State {
    // null: the HS2 default ("default")
    private String database_;
    private final Map<String, String> options_ = new LinkedHashMap<>();
    // incremented by every change: a result started before a change is stale
    private long version_;

    synchronized long version() { return version_; }

    synchronized String database() { return database_; }

    synchronized void setDatabase(String database) {
      database_ = database;
      version_++;
    }

    /** Back to "default" if the current database is still 'database'. */
    synchronized void clearDatabase(String database) {
      if (database != null && database.equals(database_)) setDatabase(null);
    }

    /** A copy of the query options (lower-case names). */
    synchronized Map<String, String> options() {
      return options_.isEmpty() ? Collections.emptyMap() : new LinkedHashMap<>(options_);
    }

    synchronized void setOption(String key, String value) {
      options_.put(key.toLowerCase(Locale.ROOT), value);
      version_++;
    }

    synchronized void removeOption(String key) {
      options_.remove(key.toLowerCase(Locale.ROOT));
      version_++;
    }

    synchronized void clearOptions() {
      options_.clear();
      version_++;
    }
  }

  private final Cache<String, State> states_;

  /** At most 'maxClients' states (as many as bearer tokens): least recently used go. */
  ClientStates(long ttlMinutes, long maxClients) {
    states_ = CacheBuilder.newBuilder()
        .expireAfterAccess(ttlMinutes, TimeUnit.MINUTES).maximumSize(maxClients).build();
  }

  /** The state of the client with 'bearerToken'; null without a token (no state). */
  State get(String bearerToken) {
    if (bearerToken == null || bearerToken.isEmpty()) return null;
    try {
      // keyed by a digest: the tokens themselves are not kept here
      return states_.get(digest(bearerToken), State::new);
    } catch (ExecutionException e) {
      throw new IllegalStateException(e);
    }
  }

  @VisibleForTesting
  long size() { return states_.size(); }

  private static String digest(String token) {
    try {
      return BaseEncoding.base16().encode(MessageDigest.getInstance("SHA-256")
          .digest(token.getBytes(StandardCharsets.UTF_8)));
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException(e);
    }
  }
}
