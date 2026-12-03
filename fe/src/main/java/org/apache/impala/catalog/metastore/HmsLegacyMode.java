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

package org.apache.impala.catalog.metastore;

import com.google.common.annotations.VisibleForTesting;
import java.util.Locale;

/**
 * Whether the Hive Metastore of this process predates Hive 4. A client sets it with
 * what the metastore answered it; every part of the frontend that has no client at
 * hand asks here.
 */
public final class HmsLegacyMode {
  public enum Mode {
    /** A client asks the metastore when it connects. */
    AUTO,
    /** The metastore predates Hive 4, nobody asks. */
    ON,
    /** The fallback is switched off, clients talk to the metastore like before. */
    OFF
  }

  private static volatile Mode mode_ = Mode.AUTO;
  private static volatile boolean legacy_ = false;

  private HmsLegacyMode() {}

  public static void init(Mode mode) {
    mode_ = mode;
    // AUTO leaves the mark the clients set: the backend configuration is created more
    // than once on a coordinator, after the first clients connected.
    if (mode != Mode.AUTO) legacy_ = mode == Mode.ON;
  }

  /** Reads the value of the hms_legacy_fallback flag, an empty value means AUTO. */
  public static Mode parseMode(String value) {
    if (value == null || value.isEmpty()) return Mode.AUTO;
    try {
      return Mode.valueOf(value.toUpperCase(Locale.ROOT));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "hms_legacy_fallback must be one of 'auto', 'on', 'off', got: " + value);
    }
  }

  public static Mode getMode() {
    return mode_;
  }

  public static boolean isFallbackEnabled() {
    return mode_ != Mode.OFF;
  }

  public static boolean isLegacy() {
    return legacy_;
  }

  public static void markLegacy() {
    legacy_ = true;
  }

  public static void clearLegacy() {
    legacy_ = false;
  }

  @VisibleForTesting
  public static void resetForTests() {
    mode_ = Mode.AUTO;
    legacy_ = false;
  }
}
