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

package org.apache.impala.catalog.iceberg;

import java.util.Map;
import java.util.TreeMap;

import javax.annotation.Nullable;

import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.impala.catalog.ColumnStats;
import org.apache.impala.catalog.Type;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TCompactProtocol;

import com.google.common.hash.Hashing;

/** Binds a metrics base to the HMS values the incremental merger can consume. */
public final class IcebergStatsFingerprint {
  public static final String PREFIX = "impala.compute_stats_hms_fingerprint.";

  private IcebergStatsFingerprint() {}

  /** One short table property per field to stay within the HMS property value limit. */
  public static String key(int fieldId) { return PREFIX + fieldId; }

  public static Map<String, String> properties(Map<String, String> parameters) {
    Map<String, String> result = new TreeMap<>();
    parameters.forEach((key, value) -> {
      if (key.startsWith(PREFIX)) result.put(key, value);
    });
    return result;
  }

  /** Normalize with the same Hive-version and type conversions as table loading. */
  @Nullable
  public static String of(long snapshot, Type type, @Nullable ColumnStatisticsObj obj) {
    if (obj == null || obj.getStatsData() == null) return null;
    ColumnStats stats = new ColumnStats(type);
    if (!stats.update(obj.getColName(), type, obj.getStatsData())) return null;
    return of(snapshot, type, stats);
  }

  @Nullable
  public static String of(long snapshot, Type type, ColumnStats stats) {
    if (stats.getNumNulls() < 0) return null;
    try {
      // Compact Thrift preserves presence and binary bounds, including decimals.
      // Version the representation so future changes invalidate old bases safely.
      byte[] bytes = new TSerializer(new TCompactProtocol.Factory())
          .serialize(stats.toThrift());
      return "1:" + snapshot + ":" + type.toSql() + ":"
          + Hashing.sha256().hashBytes(bytes);
    } catch (TException e) {
      throw new IllegalStateException("Cannot serialize Iceberg column statistics", e);
    }
  }
}
