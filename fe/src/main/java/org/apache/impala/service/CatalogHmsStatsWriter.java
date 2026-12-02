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

package org.apache.impala.service;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import javax.annotation.Nullable;

import org.apache.hadoop.hive.common.StatsSetupConst;
import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.iceberg.exceptions.ValidationException;
import org.apache.impala.catalog.CatalogServiceCatalog;
import org.apache.impala.catalog.HdfsTable;
import org.apache.impala.catalog.IcebergTable;
import org.apache.impala.catalog.MetaStoreClientPool.MetaStoreClient;
import org.apache.impala.catalog.events.MetastoreEvents.MetastoreEventPropertyKey;
import org.apache.impala.catalog.iceberg.IcebergStatsFingerprint;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.common.TransactionKeepalive.HeartbeatContext;
import org.apache.impala.compat.MetastoreShim;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.impala.util.EventSequence;
import org.apache.impala.util.IcebergUtil;
import org.apache.thrift.TException;

import com.google.common.base.Preconditions;

/**
 * HMS side of the statistics write of one catalogd command. Each method makes at most
 * one writing HMS call, except the conditional table write, which is retried when
 * another engine commits to the table concurrently.
 */
public class CatalogHmsStatsWriter implements IcebergStatsUpdater.HmsStatsWriter {
  // Keys of the condition that HMS checks on alter_table, as Iceberg passes them.
  private static final String EXPECTED_PARAMETER_KEY = "expected_parameter_key";
  private static final String EXPECTED_PARAMETER_VALUE = "expected_parameter_value";
  private static final int MAX_CONDITIONAL_WRITES = 3;

  @FunctionalInterface
  public interface AlterTableFn {
    /** 'envContext' is passed to alter_table; null for a plain alter_table. */
    void apply(Table msTbl, @Nullable EnvironmentContext envContext)
        throws ImpalaException;
  }

  private final CatalogServiceCatalog catalog_;
  private final EventSequence timeline_;
  private final AlterTableFn applyAlterTable_;

  public CatalogHmsStatsWriter(CatalogServiceCatalog catalog, EventSequence timeline,
      AlterTableFn applyAlterTable) {
    catalog_ = Preconditions.checkNotNull(catalog);
    timeline_ = Preconditions.checkNotNull(timeline);
    applyAlterTable_ = Preconditions.checkNotNull(applyAlterTable);
  }

  @Override
  public void updateColumnStats(ColumnStatistics stats) throws ImpalaException {
    try (MetaStoreClient client = catalog_.getMetaStoreClient(timeline_)) {
      try {
        client.getHiveClient().updateTableColumnStatistics(stats);
      } catch (Exception e) {
        throw new ImpalaRuntimeException(String.format(
            CatalogOpExecutor.HMS_RPC_ERROR_FORMAT_STR, "updateTableColumnStatistics"),
            e);
      }
    }
    timeline_.markEvent("Updated column stats");
  }

  /**
   * Whether the HMS writes of 'msTbl' must be conditional: HiveCatalog commits of an
   * Iceberg table without HMS integration move its metadata location in HMS, and
   * another engine may make one between the read of the table and its write.
   */
  public static boolean writesConditionally(Table msTbl) throws ImpalaRuntimeException {
    return IcebergTable.isIcebergTable(msTbl) && IcebergUtil.isHiveCatalog(msTbl)
        && !CatalogOpExecutor.isIcebergHmsIntegrationEnabled(msTbl);
  }

  /**
   * HiveCatalog commits move the metadata locations in HMS; 'msTbl' takes them from HMS
   * so that alter_table does not point the table back at older metadata. If
   * writesConditionally(msTbl), HMS refuses the write once the location changed after
   * the read; the write is then repeated with the new locations and otherwise the same
   * 'msTbl', up to MAX_CONDITIONAL_WRITES times.
   */
  @Override
  public void alterTableProperties(Table msTbl) throws ImpalaException {
    if (writesConditionally(msTbl)) {
      alterConditionally(msTbl, null);
    } else {
      if (IcebergUtil.isHiveCatalog(msTbl)) {
        IcebergStatsUpdater.takeMetadataLocations(hmsTable(msTbl).getParameters(),
            msTbl);
      }
      applyAlterTable_.apply(msTbl, null);
    }
    timeline_.markEvent("Updated table properties");
  }

  /**
   * HMS can compare only one parameter in alter_table. Serialize stats writers with
   * its table lock and retain the metadata_location condition for lock-free Iceberg
   * commits. Every attempt starts from the newly read HMS table.
   */
  @Override
  public void alterTableProperties(Table msTbl, IcebergStatsUpdater.FieldUpdate fields)
      throws ImpalaException {
    HeartbeatContext context = new HeartbeatContext("Updating Iceberg table statistics",
        System.nanoTime());
    long lock = catalog_.lockTableStandalone(msTbl.getDbName(), msTbl.getTableName(),
        context, new TQueryOptions().getLock_max_wait_time_s());
    try {
      alterConditionally(msTbl, fields);
    } finally {
      catalog_.releaseTableLock(lock);
    }
    timeline_.markEvent("Updated table properties");
  }

  private static void copyParameter(String key, Table source, Table target) {
    if (source.getParameters().containsKey(key)) {
      target.putToParameters(key, source.getParameters().get(key));
    } else {
      target.getParameters().remove(key);
    }
  }

  private static Table statsUpdate(Table stored, Table requested,
      IcebergStatsUpdater.FieldUpdate fields) throws ImpalaRuntimeException {
    Map<String, String> desired = new HashMap<>(requested.getParameters());
    try {
      fields.rebase(stored.getParameters(), desired,
          stored.getDbName() + "." + stored.getTableName());
    } catch (ValidationException e) {
      throw new ImpalaRuntimeException(e.getMessage(), e);
    }
    for (String key : new String[] {StatsSetupConst.ROW_COUNT, StatsSetupConst.TOTAL_SIZE,
        StatsSetupConst.COLUMN_STATS_ACCURATE, HdfsTable.TBL_PROP_LAST_COMPUTE_STATS_TIME,
        MetastoreEventPropertyKey.CATALOG_SERVICE_ID.getKey(),
        MetastoreEventPropertyKey.CATALOG_VERSION.getKey()}) {
      copyParameter(key, requested, stored);
    }
    stored.getParameters().keySet().removeIf(k ->
        k.startsWith(IcebergStatsFingerprint.PREFIX)
            || k.equals(IcebergTable.COMPUTE_STATS_SNAPSHOT_IDS));
    stored.getParameters().putAll(IcebergStatsFingerprint.properties(desired));
    String ids = desired.get(IcebergTable.COMPUTE_STATS_SNAPSHOT_IDS);
    if (ids != null) stored.putToParameters(IcebergTable.COMPUTE_STATS_SNAPSHOT_IDS, ids);
    return stored;
  }

  private void alterConditionally(Table msTbl,
      @Nullable IcebergStatsUpdater.FieldUpdate fields) throws ImpalaException {
    boolean hiveCatalog = IcebergUtil.isHiveCatalog(msTbl);
    Table stored = hmsTable(msTbl);
    for (int write = 1; ; ++write) {
      Table update = fields == null ? msTbl : statsUpdate(stored, msTbl, fields);
      String expected = hiveCatalog ? IcebergStatsUpdater.takeMetadataLocations(
          stored.getParameters(), update) : null;
      try {
        applyAlterTable_.apply(update, expected == null ? null : condition(expected));
        if (fields != null) msTbl.setParameters(new HashMap<>(update.getParameters()));
        return;
      } catch (ImpalaException e) {
        if (expected == null) throw e;
        // A refused condition and other failures are told apart by the location in
        // HMS, as the error text differs between Hive versions.
        try {
          stored = hmsTable(msTbl);
        } catch (ImpalaException readFailure) {
          e.addSuppressed(readFailure);
          throw e;
        }
        if (Objects.equals(expected, metadataLocation(stored.getParameters()))) throw e;
        if (write == MAX_CONDITIONAL_WRITES) {
          throw new ImpalaRuntimeException(String.format("Table %s.%s was modified "
              + "concurrently while its statistics were written; retry the command.",
              msTbl.getDbName(), msTbl.getTableName()), e);
        }
      }
    }
  }

  private static EnvironmentContext condition(String expectedMetadataLocation) {
    EnvironmentContext ctx = new EnvironmentContext();
    ctx.putToProperties(EXPECTED_PARAMETER_KEY, IcebergTable.METADATA_LOCATION);
    ctx.putToProperties(EXPECTED_PARAMETER_VALUE, expectedMetadataLocation);
    return ctx;
  }

  private static String metadataLocation(@Nullable Map<String, String> params) {
    return params == null ? null : params.get(IcebergTable.METADATA_LOCATION);
  }

  @Override
  public Map<String, String> readTableParameters(Table msTbl) throws ImpalaException {
    Map<String, String> params = hmsTable(msTbl).getParameters();
    return params == null ? new HashMap<>() : params;
  }

  private Table hmsTable(Table msTbl) throws ImpalaException {
    try (MetaStoreClient client = catalog_.getMetaStoreClient(timeline_)) {
      try {
        return client.getHiveClient().getTable(msTbl.getDbName(), msTbl.getTableName());
      } catch (TException e) {
        throw new ImpalaRuntimeException(String.format(
            CatalogOpExecutor.HMS_RPC_ERROR_FORMAT_STR, "getTable"), e);
      }
    }
  }

  @Override
  public Map<String, ColumnStatisticsObj> readColumnStats(Table msTbl,
      List<String> colNames) throws ImpalaException {
    List<String> lowerCaseNames = new ArrayList<>();
    for (String colName : colNames) lowerCaseNames.add(colName.toLowerCase());
    List<ColumnStatisticsObj> objs;
    try (MetaStoreClient client = catalog_.getMetaStoreClient(timeline_)) {
      try {
        objs = MetastoreShim.getTableColumnStatistics(client.getHiveClient(),
            msTbl.getDbName(), msTbl.getTableName(), lowerCaseNames);
      } catch (TException e) {
        throw new ImpalaRuntimeException(String.format(
            CatalogOpExecutor.HMS_RPC_ERROR_FORMAT_STR, "getTableColumnStatistics"), e);
      }
    }
    Map<String, ColumnStatisticsObj> res = new HashMap<>();
    for (ColumnStatisticsObj obj : objs) res.put(obj.getColName().toLowerCase(), obj);
    return res;
  }
}
