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

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsDesc;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.apache.impala.analysis.IcebergAnalysisFixture;
import org.apache.impala.catalog.ColumnStats;
import org.apache.impala.catalog.IcebergTable;
import org.apache.impala.catalog.MetaStoreClientPool.MetaStoreClient;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.iceberg.IcebergTestTables;
import org.apache.impala.common.FrontendTestBase;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.compat.MetastoreShim;
import org.apache.impala.thrift.TColumnStats;
import org.apache.impala.util.NoOpEventSequence;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.TestName;

/**
 * CatalogHmsStatsWriter against the embedded HMS. The alter function stands in for
 * CatalogOpExecutor#applyAlterTable: it records its arguments and calls alter_table,
 * with the environment context if there is one.
 */
public class CatalogHmsStatsWriterTest extends FrontendTestBase {
  private static final String DB = "catalog_hms_stats_writer";
  private static final Schema SCHEMA = new Schema(
      optional(1, "i", Types.IntegerType.get()),
      optional(2, "UserId", Types.StringType.get()));

  @Rule public TemporaryFolder tmp = new TemporaryFolder();
  @Rule public TestName testName = new TestName();

  private static final IcebergAnalysisFixture ifx =
      IcebergAnalysisFixture.create(feFixture_);

  private final List<org.apache.hadoop.hive.metastore.api.Table> altered_ =
      new ArrayList<>();
  private final List<EnvironmentContext> contexts_ = new ArrayList<>();
  /** Runs inside the alter function before its HMS call, like another engine. */
  private Runnable beforeAlter_ = () -> {};
  private final CatalogHmsStatsWriter writer_ = new CatalogHmsStatsWriter(
      ifx.catalog(), NoOpEventSequence.INSTANCE, this::alterTable);

  private void alterTable(org.apache.hadoop.hive.metastore.api.Table msTbl,
      EnvironmentContext ctx) throws ImpalaException {
    altered_.add(msTbl.deepCopy());
    contexts_.add(ctx == null ? null : ctx.deepCopy());
    beforeAlter_.run();
    try (MetaStoreClient client = ifx.catalog().getMetaStoreClient()) {
      if (ctx == null) {
        client.getHiveClient().alter_table(
            msTbl.getDbName(), msTbl.getTableName(), msTbl);
      } else {
        client.getHiveClient().alter_table_with_environmentContext(
            msTbl.getDbName(), msTbl.getTableName(), msTbl, ctx);
      }
    } catch (Exception e) {
      throw new ImpalaRuntimeException("alter_table failed", e);
    }
  }

  private String tableName() { return testName.getMethodName().toLowerCase(); }

  private static org.apache.hadoop.hive.metastore.api.Table hmsTable(String name)
      throws Exception {
    try (MetaStoreClient client = ifx.catalog().getMetaStoreClient()) {
      return client.getHiveClient().getTable(DB, name);
    }
  }

  private static String metadataLocation(org.apache.iceberg.Table table) {
    table.refresh();
    return ((HasTableOperations) table).operations().current().metadataFileLocation();
  }

  private static ColumnStatisticsObj statsObj(String col, String type, long ndv) {
    TColumnStats stats = new TColumnStats();
    stats.setNum_distinct_values(ndv);
    stats.setNum_nulls(0);
    stats.setAvg_size(4);
    stats.setMax_size(4);
    stats.setNum_trues(-1);
    stats.setNum_falses(-1);
    return new ColumnStatisticsObj(col, type,
        ColumnStats.createHiveColStatsData(-1, stats, Type.parseColumnType(type)));
  }

  private static ColumnStatistics colStats(String table, ColumnStatisticsObj... objs) {
    ColumnStatistics stats = MetastoreShim.createNewHiveColStats();
    stats.setStatsDesc(new ColumnStatisticsDesc(true, DB, table));
    for (ColumnStatisticsObj obj : objs) stats.addToStatsObj(obj);
    return stats;
  }

  @Test
  public void hiveCatalogTableGetsMetadataLocationFromHms() throws Exception {
    org.apache.iceberg.Table iceTbl =
        ifx.createHiveCatalogTable(DB, tableName(), SCHEMA, false);
    org.apache.hadoop.hive.metastore.api.Table stale = hmsTable(tableName());
    String staleLocation = stale.getParameters().get(IcebergTable.METADATA_LOCATION);
    ifx.appendDataFile(iceTbl);
    String current = metadataLocation(iceTbl);
    assertNotEquals(staleLocation, current);
    stale.putToParameters("impala.test.key", "v");

    writer_.alterTableProperties(stale);

    org.apache.hadoop.hive.metastore.api.Table hms = hmsTable(tableName());
    assertEquals(current, hms.getParameters().get(IcebergTable.METADATA_LOCATION));
    assertEquals(staleLocation,
        hms.getParameters().get(IcebergTable.PREVIOUS_METADATA_LOCATION));
    assertEquals("v", hms.getParameters().get("impala.test.key"));
    assertEquals(current, stale.getParameters().get(IcebergTable.METADATA_LOCATION));
    assertEquals(1, altered_.size());
    // The Iceberg commit survives the write.
    assertEquals(current, metadataLocation(iceTbl));
  }

  @Test
  public void previousLocationMissingInHmsIsRemoved() throws Exception {
    ifx.createHiveCatalogTable(DB, tableName(), SCHEMA, false);
    org.apache.hadoop.hive.metastore.api.Table msTbl = hmsTable(tableName());
    assertFalse(msTbl.getParameters()
        .containsKey(IcebergTable.PREVIOUS_METADATA_LOCATION));
    msTbl.putToParameters(IcebergTable.PREVIOUS_METADATA_LOCATION, "file:/stale.json");

    writer_.alterTableProperties(msTbl);

    assertFalse(msTbl.getParameters()
        .containsKey(IcebergTable.PREVIOUS_METADATA_LOCATION));
    assertFalse(hmsTable(tableName()).getParameters()
        .containsKey(IcebergTable.PREVIOUS_METADATA_LOCATION));
  }

  @Test
  public void readTableParametersReturnsHmsNotArgument() throws Exception {
    ifx.createHiveCatalogTable(DB, tableName(), SCHEMA, false);
    org.apache.hadoop.hive.metastore.api.Table cached = hmsTable(tableName());
    org.apache.hadoop.hive.metastore.api.Table stored = cached.deepCopy();
    stored.putToParameters("impala.test.key", "hms");
    alterTable(stored, null);
    cached.putToParameters("impala.test.key", "cache");

    assertEquals("hms", writer_.readTableParameters(cached).get("impala.test.key"));
    assertEquals("cache", cached.getParameters().get("impala.test.key"));
  }

  @Test
  public void getTableFailureSkipsAlterTable() throws Exception {
    ifx.createHiveCatalogTable(DB, tableName(), SCHEMA, false);
    org.apache.hadoop.hive.metastore.api.Table msTbl = hmsTable(tableName());
    msTbl.setTableName(tableName() + "_missing");
    try {
      writer_.alterTableProperties(msTbl);
      fail("no error for missing table");
    } catch (ImpalaRuntimeException e) {
      assertEquals("Error making 'getTable' RPC to Hive Metastore: ", e.getMessage());
      assertNotNull(e.getCause());
    }
    assertTrue(altered_.isEmpty());
  }

  @Test
  public void nonHiveCatalogTableIsAlteredAsIs() throws Exception {
    IcebergTestTables t = IcebergTestTables.create(tmp, DB, tableName(), SCHEMA,
        PartitionSpec.unpartitioned(), 2);
    org.apache.hadoop.hive.metastore.api.Table msTbl =
        t.msTable(Collections.singletonMap(IcebergTable.METADATA_LOCATION, "file:/x"));
    ImpalaRuntimeException alterFailure = new ImpalaRuntimeException("alter failed");
    CatalogHmsStatsWriter writer = new CatalogHmsStatsWriter(ifx.catalog(),
        NoOpEventSequence.INSTANCE, (m, ctx) -> {
          altered_.add(m.deepCopy());
          contexts_.add(ctx);
          throw alterFailure;
        });
    try {
      writer.alterTableProperties(msTbl);
      fail("no error from alter function");
    } catch (ImpalaRuntimeException e) {
      assertSame(alterFailure, e);
    }
    assertEquals(1, altered_.size());
    assertEquals("file:/x",
        altered_.get(0).getParameters().get(IcebergTable.METADATA_LOCATION));
    assertNull(contexts_.get(0));
  }

  /** Commits of a synchronized table go through HMS itself. */
  @Test
  public void synchronizedTableIsAlteredWithoutCondition() throws Exception {
    ifx.createHiveCatalogTable(DB, tableName(), SCHEMA, true);
    org.apache.hadoop.hive.metastore.api.Table msTbl = hmsTable(tableName());
    msTbl.putToParameters("impala.test.key", "v");

    writer_.alterTableProperties(msTbl);

    assertEquals(Collections.singletonList(null), contexts_);
    assertEquals("v", hmsTable(tableName()).getParameters().get("impala.test.key"));
  }

  @Test
  public void hiveCatalogWriteExpectsMetadataLocationReadFromHms() throws Exception {
    org.apache.iceberg.Table iceTbl =
        ifx.createHiveCatalogTable(DB, tableName(), SCHEMA, false);
    org.apache.hadoop.hive.metastore.api.Table stale = hmsTable(tableName());
    ifx.appendDataFile(iceTbl);
    String current = metadataLocation(iceTbl);

    writer_.alterTableProperties(stale);

    assertEquals(1, contexts_.size());
    assertExpects(current, contexts_.get(0));
  }

  private static void assertExpects(String location, EnvironmentContext ctx) {
    assertNotNull("write without condition", ctx);
    assertEquals(IcebergTable.METADATA_LOCATION,
        ctx.getProperties().get("expected_parameter_key"));
    assertEquals(location, ctx.getProperties().get("expected_parameter_value"));
  }

  @Test
  public void changedLocationIsRetriedWithSameParameters() throws Exception {
    org.apache.iceberg.Table iceTbl =
        ifx.createHiveCatalogTable(DB, tableName(), SCHEMA, false);
    org.apache.hadoop.hive.metastore.api.Table msTbl = hmsTable(tableName());
    String read = msTbl.getParameters().get(IcebergTable.METADATA_LOCATION);
    msTbl.putToParameters("impala.test.key", "v");
    List<String> committed = new ArrayList<>();
    beforeAlter_ = () -> {
      if (altered_.size() > 1) return;
      ifx.appendDataFile(iceTbl);
      committed.add(metadataLocation(iceTbl));
    };

    writer_.alterTableProperties(msTbl);

    String current = committed.get(0);
    assertNotEquals(read, current);
    org.apache.hadoop.hive.metastore.api.Table hms = hmsTable(tableName());
    assertEquals(current, hms.getParameters().get(IcebergTable.METADATA_LOCATION));
    assertEquals("v", hms.getParameters().get("impala.test.key"));
    assertEquals(2, contexts_.size());
    assertExpects(read, contexts_.get(0));
    assertExpects(current, contexts_.get(1));
    org.apache.hadoop.hive.metastore.api.Table retried = altered_.get(1);
    assertEquals(current, retried.getParameters().get(IcebergTable.METADATA_LOCATION));
    assertEquals(read,
        retried.getParameters().get(IcebergTable.PREVIOUS_METADATA_LOCATION));
    assertEquals("v", retried.getParameters().get("impala.test.key"));
  }

  @Test
  public void fieldUpdateRetriesWithLatestUnrelatedField() throws Exception {
    org.apache.iceberg.Table iceTbl =
        ifx.createHiveCatalogTable(DB, tableName(), SCHEMA, false);
    String ids = IcebergTable.COMPUTE_STATS_SNAPSHOT_IDS;
    org.apache.hadoop.hive.metastore.api.Table msTbl = hmsTable(tableName());
    IcebergStatsUpdater.FieldUpdate fields = new IcebergStatsUpdater.FieldUpdate(
        msTbl.getParameters(), Collections.singleton(1));
    msTbl.putToParameters(ids, "1:100");
    beforeAlter_ = () -> {
      if (altered_.size() == 1) iceTbl.updateProperties().set(ids, "2:200").commit();
    };

    writer_.alterTableProperties(msTbl, fields);

    assertEquals(2, altered_.size());
    org.apache.hadoop.hive.metastore.api.Table hms = hmsTable(tableName());
    assertEquals("1:100,2:200", hms.getParameters().get(ids));
    assertEquals(metadataLocation(iceTbl),
        hms.getParameters().get(IcebergTable.METADATA_LOCATION));
  }

  @Test
  public void fieldUpdateRefusesSameFieldChangedInHms() throws Exception {
    ifx.createHiveCatalogTable(DB, tableName(), SCHEMA, false);
    String ids = IcebergTable.COMPUTE_STATS_SNAPSHOT_IDS;
    org.apache.hadoop.hive.metastore.api.Table msTbl = hmsTable(tableName());
    IcebergStatsUpdater.FieldUpdate fields = new IcebergStatsUpdater.FieldUpdate(
        msTbl.getParameters(), Collections.singleton(1));
    org.apache.hadoop.hive.metastore.api.Table concurrent = msTbl.deepCopy();
    concurrent.putToParameters(ids, "1:200");
    alterTable(concurrent, null);
    msTbl.putToParameters(ids, "1:100");
    try {
      writer_.alterTableProperties(msTbl, fields);
      fail("updated a field changed by another writer");
    } catch (ImpalaRuntimeException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("changed concurrently"));
    }
    assertEquals("1:200", hmsTable(tableName()).getParameters().get(ids));
    assertEquals(1, altered_.size());
  }

  @Test
  public void locationChangedBeforeEveryAttemptFailsAfterThree() throws Exception {
    org.apache.iceberg.Table iceTbl =
        ifx.createHiveCatalogTable(DB, tableName(), SCHEMA, false);
    org.apache.hadoop.hive.metastore.api.Table msTbl = hmsTable(tableName());
    msTbl.putToParameters("impala.test.key", "v");
    beforeAlter_ = () -> ifx.appendDataFile(iceTbl);

    try {
      writer_.alterTableProperties(msTbl);
      fail("no error with the metadata location changed before every write");
    } catch (ImpalaRuntimeException e) {
      assertEquals("Table " + DB + "." + tableName() + " was modified concurrently "
          + "while its statistics were written; retry the command.", e.getMessage());
      assertNotNull(e.getCause());
    }
    assertEquals(3, altered_.size());
    org.apache.hadoop.hive.metastore.api.Table hms = hmsTable(tableName());
    assertEquals(metadataLocation(iceTbl),
        hms.getParameters().get(IcebergTable.METADATA_LOCATION));
    assertFalse(hms.getParameters().containsKey("impala.test.key"));
  }

  @Test
  public void failureWithUnchangedLocationIsRethrown() throws Exception {
    ifx.createHiveCatalogTable(DB, tableName(), SCHEMA, false);
    org.apache.hadoop.hive.metastore.api.Table msTbl = hmsTable(tableName());
    ImpalaRuntimeException alterFailure = new ImpalaRuntimeException("alter failed");
    CatalogHmsStatsWriter writer = new CatalogHmsStatsWriter(ifx.catalog(),
        NoOpEventSequence.INSTANCE, (m, ctx) -> {
          contexts_.add(ctx);
          throw alterFailure;
        });

    try {
      writer.alterTableProperties(msTbl);
      fail("no error from alter function");
    } catch (ImpalaRuntimeException e) {
      assertSame(alterFailure, e);
    }
    assertEquals(1, contexts_.size());
    assertExpects(msTbl.getParameters().get(IcebergTable.METADATA_LOCATION),
        contexts_.get(0));
  }

  @Test
  public void columnStatsRoundTripByLowerCaseName() throws Exception {
    IcebergTestTables t = IcebergTestTables.create(tmp, DB, tableName(), SCHEMA,
        PartitionSpec.unpartitioned(), 2);
    ifx.registerPathA(t, Collections.emptyMap());
    org.apache.hadoop.hive.metastore.api.Table msTbl = hmsTable(tableName());

    writer_.updateColumnStats(colStats(tableName(), statsObj("userid", "string", 5)));

    Map<String, ColumnStatisticsObj> stats =
        writer_.readColumnStats(msTbl, Arrays.asList("UserId", "i"));
    assertEquals(Collections.singleton("userid"), stats.keySet());
    assertEquals(5, stats.get("userid").getStatsData().getStringStats().getNumDVs());
  }

  @Test
  public void updateColumnStatsOfMissingTableFails() throws Exception {
    try {
      writer_.updateColumnStats(
          colStats(tableName() + "_missing", statsObj("i", "int", 3)));
      fail("no error for missing table");
    } catch (ImpalaRuntimeException e) {
      assertEquals("Error making 'updateTableColumnStatistics' RPC to Hive Metastore: ",
          e.getMessage());
      assertNotNull(e.getCause());
    }
  }
}
