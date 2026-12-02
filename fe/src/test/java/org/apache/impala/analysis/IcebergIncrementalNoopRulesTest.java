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

package org.apache.impala.analysis;

import static org.apache.iceberg.types.Types.NestedField.optional;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.iceberg.DataFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;
import org.apache.impala.analysis.IcebergIncrementalBaseRules.Decision;
import org.apache.impala.analysis.IcebergStatsPlan.Mode;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.IcebergTable;
import org.apache.impala.catalog.Table;
import org.apache.impala.catalog.iceberg.IcebergStatsFingerprint;
import org.apache.impala.catalog.iceberg.IcebergTestTables;
import org.apache.impala.catalog.iceberg.PuffinFixtures;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.FrontendTestBase;
import org.apache.impala.service.BackendConfig;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.TestName;

/**
 * NOOP of COMPUTE INCREMENTAL STATS when no files were added since the bases: it needs
 * an exact row count for the current snapshot. Otherwise only the row count is
 * recomputed.
 */
public class IcebergIncrementalNoopRulesTest extends FrontendTestBase {
  private static final String DB = "iceberg_incremental_noop_rules";
  private static final String IDS = IcebergTable.COMPUTE_STATS_SNAPSHOT_IDS;
  private static final String LIVE_ROWS = IcebergTable.COMPUTE_STATS_LIVE_ROW_COUNT;
  private static final Schema SCHEMA = new Schema(
      optional(1, "id", Types.IntegerType.get()),
      optional(2, "s", Types.StringType.get()));
  private static final List<Integer> THETA_FIELDS = Arrays.asList(1, 2);
  private static final long NDV = 10;

  @Rule public TemporaryFolder tmp = new TemporaryFolder();
  @Rule public TestName testName = new TestName();

  private static final IcebergAnalysisFixture ifx =
      IcebergAnalysisFixture.create(feFixture_);

  private boolean savedWriteFlag_;

  @Before
  public void enablePuffinWriting() {
    savedWriteFlag_ =
        BackendConfig.INSTANCE.getBackendCfg().isEnable_writing_puffin_stats();
    BackendConfig.INSTANCE.getBackendCfg().setEnable_writing_puffin_stats(true);
  }

  @After
  public void restorePuffinWriting() {
    BackendConfig.INSTANCE.getBackendCfg().setEnable_writing_puffin_stats(
        savedWriteFlag_);
  }

  private String tableName() { return testName.getMethodName().toLowerCase(); }

  /** HadoopCatalog table with one file at 'bh' and Impala sketches at 'bh'. */
  private IcebergTestTables tableWithBase() {
    IcebergTestTables t = IcebergTestTables.create(tmp, DB, tableName(), SCHEMA,
        PartitionSpec.unpartitioned(), 2);
    registerImpalaBlobs(t, t.append(file(t)));
    return t;
  }

  private static DataFile file(IcebergTestTables t) {
    return t.file(100, null, Collections.singletonMap("id", Arrays.asList(1, 2)));
  }

  private static void registerImpalaBlobs(IcebergTestTables t, long snapshotId) {
    List<PuffinFixtures.BlobSpec> blobs = new ArrayList<>();
    for (int f : THETA_FIELDS) {
      blobs.add(PuffinFixtures.blob(f, snapshotId, new byte[] {1, 2, 3})
          .ndvProperty(Long.toString(NDV)).impalaCreatedBy("Impala 4.5.0"));
    }
    t.setStats(snapshotId, PuffinFixtures.write(t.table(), snapshotId, blobs));
  }

  /**
   * Loads 't' with base 'bh' of every column and HMS statistics matching the sketches;
   * includes the legacy last COMPUTE STATS timestamp.
   */
  private static IcebergTable load(IcebergTestTables t, long bh) throws Exception {
    Map<String, String> params = new HashMap<>();
    params.put(IDS, "1-2:" + bh);
    params.put(Table.TBL_PROP_LAST_COMPUTE_STATS_TIME, "2000000000");
    return withHmsStats(ifx.addPathB(t, params));
  }

  private static IcebergTable withHmsStats(IcebergTable tbl) {
    for (Column c : tbl.getColumns()) {
      c.getStats().setNumNulls(0);
      c.getStats().setNumDistinctValues(NDV);
    }
    return IcebergAnalysisFixture.publishMetricBases(tbl);
  }

  private static Decision decide(IcebergTable tbl) throws AnalysisException {
    IcebergStatsPlan plan = IcebergStatsBaseResolver.resolve(
        tbl, new ArrayList<>(tbl.getColumns()), false, false);
    return IcebergIncrementalBaseRules.decide(
        tbl, plan.metricColumns(), plan.thetaFieldIds(), tbl.snapshotId());
  }

  private static IcebergStatsPlan resolveIncremental(IcebergTable tbl)
      throws AnalysisException {
    return IcebergStatsBaseResolver.resolve(
        tbl, new ArrayList<>(tbl.getColumns()), true, false);
  }

  private static void assertNoop(Decision d, long bh) {
    assertSame(Mode.NOOP, d.mode);
    assertFalse(d.deletesOnly);
    assertNull(d.reason);
    assertEquals(Long.valueOf(bh), d.bh);
    assertEquals(THETA_FIELDS, new ArrayList<>(d.ndvBases.keySet()));
    assertEquals(Collections.emptyList(), d.warnings);
  }

  /** FULL of the row count only, without a reason, as for a gap of only deletes. */
  private static void assertRowCountOnly(Decision d, long bh) {
    assertSame(Mode.FULL, d.mode);
    assertTrue(d.deletesOnly);
    assertNull(d.reason);
    assertEquals(Long.valueOf(bh), d.bh);
    assertTrue(d.ndvBases.isEmpty());
    assertEquals(Collections.emptyList(), d.warnings);
    assertEquals(Long.valueOf(0),
        d.profileCounters.get(IcebergIncrementalBaseRules.PROFILE_GAP_FILES));
  }

  private static void assertRowCountOnly(IcebergStatsPlan plan, long s1) {
    assertEquals(Mode.FULL, plan.mode());
    assertEquals(s1, plan.s1());
    assertTrue(plan.deletesOnly());
    assertTrue(plan.metricColumns().isEmpty());
    assertTrue(plan.thetaFieldIds().isEmpty());
    assertNull(plan.reason());
    assertTrue(plan.warnings().isEmpty());
  }

  @Test
  public void idsWithoutFingerprintsRequireFullMetricsOnce() throws Exception {
    IcebergTestTables t = tableWithBase();
    long base = t.table().currentSnapshot().snapshotId();
    IcebergAnalysisFixture.setLiveRowCount(t, base, 2);
    IcebergTable tbl = load(t, base);
    tbl.getMetaStoreTable().getParameters().keySet().removeIf(
        key -> key.startsWith(IcebergStatsFingerprint.PREFIX));
    tbl.verifyMetricBases();
    Decision missing = decide(tbl);
    assertSame(Mode.FULL, missing.mode);
    assertFalse(missing.deletesOnly);
    IcebergAnalysisFixture.publishMetricBases(tbl);
    assertNoop(decide(tbl), base);
  }

  @Test
  public void matchingSnapshotReusesRowCount() throws Exception {
    IcebergTestTables t = tableWithBase();
    long bh = t.table().currentSnapshot().snapshotId();
    IcebergAnalysisFixture.setLiveRowCount(t, bh, 2);
    IcebergTable tbl = load(t, bh);

    assertEquals(2, tbl.getComputedLiveRowCount());
    assertNoop(decide(tbl), bh);
    IcebergStatsPlan plan = resolveIncremental(tbl);
    assertEquals(Mode.NOOP, plan.mode());
    assertEquals(bh, plan.s1());
    assertFalse(plan.deletesOnly());
    assertEquals(THETA_FIELDS, plan.thetaFieldIds());
  }

  @Test
  public void missingOrInvalidRowCountRecountsDespiteLegacyTimestamp() throws Exception {
    IcebergTestTables t = tableWithBase();
    long bh = t.table().currentSnapshot().snapshotId();

    assertRowCountOnly(resolveIncremental(load(t, bh)), bh);
    for (String invalid : new String[] {"", "x", bh + ":-1", bh + ":2:3", bh + ":x"}) {
      t.table().updateProperties().set(LIVE_ROWS, invalid).commit();
      assertRowCountOnly(decide(load(t, bh)), bh);
    }
  }

  @Test
  public void rollbackReusesOnlyMatchingCount() throws Exception {
    IcebergTestTables t = tableWithBase();
    long bh = t.table().currentSnapshot().snapshotId();
    long s1 = t.append(file(t));
    IcebergAnalysisFixture.setLiveRowCount(t, s1, 4);
    t.rollbackTo(bh);

    assertRowCountOnly(resolveIncremental(load(t, bh)), bh);

    IcebergAnalysisFixture.setLiveRowCount(t, bh, 2);
    assertNoop(decide(load(t, bh)), bh);
  }

  @Test
  public void integratedTableRecountsPositionDeletesDespiteHmsStats() throws Exception {
    IcebergTestTables t = ifx.createHiveCatalogTestTable(DB, tableName(), SCHEMA,
        PartitionSpec.unpartitioned(), 2);
    long bh = t.append(file(t), file(t));
    registerImpalaBlobs(t, bh);
    t.table().updateProperties().set(IDS, "1-2:" + bh).commit();
    IcebergAnalysisFixture.setLiveRowCount(t, bh, 4);
    long s1 = t.rowDelta(t.positionDeletes(10, 4, null));
    IcebergTable tbl = withHmsStats(ifx.loadHiveCatalogTable(DB, tableName()));

    assertRowCountOnly(decide(tbl), bh);
    assertRowCountOnly(resolveIncremental(tbl), s1);

    IcebergAnalysisFixture.setLiveRowCount(t, s1, 0);
    tbl = withHmsStats(ifx.loadHiveCatalogTable(DB, tableName()));
    assertEquals(0, tbl.getComputedLiveRowCount());
    assertNoop(decide(tbl), bh);
  }
}
