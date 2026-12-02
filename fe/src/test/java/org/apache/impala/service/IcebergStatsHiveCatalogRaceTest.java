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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.StatsSetupConst;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.util.SnapshotUtil;
import org.apache.impala.analysis.IcebergAnalysisFixture;
import org.apache.impala.catalog.HdfsTable;
import org.apache.impala.catalog.IcebergTable;
import org.apache.impala.catalog.MetaStoreClientPool.MetaStoreClient;
import org.apache.impala.catalog.iceberg.IcebergPuffinStatsWriter;
import org.apache.impala.catalog.iceberg.PuffinFixtures;
import org.apache.impala.common.FileSystemUtil;
import org.apache.impala.common.FrontendTestBase;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.thrift.TAlterTableUpdateStatsParams;
import org.apache.impala.thrift.TDdlExecRequest;
import org.apache.impala.thrift.TDdlType;
import org.apache.impala.thrift.TDropStatsParams;
import org.apache.impala.thrift.TIcebergStatsMode;
import org.apache.impala.thrift.TTableName;
import org.apache.impala.thrift.TTableStats;
import org.apache.impala.thrift.TTruncateParams;
import org.apache.impala.util.IcebergUtil.ComputeStatsSnapshotPropertyConverter;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;

/**
 * Statistics DDL of an external HiveCatalog Iceberg table (no HMS integration) while
 * another engine commits to the table between the read of the table by the catalog and
 * its HMS write. HMS of the tests has no locks, so both sides use conditional writes.
 */
public class IcebergStatsHiveCatalogRaceTest extends FrontendTestBase {
  private static final String DB = "iceberg_stats_hive_catalog_race";
  private static final String IDS = IcebergTable.COMPUTE_STATS_SNAPSHOT_IDS;
  private static final String OTHER_ENGINE_KEY = "other.engine.commits";
  private static final String FOREIGN_TYPE = "other-engine-blob";
  private static final String COMPUTE_STATS_TIME =
      HdfsTable.TBL_PROP_LAST_COMPUTE_STATS_TIME;
  // HiveCatalog commits set numRows of HMS to the row count of the table, one row per
  // data file here; this value is never such a count.
  private static final long HMS_ROWS = 50;

  @Rule public TestName testName = new TestName();

  private static final IcebergAnalysisFixture ifx =
      IcebergAnalysisFixture.create(feFixture_);

  private String tableName() { return testName.getMethodName().toLowerCase(); }

  /** Commits of another engine, each a data file and a property in two commits. */
  private static final class OtherEngine implements Runnable {
    private final org.apache.iceberg.Table iceTbl_;
    private final List<Long> snapshots_ = new ArrayList<>();

    OtherEngine(org.apache.iceberg.Table iceTbl) { iceTbl_ = iceTbl; }

    @Override
    public void run() {
      iceTbl_.refresh();
      snapshots_.add(ifx.appendDataFile(iceTbl_));
      iceTbl_.updateProperties()
          .set(OTHER_ENGINE_KEY, Integer.toString(snapshots_.size())).commit();
    }

    int commits() { return snapshots_.size(); }

    long lastSnapshot() { return snapshots_.get(snapshots_.size() - 1); }

    /** The last commit is in the current state of the table. */
    void assertKept() {
      assertFalse("no commit of the other engine", snapshots_.isEmpty());
      iceTbl_.refresh();
      long last = snapshots_.get(snapshots_.size() - 1);
      assertTrue("lost snapshot " + last, SnapshotUtil.isAncestorOf(iceTbl_,
          iceTbl_.currentSnapshot().snapshotId(), last));
      assertEquals(Integer.toString(snapshots_.size()),
          iceTbl_.properties().get(OTHER_ENGINE_KEY));
    }
  }

  /** External table with two snapshots, loaded by the catalog. */
  private org.apache.iceberg.Table newTable() throws Exception {
    org.apache.iceberg.Table iceTbl = ifx.createHiveCatalogTable(DB, tableName(),
        IcebergStatsOpFixture.SCHEMA, false);
    ifx.appendDataFile(iceTbl);
    ifx.appendDataFile(iceTbl);
    ifx.loadHiveCatalogTable(DB, tableName());
    return iceTbl;
  }

  private void full(long s1) throws Exception {
    ifx.updateStats(IcebergStatsOpFixture.params(new TTableName(DB, tableName()),
        TIcebergStatsMode.FULL, s1, IcebergStatsOpFixture.COLUMNS, -1));
  }

  /** Table statistics only, as SET TBLPROPERTIES('numRows') sends them. */
  private void tableStatsOnly() throws Exception {
    TAlterTableUpdateStatsParams params = new TAlterTableUpdateStatsParams();
    params.setTable_name(new TTableName(DB, tableName()));
    params.setTable_stats(new TTableStats(HMS_ROWS));
    ifx.updateStats(params);
  }

  private void dropStats() throws Exception {
    TDdlExecRequest req = new TDdlExecRequest();
    req.setDdl_type(TDdlType.DROP_STATS);
    req.setDrop_stats_params(new TDropStatsParams(new TTableName(DB, tableName())));
    ifx.execDdl(req);
  }

  private void truncateDeletingStats() throws Exception {
    TTruncateParams params = new TTruncateParams(new TTableName(DB, tableName()), false);
    params.setDelete_stats(true);
    TDdlExecRequest req = new TDdlExecRequest();
    req.setDdl_type(TDdlType.TRUNCATE_TABLE);
    req.setTruncate_params(params);
    ifx.execDdl(req);
  }

  private Map<String, String> hmsParams() throws Exception {
    try (MetaStoreClient client = ifx.catalog().getMetaStoreClient()) {
      return client.getHiveClient().getTable(DB, tableName()).getParameters();
    }
  }

  /** Registers for 'snapshotId' a statistics file with a blob type FULL keeps. */
  private static void registerForeign(org.apache.iceberg.Table iceTbl, long snapshotId) {
    StatisticsFile file = PuffinFixtures.write(iceTbl, snapshotId,
        Collections.singletonList(PuffinFixtures.blob(
            IcebergStatsOpFixture.fieldId("i"), snapshotId,
            PuffinFixtures.sketch(IcebergStatsOpFixture.SCHEMA.findField("i").type(),
                IcebergStatsOpFixture.values("i"))).type(FOREIGN_TYPE)));
    iceTbl.updateStatistics().setStatistics(file).commit();
  }

  /** Path and blobs of every registered statistics file by snapshot. */
  private static Map<Long, String> registrations(org.apache.iceberg.Table iceTbl) {
    iceTbl.refresh();
    Map<Long, String> res = new TreeMap<>();
    for (StatisticsFile f : iceTbl.statisticsFiles()) {
      res.put(f.snapshotId(), f.path() + " " + f.blobMetadata().stream()
          .map(b -> b.type() + b.fields() + b.properties())
          .collect(Collectors.toList()));
    }
    return res;
  }

  private static Set<String> statsFilesOnDisk(org.apache.iceberg.Table iceTbl)
      throws Exception {
    Path dir = new Path(iceTbl.location(), "metadata");
    Set<String> res = new TreeSet<>();
    for (FileStatus st : FileSystemUtil.getFileSystemForPath(dir).listStatus(dir)) {
      if (st.getPath().getName().endsWith(".stats")) res.add(st.getPath().getName());
    }
    return res;
  }

  private void assertHmsHasNewestMetadata(org.apache.iceberg.Table iceTbl)
      throws Exception {
    assertEquals(IcebergStatsHiveCatalogOpTest.newestMetadataFile(iceTbl),
        new Path(hmsParams().get(IcebergTable.METADATA_LOCATION)).getName());
  }

  @Test
  public void firstDropStatsWritesOnce() throws Exception {
    newTable();
    tableStatsOnly();
    assertEquals(Long.toString(HMS_ROWS), hmsParams().get(StatsSetupConst.ROW_COUNT));

    try (HmsConcurrentCommit hms = HmsConcurrentCommit.count(ifx.catalog())) {
      dropStats();
      assertEquals(1, hms.writes());
    }
    assertFalse(hmsParams().containsKey(StatsSetupConst.ROW_COUNT));
  }

  @Test
  public void repeatedDropStatsWritesNothing() throws Exception {
    org.apache.iceberg.Table iceTbl = newTable();
    tableStatsOnly();
    dropStats();
    Map<String, String> before = hmsParams();

    try (HmsConcurrentCommit hms = HmsConcurrentCommit.count(ifx.catalog())) {
      dropStats();
      assertEquals(0, hms.writes());
    }
    assertEquals(before, hmsParams());
    assertHmsHasNewestMetadata(iceTbl);
  }

  /** The Iceberg commit of the blobs precedes the HMS write, which is retried. */
  @Test
  public void fullKeepsConcurrentCommit() throws Exception {
    org.apache.iceberg.Table iceTbl = newTable();
    long s1 = iceTbl.currentSnapshot().snapshotId();
    OtherEngine other = new OtherEngine(iceTbl);

    int writes;
    try (HmsConcurrentCommit hms =
        HmsConcurrentCommit.before(ifx.catalog(), 1, other)) {
      full(s1);
      writes = hms.writes();
    }

    other.assertKept();
    assertHmsHasNewestMetadata(iceTbl);
    Map<String, String> params = hmsParams();
    assertEquals(IcebergStatsOpFixture.idsOf(IcebergStatsOpFixture.COLUMNS, s1),
        ComputeStatsSnapshotPropertyConverter.stringToMap(params.get(IDS)));
    assertEquals(Long.toString(IcebergStatsOpFixture.NUM_ROWS),
        params.get(StatsSetupConst.ROW_COUNT));
    assertEquals(1, iceTbl.statisticsFiles().size());
    // The HMS write was retried once.
    assertEquals(2, writes);
  }

  @Test
  public void tableStatsKeepConcurrentCommit() throws Exception {
    org.apache.iceberg.Table iceTbl = newTable();
    OtherEngine other = new OtherEngine(iceTbl);

    int writes;
    try (HmsConcurrentCommit hms =
        HmsConcurrentCommit.before(ifx.catalog(), 1, other)) {
      tableStatsOnly();
      writes = hms.writes();
    }

    other.assertKept();
    assertHmsHasNewestMetadata(iceTbl);
    assertEquals(Long.toString(HMS_ROWS), hmsParams().get(StatsSetupConst.ROW_COUNT));
    // The HMS write was retried once.
    assertEquals(2, writes);
  }

  /**
   * After FULL the first write follows the Iceberg commit that removes the blobs; the
   * other engine commits before the second one, which removes the table statistics.
   */
  @Test
  public void dropStatsKeepsConcurrentCommit() throws Exception {
    org.apache.iceberg.Table iceTbl = newTable();
    full(iceTbl.currentSnapshot().snapshotId());
    OtherEngine other = new OtherEngine(iceTbl);

    int writes;
    try (HmsConcurrentCommit hms =
        HmsConcurrentCommit.before(ifx.catalog(), 2, other)) {
      dropStats();
      writes = hms.writes();
    }

    other.assertKept();
    assertHmsHasNewestMetadata(iceTbl);
    Map<String, String> params = hmsParams();
    assertFalse(params.containsKey(IDS));
    assertFalse(params.containsKey(StatsSetupConst.ROW_COUNT));
    assertTrue(iceTbl.statisticsFiles().isEmpty());
    // The HMS write was retried once.
    assertEquals(3, writes);
  }

  /**
   * The table statistics are removed before the truncation is committed: its Iceberg
   * transaction then starts from the commit of the other engine.
   */
  @Test
  public void truncateDeletingStatsKeepsConcurrentCommit() throws Exception {
    org.apache.iceberg.Table iceTbl = newTable();
    tableStatsOnly();
    assertTrue(hmsParams().containsKey(COMPUTE_STATS_TIME));
    OtherEngine other = new OtherEngine(iceTbl);

    int writes;
    try (HmsConcurrentCommit hms =
        HmsConcurrentCommit.before(ifx.catalog(), 1, other)) {
      truncateDeletingStats();
      writes = hms.writes();
    }

    other.assertKept();
    assertHmsHasNewestMetadata(iceTbl);
    Map<String, String> params = hmsParams();
    assertFalse(params.containsKey(COMPUTE_STATS_TIME));
    // Set by the HiveCatalog commit of the truncation.
    assertEquals("0", params.get(StatsSetupConst.ROW_COUNT));
    assertEquals("0", iceTbl.currentSnapshot().summary().get("total-data-files"));
    // The HMS write was retried once.
    assertEquals(2, writes);
  }

  @Test
  public void concurrentCommitBeforeEveryWriteFailsCommand() throws Exception {
    org.apache.iceberg.Table iceTbl = newTable();
    tableStatsOnly();
    OtherEngine other = new OtherEngine(iceTbl);

    try (HmsConcurrentCommit hms = HmsConcurrentCommit.beforeEach(ifx.catalog(), other)) {
      try {
        dropStats();
        fail("no error with a concurrent commit before every write");
      } catch (ImpalaRuntimeException e) {
        assertTrue(e.getMessage(), e.getMessage().contains(
            DB + "." + tableName() + " was modified concurrently"));
      }
      assertEquals(3, hms.writes());
    }

    assertEquals(3, other.commits());
    other.assertKept();
    assertHmsHasNewestMetadata(iceTbl);
    // The failed command removed no table statistics.
    assertTrue(hmsParams().containsKey(COMPUTE_STATS_TIME));
  }

  /** Fails 'command' with 'other' committing before every HMS write. */
  private static void failOnEveryWrite(OtherEngine other, ThrowingRunnable command)
      throws Exception {
    try (HmsConcurrentCommit hms = HmsConcurrentCommit.beforeEach(ifx.catalog(), other)) {
      try {
        command.run();
        fail("no error with a concurrent commit before every write");
      } catch (ImpalaException e) {
        assertEquals(3, hms.writes());
      }
    }
  }

  private interface ThrowingRunnable { void run() throws Exception; }

  /** A command failed by concurrent commits leaves the cached table as it was. */
  @Test
  public void dropStatsRetriedAfterConcurrentFailureDropsStats() throws Exception {
    org.apache.iceberg.Table iceTbl = newTable();
    tableStatsOnly();
    failOnEveryWrite(new OtherEngine(iceTbl), this::dropStats);
    assertTrue(hmsParams().containsKey(COMPUTE_STATS_TIME));

    dropStats();

    assertFalse(hmsParams().containsKey(COMPUTE_STATS_TIME));
    assertHmsHasNewestMetadata(iceTbl);
  }

  @Test
  public void truncateRetriedAfterConcurrentFailureDropsStats() throws Exception {
    org.apache.iceberg.Table iceTbl = newTable();
    full(iceTbl.currentSnapshot().snapshotId());
    failOnEveryWrite(new OtherEngine(iceTbl), this::truncateDeletingStats);
    assertTrue(hmsParams().containsKey(COMPUTE_STATS_TIME));
    assertTrue(hmsParams().containsKey(IDS));

    truncateDeletingStats();

    Map<String, String> params = hmsParams();
    assertFalse(params.containsKey(COMPUTE_STATS_TIME));
    assertFalse(params.containsKey(IDS));
    assertHmsHasNewestMetadata(iceTbl);
    iceTbl.refresh();
    assertEquals("0", iceTbl.currentSnapshot().summary().get("total-data-files"));
    // FULL wrote files with Impala blobs only, so the truncation unregistered them.
    assertTrue(iceTbl.statisticsFiles().isEmpty());
  }

  /**
   * A truncation whose HMS write fails commits nothing to Iceberg, though dropping a
   * statistics file that mixes foreign and Impala blobs needs a copy of it.
   */
  @Test
  public void truncateFailedByConcurrentCommitsKeepsTableAndStats() throws Exception {
    org.apache.iceberg.Table iceTbl = newTable();
    long s1 = iceTbl.currentSnapshot().snapshotId();
    registerForeign(iceTbl, s1);
    ifx.loadHiveCatalogTable(DB, tableName());
    full(s1);
    Map<Long, String> registrations = registrations(iceTbl);
    assertTrue(registrations.get(s1), registrations.get(s1).contains(FOREIGN_TYPE));
    assertTrue(registrations.get(s1),
        registrations.get(s1).contains(IcebergPuffinStatsWriter.IMPALA_CREATED_BY));
    Set<String> statsFiles = statsFilesOnDisk(iceTbl);
    OtherEngine other = new OtherEngine(iceTbl);

    failOnEveryWrite(other, this::truncateDeletingStats);

    other.assertKept();
    assertEquals(other.lastSnapshot(), iceTbl.currentSnapshot().snapshotId());
    assertEquals(Integer.toString(2 + other.commits()),
        iceTbl.currentSnapshot().summary().get("total-data-files"));
    assertEquals(registrations, registrations(iceTbl));
    assertEquals(statsFiles, statsFilesOnDisk(iceTbl));
    assertTrue(hmsParams().containsKey(IDS));
  }
}
