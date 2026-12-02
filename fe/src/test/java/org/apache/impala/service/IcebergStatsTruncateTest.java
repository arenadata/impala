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

import static org.apache.impala.service.IcebergStatsOpFixture.COLUMNS;
import static org.apache.impala.service.IcebergStatsOpFixture.SCHEMA;
import static org.apache.impala.service.IcebergStatsOpFixture.fieldId;
import static org.apache.impala.service.IcebergStatsOpFixture.idsOf;
import static org.apache.impala.service.IcebergStatsOpFixture.values;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.net.URI;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Collectors;

import com.google.common.base.Throwables;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StatisticsFile;
import org.apache.impala.analysis.IcebergAnalysisFixture;
import org.apache.impala.catalog.IcebergTable;
import org.apache.impala.catalog.iceberg.FailingCommitTables;
import org.apache.impala.catalog.iceberg.FailingCommitTables.Failure;
import org.apache.impala.catalog.iceberg.FailingCommitTables.Mode;
import org.apache.impala.catalog.iceberg.IcebergPuffinStatsWriter;
import org.apache.impala.catalog.iceberg.IcebergTestTables;
import org.apache.impala.catalog.iceberg.PuffinFixtures;
import org.apache.impala.common.FrontendTestBase;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.thrift.TBackendGflags;
import org.apache.impala.thrift.TIcebergStatsMode;
import org.apache.impala.thrift.TTableName;
import org.apache.impala.util.IcebergUtil;
import org.apache.impala.util.IcebergUtil.ComputeStatsSnapshotPropertyConverter;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.TestName;

/**
 * TRUNCATE of Iceberg tables through CatalogOpExecutor#execDdlRequest. The tables
 * catalogd commits to are loaded through FailingCommitTables, which injects commit
 * failures. Oracles: the refreshed Iceberg table, the files in its metadata directory
 * and the IcebergTable reloaded from HMS.
 */
public class IcebergStatsTruncateTest extends FrontendTestBase {
  private static final String DB = "iceberg_stats_truncate";
  private static final String IDS = IcebergTable.COMPUTE_STATS_SNAPSHOT_IDS;
  private static final String FOREIGN_TYPE = "other-engine-blob";

  @Rule public TemporaryFolder tmp = new TemporaryFolder();
  @Rule public TestName testName = new TestName();

  private static final IcebergAnalysisFixture ifx =
      IcebergAnalysisFixture.create(feFixture_);

  /** Counts the commits of COMPUTE STATS in the setup too. */
  private final FailingCommitTables.Rule rule_ = new FailingCommitTables.Rule();
  /** Runs once after the next load of catalogd, so the loaded table misses it. */
  private Runnable afterLoad_;
  private boolean savedPuffinReading_;
  private long s1_;
  private long s2_;
  private long s3_;
  /** Foreign blob registered for s2 before FULL merged the Impala blobs into it. */
  private StatisticsFile foreignOfS2_;

  @Before
  public void loadThroughFailingCommits() {
    savedPuffinReading_ = gflags().isEnable_reading_puffin_stats();
    ifx.catalog().getCatalogOpExecutor().setIcebergStatsLoader(feTbl -> {
      org.apache.iceberg.Table real = IcebergUtil.loadTable(feTbl);
      Runnable afterLoad = afterLoad_;
      afterLoad_ = null;
      if (afterLoad != null) afterLoad.run();
      return new BaseTable(new FailingCommitTables(
          ((HasTableOperations) real).operations(), rule_), real.name());
    });
  }

  @After
  public void restoreLoader() {
    ifx.catalog().getCatalogOpExecutor().setIcebergStatsLoader(IcebergUtil::loadTable);
    gflags().setEnable_reading_puffin_stats(savedPuffinReading_);
  }

  private static TBackendGflags gflags() {
    return BackendConfig.INSTANCE.getBackendCfg();
  }

  private String tableName() { return testName.getMethodName().toLowerCase(); }

  /**
   * Table with statistics files of three snapshots: s1 has only Impala blobs, s2 Impala
   * and foreign ones, s3 only a foreign one.
   */
  private IcebergTestTables newTable() throws Exception {
    IcebergTestTables t = IcebergTestTables.create(tmp, DB, tableName(), SCHEMA,
        PartitionSpec.unpartitioned(), 2);
    s1_ = t.append(t.file(100, null));
    ifx.registerPathA(t, Collections.emptyMap());
    full(t, s1_);
    s2_ = t.append(t.file(100, null));
    foreignOfS2_ = registerForeign(t, s2_);
    full(t, s2_);
    s3_ = t.append(t.file(100, null));
    registerForeign(t, s3_);
    ifx.reloadPathA(t);
    assertEquals(COLUMNS.size(), impalaBlobCount(t, s1_));
    assertEquals(COLUMNS.size(), impalaBlobCount(t, s2_));
    return t;
  }

  private static void full(IcebergTestTables t, long s1) throws Exception {
    ifx.reloadPathA(t);
    ifx.updateStats(IcebergStatsOpFixture.params(new TTableName(t.db(), t.name()),
        TIcebergStatsMode.FULL, s1, COLUMNS, -1));
  }

  /** A blob type FULL does not write, so that FULL copies the blob. */
  private static StatisticsFile writeForeign(IcebergTestTables t, long snapshotId) {
    return PuffinFixtures.write(t.table(), snapshotId, Collections.singletonList(
        PuffinFixtures.blob(fieldId("i"), snapshotId,
            PuffinFixtures.sketch(SCHEMA.findField("i").type(), values("i")))
            .type(FOREIGN_TYPE)));
  }

  private static StatisticsFile registerForeign(IcebergTestTables t, long snapshotId) {
    StatisticsFile file = writeForeign(t, snapshotId);
    t.setStats(snapshotId, file);
    return file;
  }

  private static void truncate(IcebergTestTables t, boolean deleteStats)
      throws Exception {
    ifx.execDdl(IcebergStatsOpFixture.truncate(new TTableName(t.db(), t.name()),
        deleteStats));
  }

  private static Map<Long, StatisticsFile> registered(IcebergTestTables t) {
    t.table().refresh();
    Map<Long, StatisticsFile> res = new TreeMap<>();
    for (StatisticsFile f : t.table().statisticsFiles()) res.put(f.snapshotId(), f);
    return res;
  }

  private static Map<Long, String> registeredPaths(IcebergTestTables t) {
    return registered(t).entrySet().stream().collect(Collectors.toMap(
        Map.Entry::getKey, e -> e.getValue().path(), (a, b) -> a, TreeMap::new));
  }

  private static long impalaBlobCount(IcebergTestTables t, long snapshotId) {
    StatisticsFile file = registered(t).get(snapshotId);
    if (file == null) return 0;
    return file.blobMetadata().stream().filter(b -> b.properties().containsKey(
        IcebergPuffinStatsWriter.IMPALA_CREATED_BY)).count();
  }

  private static Set<String> filesOnDisk(IcebergTestTables t, String suffix)
      throws Exception {
    File dir = new File(new URI(t.table().location() + "/metadata"));
    return Arrays.stream(dir.listFiles((d, n) -> n.endsWith(suffix)))
        .map(File::getName).collect(Collectors.toCollection(TreeSet::new));
  }

  /** NDV of 'col' in the table reloaded from HMS with Puffin reading enabled. */
  private static long ndvReadingPuffin(IcebergTestTables t, String col)
      throws Exception {
    gflags().setEnable_reading_puffin_stats(true);
    try {
      return ifx.reloadPathA(t).getColumn(col).getStats().getNumDistinctValues();
    } finally {
      gflags().setEnable_reading_puffin_stats(false);
    }
  }

  /** Runs TRUNCATE with stats deletion, which must fail with 'message'. */
  private static void assertTruncateFails(IcebergTestTables t, String message)
      throws Exception {
    try {
      truncate(t, true);
      fail("TRUNCATE succeeded");
    } catch (ImpalaException e) {
      assertTrue(Throwables.getStackTraceAsString(e), Throwables.getCausalChain(e)
          .stream().anyMatch(c -> String.valueOf(c.getMessage()).contains(message)));
    }
  }

  private static void assertTruncated(IcebergTestTables t, long previousSnapshot) {
    t.table().refresh();
    assertNotEquals(previousSnapshot, t.table().currentSnapshot().snapshotId());
    assertEquals("0", t.table().currentSnapshot().summary()
        .get(SnapshotSummary.TOTAL_DATA_FILES_PROP));
  }

  /** s1 is no longer registered, s2 has a copy with the foreign blob, s3 is kept. */
  private void assertImpalaBlobsDropped(IcebergTestTables t,
      Map<Long, String> pathsBefore) {
    Map<Long, StatisticsFile> after = registered(t);
    assertEquals(new TreeSet<>(Arrays.asList(s2_, s3_)), after.keySet());
    assertNotEquals(pathsBefore.get(s2_), after.get(s2_).path());
    assertEquals(foreignOfS2_.blobMetadata(), after.get(s2_).blobMetadata());
    assertEquals(pathsBefore.get(s3_), after.get(s3_).path());
  }

  @Test
  public void truncateDropsImpalaBlobsInOneCommit() throws Exception {
    IcebergTestTables t = newTable();
    long impalaNdv = ndvReadingPuffin(t, "s");
    assertTrue("NDV of the Impala blob: " + impalaNdv, impalaNdv > 0);
    t.table().updateProperties().set(IDS, ComputeStatsSnapshotPropertyConverter
        .mapToString(new TreeMap<>(idsOf(COLUMNS, s2_)))).commit();
    ifx.reloadPathA(t);
    Map<Long, String> pathsBefore = registeredPaths(t);
    int versionsBefore = filesOnDisk(t, ".metadata.json").size();

    truncate(t, true);

    assertTruncated(t, s3_);
    assertImpalaBlobsDropped(t, pathsBefore);
    assertFalse(t.table().properties().containsKey(IDS));
    assertEquals(versionsBefore + 1, filesOnDisk(t, ".metadata.json").size());
    assertNotEquals(impalaNdv, ndvReadingPuffin(t, "s"));
  }

  @Test
  public void commitFailureKeepsTableAndDeletesCopies() throws Exception {
    IcebergTestTables t = newTable();
    Map<Long, String> pathsBefore = registeredPaths(t);
    Set<String> puffinBefore = filesOnDisk(t, ".stats");
    rule_.failFrom(rule_.commits() + 1, Failure.COMMIT_FAILED, Mode.BEFORE_APPLY);

    assertTruncateFails(t, "Failed to truncate table " + DB + "." + t.name());

    t.table().refresh();
    assertEquals(s3_, t.table().currentSnapshot().snapshotId());
    assertEquals(pathsBefore, registeredPaths(t));
    assertEquals(puffinBefore, filesOnDisk(t, ".stats"));
  }

  @Test
  public void unknownCommitStateKeepsCopies() throws Exception {
    IcebergTestTables t = newTable();
    Map<Long, String> pathsBefore = registeredPaths(t);
    Set<String> puffinBefore = filesOnDisk(t, ".stats");
    rule_.failAt(rule_.commits() + 1, Failure.STATE_UNKNOWN, Mode.BEFORE_APPLY);

    assertTruncateFails(t, "check the table and run TRUNCATE again");

    t.table().refresh();
    assertEquals(s3_, t.table().currentSnapshot().snapshotId());
    assertEquals(pathsBefore, registeredPaths(t));
    // The copy of the s2 file stays, as the commit may have registered it.
    Set<String> puffinAfter = filesOnDisk(t, ".stats");
    assertTrue(puffinAfter.containsAll(puffinBefore));
    assertEquals(puffinBefore.size() + 1, puffinAfter.size());
  }

  @Test
  public void concurrentRegistrationChangeRefusesTruncate() throws Exception {
    IcebergTestTables t = newTable();
    Set<String> puffinBefore = filesOnDisk(t, ".stats");
    StatisticsFile concurrent = writeForeign(t, s1_);
    afterLoad_ = () -> t.setStats(s1_, concurrent);

    assertTruncateFails(t, "Statistics of snapshot " + s1_);

    t.table().refresh();
    assertNull("the loader was not used", afterLoad_);
    assertEquals(s3_, t.table().currentSnapshot().snapshotId());
    assertEquals(concurrent.path(), registered(t).get(s1_).path());
    puffinBefore.add(new org.apache.hadoop.fs.Path(concurrent.path()).getName());
    assertEquals(puffinBefore, filesOnDisk(t, ".stats"));
  }

  /** Only TRUNCATE that deletes the statistics touches the Puffin files. */
  @Test
  public void truncateKeepingStatsKeepsBlobs() throws Exception {
    IcebergTestTables t = newTable();
    Map<Long, String> pathsBefore = registeredPaths(t);

    truncate(t, false);

    assertTruncated(t, s3_);
    assertEquals(pathsBefore, registeredPaths(t));
    long truncation = t.table().currentSnapshot().snapshotId();
    ifx.reloadPathA(t);

    truncate(t, true);

    assertTruncated(t, truncation);
    assertImpalaBlobsDropped(t, pathsBefore);
  }

  @Test
  public void integratedHiveCatalogTableLosesImpalaBlobs() throws Exception {
    IcebergTestTables t = ifx.createHiveCatalogTestTable(DB, tableName(), SCHEMA,
        PartitionSpec.unpartitioned(), 2);
    long s1 = ifx.appendDataFile(t.table());
    ifx.loadHiveCatalogTable(DB, tableName());
    ifx.updateStats(IcebergStatsOpFixture.params(new TTableName(DB, tableName()),
        TIcebergStatsMode.FULL, s1, COLUMNS, -1));
    long s2 = ifx.appendDataFile(t.table());
    StatisticsFile foreign = registerForeign(t, s2);
    ifx.loadHiveCatalogTable(DB, tableName());
    assertEquals(COLUMNS.size(), impalaBlobCount(t, s1));
    assertTrue(t.table().properties().containsKey(IDS));

    truncate(t, true);

    assertTruncated(t, s2);
    Map<Long, StatisticsFile> after = registered(t);
    assertEquals(Collections.singleton(s2), after.keySet());
    assertEquals(foreign.path(), after.get(s2).path());
    assertFalse(t.table().properties().containsKey(IDS));
    for (StatisticsFile f : after.values()) {
      for (BlobMetadata b : f.blobMetadata()) assertEquals(FOREIGN_TYPE, b.type());
    }
  }
}
