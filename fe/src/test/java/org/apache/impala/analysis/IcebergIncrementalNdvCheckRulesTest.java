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
import static org.junit.Assert.assertSame;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.types.Types;
import org.apache.impala.analysis.IcebergIncrementalBaseRules.Decision;
import org.apache.impala.analysis.IcebergStatsPlan.Mode;
import org.apache.impala.analysis.IcebergStatsPlan.ReasonKind;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.IcebergTable;
import org.apache.impala.catalog.iceberg.IcebergTestTables;
import org.apache.impala.catalog.iceberg.PuffinFixtures;
import org.apache.impala.catalog.iceberg.PuffinFixtures.BlobSpec;
import org.apache.impala.common.FrontendTestBase;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.rules.TestName;
import org.mockito.AdditionalAnswers;

/**
 * The NDV check of IcebergIncrementalBaseRules#decide accepts the HMS NDV of a column
 * only from the Impala blob of its base or from a theta blob of a snapshot that is the
 * base or a younger ancestor of the snapshot being computed, never by snapshot time.
 */
public class IcebergIncrementalNdvCheckRulesTest extends FrontendTestBase {
  private static final String DB = "iceberg_incremental_ndv_check_rules";
  private static final Schema SCHEMA = new Schema(
      optional(1, "id", Types.IntegerType.get()),
      optional(2, "s", Types.StringType.get()));
  /** HMS NDV of the columns and "ndv" of the blobs of the base. */
  private static final long NDV = 10;
  /** Another NDV that only the blob under test carries. */
  private static final long OTHER_NDV = 20;
  private static final long MINUTE_MILLIS = 60_000;

  @Rule public TemporaryFolder tmp = new TemporaryFolder();
  @Rule public TestName testName = new TestName();

  private static final IcebergAnalysisFixture ifx =
      IcebergAnalysisFixture.create(feFixture_);

  private IcebergTestTables create() {
    return IcebergTestTables.create(tmp, DB, testName.getMethodName().toLowerCase(),
        SCHEMA, PartitionSpec.unpartitioned(), 2);
  }

  private static BlobSpec idBlob(long snapshotId, long ndv) {
    return PuffinFixtures.blob(1, snapshotId, new byte[] {1, 2, 3})
        .ndvProperty(Long.toString(ndv)).impalaCreatedBy("Impala 4.5.0");
  }

  /** Impala blobs of both columns at 'snapshotId' with the "ndv" of 'idNdv' for id. */
  private static void registerBlobs(IcebergTestTables t, long snapshotId, long idNdv) {
    BlobSpec s = PuffinFixtures.blob(2, snapshotId, new byte[] {1, 2, 3})
        .ndvProperty(Long.toString(NDV)).impalaCreatedBy("Impala 4.5.0");
    t.setStats(snapshotId, PuffinFixtures.write(
        t.table(), snapshotId, Arrays.asList(idBlob(snapshotId, idNdv), s)));
  }

  /** Loads 't' with the metric base 'bh' and HMS NDV 'idNdv' of id. */
  private static IcebergTable load(IcebergTestTables t, long bh, long idNdv)
      throws Exception {
    IcebergTable tbl = ifx.addPathB(t,
        Collections.singletonMap(IcebergTable.COMPUTE_STATS_SNAPSHOT_IDS, "1-2:" + bh));
    for (Column c : tbl.getColumns()) {
      c.getStats().setNumNulls(0);
      c.getStats().setNumDistinctValues(NDV);
    }
    tbl.getColumn("id").getStats().setNumDistinctValues(idNdv);
    return IcebergAnalysisFixture.publishMetricBases(tbl);
  }

  /**
   * Returns a spy of 'tbl' whose snapshot 'snapshotId' has the time 'timestampMillis'
   * and is otherwise the real one.
   */
  private static IcebergTable withSnapshotTime(IcebergTable tbl, long snapshotId,
      long timestampMillis) {
    Table api = spy(tbl.getIcebergApiTable());
    Snapshot faked =
        mock(Snapshot.class, AdditionalAnswers.delegatesTo(api.snapshot(snapshotId)));
    doReturn(timestampMillis).when(faked).timestampMillis();
    doReturn(faked).when(api).snapshot(snapshotId);
    IcebergTable spyTbl = spy(tbl);
    doReturn(api).when(spyTbl).getIcebergApiTable();
    return spyTbl;
  }

  private static Decision decide(IcebergTable tbl) throws Exception {
    IcebergStatsPlan plan = IcebergStatsBaseResolver.resolve(
        tbl, new ArrayList<>(tbl.getColumns()), false, false);
    return IcebergIncrementalBaseRules.decide(
        tbl, plan.metricColumns(), plan.thetaFieldIds(), tbl.getIcebergApiTable()
            .currentSnapshot().snapshotId());
  }

  private static void assertIdMismatch(Decision d, long bh) {
    assertSame(Mode.FULL, d.mode);
    assertSame(ReasonKind.BASE_NDV_MISMATCH, d.reason.kind());
    assertEquals(Arrays.asList("id", Long.toString(bh)), d.reason.args());
  }

  /** The blob of a snapshot that a rollback dropped is newer by time, not an ancestor. */
  @Test
  public void ndvOfRolledBackBlobIsMismatch() throws Exception {
    IcebergTestTables t = create();
    long bh = t.append(t.file(100, null));
    registerBlobs(t, bh, NDV);
    long dropped = t.append(t.file(100, null));
    t.setStats(dropped, PuffinFixtures.write(
        t.table(), dropped, Arrays.asList(idBlob(dropped, OTHER_NDV))));
    t.rollbackTo(bh);
    t.append(t.file(100, null));
    IcebergTable tbl = load(t, bh, OTHER_NDV);
    assertIdMismatch(decide(tbl), bh);
  }

  /** The blob of an ancestor between the base and s1 counts, whatever its time. */
  @Test
  public void ndvOfYoungerAncestorBlobIsNotMismatch() throws Exception {
    IcebergTestTables t = create();
    long bh = t.append(t.file(100, null));
    registerBlobs(t, bh, NDV);
    long younger = t.append(t.file(100, null));
    t.setStats(younger, PuffinFixtures.write(
        t.table(), younger, Arrays.asList(idBlob(younger, OTHER_NDV))));
    t.append(t.file(100, null));
    IcebergTable tbl = load(t, bh, OTHER_NDV);
    long bhMillis = tbl.getIcebergApiTable().snapshot(bh).timestampMillis();
    Decision d = decide(withSnapshotTime(tbl, younger, bhMillis - MINUTE_MILLIS));
    assertSame(Mode.INCREMENTAL, d.mode);
  }

  /** The blob of an ancestor older than the base does not count, whatever its time. */
  @Test
  public void ndvOfOlderAncestorBlobIsMismatch() throws Exception {
    IcebergTestTables t = create();
    long older = t.append(t.file(100, null));
    registerBlobs(t, older, OTHER_NDV);
    long bh = t.append(t.file(100, null));
    registerBlobs(t, bh, NDV);
    t.append(t.file(100, null));
    IcebergTable tbl = load(t, bh, OTHER_NDV);
    long bhMillis = tbl.getIcebergApiTable().snapshot(bh).timestampMillis();
    assertIdMismatch(
        decide(withSnapshotTime(tbl, older, bhMillis + MINUTE_MILLIS)), bh);
  }
}
