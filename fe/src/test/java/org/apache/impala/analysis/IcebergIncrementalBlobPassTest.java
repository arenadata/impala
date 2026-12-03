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
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.spy;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.StatisticsFile;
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

/**
 * IcebergIncrementalBaseRules reads the blob metadata of every statistics file at most
 * once per call of hasBase and decide, whatever the number of theta columns.
 */
public class IcebergIncrementalBlobPassTest extends FrontendTestBase {
  private static final String DB = "iceberg_incremental_blob_pass";
  private static final Schema SCHEMA = new Schema(
      optional(1, "id", Types.IntegerType.get()),
      optional(2, "s", Types.StringType.get()),
      optional(3, "l", Types.LongType.get()),
      optional(4, "d", Types.DateType.get()));
  private static final List<Integer> FIELDS = Arrays.asList(1, 2, 3, 4);
  /** "ndv" of every blob. */
  private static final long NDV = 10;

  @Rule public TemporaryFolder tmp = new TemporaryFolder();
  @Rule public TestName testName = new TestName();

  private static final IcebergAnalysisFixture ifx =
      IcebergAnalysisFixture.create(feFixture_);

  /** Statistics file that counts the calls of blobMetadata(). */
  private static final class CountingFile implements StatisticsFile {
    private final StatisticsFile file;
    private int calls;

    CountingFile(StatisticsFile file) { this.file = file; }

    @Override public long snapshotId() { return file.snapshotId(); }
    @Override public String path() { return file.path(); }
    @Override public long fileSizeInBytes() { return file.fileSizeInBytes(); }
    @Override public long fileFooterSizeInBytes() { return file.fileFooterSizeInBytes(); }

    @Override
    public List<BlobMetadata> blobMetadata() {
      ++calls;
      return file.blobMetadata();
    }
  }

  /**
   * Table with Impala blobs of every column at S0 and at the metric base Bh, each
   * snapshot in its own statistics file, and one more snapshot S1 after Bh. Every column
   * has HMS NDV 'hmsNdv'.
   */
  private IcebergTable load(long hmsNdv) throws Exception {
    IcebergTestTables t = IcebergTestTables.create(tmp, DB,
        testName.getMethodName().toLowerCase(), SCHEMA, PartitionSpec.unpartitioned(), 2);
    long s0 = t.append(t.file(100, null));
    registerImpalaBlobs(t, s0);
    long bh = t.append(t.file(100, null));
    registerImpalaBlobs(t, bh);
    t.append(t.file(100, null));
    IcebergTable tbl = ifx.addPathB(t,
        Collections.singletonMap(IcebergTable.COMPUTE_STATS_SNAPSHOT_IDS, "1-4:" + bh));
    for (Column c : tbl.getColumns()) {
      c.getStats().setNumNulls(0);
      c.getStats().setNumDistinctValues(hmsNdv);
    }
    return IcebergAnalysisFixture.publishMetricBases(tbl);
  }

  private static void registerImpalaBlobs(IcebergTestTables t, long snapshotId) {
    List<BlobSpec> blobs = new ArrayList<>();
    for (int f : FIELDS) {
      blobs.add(PuffinFixtures.blob(f, snapshotId, new byte[] {1, 2, 3})
          .ndvProperty(Long.toString(NDV)).impalaCreatedBy("Impala 4.5.0"));
    }
    t.setStats(snapshotId, PuffinFixtures.write(t.table(), snapshotId, blobs));
  }

  /** Counting wrappers of the statistics files of 'tbl'. */
  private static List<CountingFile> countingFiles(IcebergTable tbl) {
    List<CountingFile> res = new ArrayList<>();
    for (StatisticsFile f : tbl.getIcebergApiTable().statisticsFiles()) {
      res.add(new CountingFile(f));
    }
    assertEquals(2, res.size());
    return res;
  }

  /** 'tbl' whose Iceberg table returns 'files' from every statisticsFiles() call. */
  private static IcebergTable withFiles(IcebergTable tbl, List<CountingFile> files) {
    IcebergTable spyTbl = spy(tbl);
    Table api = spy(tbl.getIcebergApiTable());
    doReturn(new ArrayList<StatisticsFile>(files)).when(api).statisticsFiles();
    doReturn(api).when(spyTbl).getIcebergApiTable();
    return spyTbl;
  }

  private static Decision decide(IcebergTable tbl, List<CountingFile> files)
      throws Exception {
    IcebergStatsPlan plan = IcebergStatsBaseResolver.resolve(
        tbl, new ArrayList<>(tbl.getColumns()), false, false);
    assertEquals(FIELDS, plan.thetaFieldIds());
    return IcebergIncrementalBaseRules.decide(withFiles(tbl, files),
        plan.metricColumns(), plan.thetaFieldIds(), tbl.snapshotId());
  }

  private static void assertOnePass(List<CountingFile> files) {
    for (CountingFile f : files) {
      assertTrue("blobMetadata() of " + f.path() + " called " + f.calls + " times",
          f.calls <= 1);
    }
  }

  @Test
  public void hasBaseReadsBlobsOfEachFileOnce() throws Exception {
    IcebergTable tbl = load(NDV);
    List<CountingFile> files = countingFiles(tbl);
    assertTrue(IcebergIncrementalBaseRules.hasBase(withFiles(tbl, files)));
    assertOnePass(files);
  }

  @Test
  public void decideReadsBlobsOfEachFileOnce() throws Exception {
    IcebergTable tbl = load(NDV);
    List<CountingFile> files = countingFiles(tbl);
    Decision d = decide(tbl, files);
    assertSame(Mode.INCREMENTAL, d.mode);
    assertEquals(FIELDS.size(), d.ndvBases.size());
    assertOnePass(files);
  }

  /** The NDV check of the base goes through the theta blobs of every column. */
  @Test
  public void ndvMismatchReadsBlobsOfEachFileOnce() throws Exception {
    IcebergTable tbl = load(NDV + 1);
    List<CountingFile> files = countingFiles(tbl);
    Decision d = decide(tbl, files);
    assertSame(Mode.FULL, d.mode);
    assertSame(ReasonKind.BASE_NDV_MISMATCH, d.reason.kind());
    assertEquals(Arrays.asList("id", "s", "l", "d"),
        d.reason.args().subList(0, FIELDS.size()));
    assertOnePass(files);
  }
}
