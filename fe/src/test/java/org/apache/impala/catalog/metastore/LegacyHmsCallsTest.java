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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;

import org.apache.hadoop.hive.common.ValidReadTxnList;
import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.CreateTableRequest;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.DeleteColumnStatisticsRequest;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.ForeignKeysRequest;
import org.apache.hadoop.hive.metastore.api.GetOpenTxnsResponse;
import org.apache.hadoop.hive.metastore.api.GetTableRequest;
import org.apache.hadoop.hive.metastore.api.GetValidWriteIdsRequest;
import org.apache.hadoop.hive.metastore.api.GetValidWriteIdsResponse;
import org.apache.hadoop.hive.metastore.api.InvalidOperationException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysRequest;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;
import org.mockito.Mockito;

/**
 * Runs LegacyHmsCalls against the thrift surface of a Hive 3.1.3 metastore: an embedded
 * metastore handler behind {@link Hive3MetastoreSurface}.
 */
public class LegacyHmsCallsTest {
  private static final String DB = "legacy_calls_db";

  private static EmbeddedHmsTestUtil.EmbeddedHms embedded;
  private static ThriftHiveMetastore.Iface surface;

  @BeforeClass
  public static void startMetastore() throws Exception {
    embedded = EmbeddedHmsTestUtil.start();
    surface = Hive3MetastoreSurface.wrap(embedded.hms);
  }

  @AfterClass
  public static void stopMetastore() throws Exception {
    EmbeddedHmsTestUtil.closeAll(embedded);
  }

  @Rule
  public TestName testName = new TestName();

  private String db;

  @Before
  public void reset() {
    db = DB + "_" + testName.getMethodName().replace("test", "").toLowerCase();
    Hive3MetastoreSurface.clearRejectedCalls();
  }

  @Test
  public void testDatabaseAndTableOperations() throws Exception {
    Database database = EmbeddedHmsTestUtil.newDatabase(db);
    LegacyHmsCalls.createDatabase(surface, database);
    assertEquals(db, LegacyHmsCalls.getDatabase(surface, db).getName());

    database.setDescription("changed");
    LegacyHmsCalls.alterDatabase(surface, db, database);
    assertEquals("changed", LegacyHmsCalls.getDatabase(surface, db).getDescription());

    Table parent = EmbeddedHmsTestUtil.newTable(db, "parent", false, false, false);
    CreateTableRequest parentReq = new CreateTableRequest(parent);
    parentReq.setPrimaryKeys(
        Lists.newArrayList(
            EmbeddedHmsTestUtil.primaryKey(db, "parent", "id", "parent_pk")));
    LegacyHmsCalls.createTable(surface, parentReq);

    Table child = EmbeddedHmsTestUtil.newTable(db, "child", false, false, false);
    CreateTableRequest childReq = new CreateTableRequest(child);
    childReq.setPrimaryKeys(
        Lists.newArrayList(
            EmbeddedHmsTestUtil.primaryKey(db, "child", "id", "child_pk")));
    childReq.setForeignKeys(Lists.newArrayList(
        EmbeddedHmsTestUtil.foreignKey(
            db, "parent", "child", "id", "child_fk", "parent_pk")));
    LegacyHmsCalls.createTable(surface, childReq);
    assertEquals(1, surface.get_primary_keys(
        new PrimaryKeysRequest(db, "child")).getPrimaryKeysSize());
    assertEquals(1, surface.get_foreign_keys(
        new ForeignKeysRequest(null, null, db, "child")).getForeignKeysSize());

    Table altered = surface.get_table_req(new GetTableRequest(db, "child")).getTable();
    altered.putToParameters("marker", "1");
    LegacyHmsCalls.alterTable(surface, db, "child", altered, null);
    assertEquals("1", surface.get_table_req(new GetTableRequest(db, "child")).getTable()
        .getParameters().get("marker"));

    // The child goes first, its foreign key still references the parent.
    LegacyHmsCalls.dropTable(surface, db, "child", true, null);
    LegacyHmsCalls.dropTable(surface, db, "parent", true, null);

    LegacyHmsCalls.dropDatabase(surface, db, true, true);
    try {
      LegacyHmsCalls.getDatabase(surface, db);
      fail("expected NoSuchObjectException");
    } catch (NoSuchObjectException e) {
      // expected
    }
    assertNoHive4OnlyCalls();
  }

  @Test
  public void testDatabaseWithAManagedLocationIsRefused() throws Exception {
    ThriftHiveMetastore.Iface hms = Mockito.mock(ThriftHiveMetastore.Iface.class);
    Database database = EmbeddedHmsTestUtil.newDatabase(db);
    database.setManagedLocationUri("file:///tmp/managed/" + db);

    // Hive 3.1.3 would drop the managed location on the way and report a success.
    try {
      LegacyHmsCalls.createDatabase(hms, database);
      fail("expected InvalidOperationException");
    } catch (InvalidOperationException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("MANAGEDLOCATION"));
    }
    Mockito.verify(hms, Mockito.never()).create_database(any());
  }

  @Test
  public void testPartitionOperations() throws Exception {
    LegacyHmsCalls.createDatabase(surface, EmbeddedHmsTestUtil.newDatabase(db));
    Table tbl = EmbeddedHmsTestUtil.newTable(db, "parts", true, false, false);
    LegacyHmsCalls.createTable(surface, new CreateTableRequest(tbl));

    surface.append_partition(db, "parts", Lists.newArrayList("a"));
    surface.append_partition(db, "parts", Lists.newArrayList("b"));

    assertEquals("a", LegacyHmsCalls.getPartition(surface, db, "parts",
        Lists.newArrayList("a")).getValues().get(0));

    assertEquals(2,
        LegacyHmsCalls.getPartitions(surface, db, "parts", (short) -1).size());
    assertEquals(Lists.newArrayList("p=a", "p=b"),
        LegacyHmsCalls.fetchPartitionNames(surface, db, "parts", (short) -1));
    assertEquals(Lists.newArrayList("p=a"),
        LegacyHmsCalls.fetchPartitionNames(surface, db, "parts", (short) 1));
    assertEquals("b", LegacyHmsCalls.getPartitionsByNames(surface, db, "parts",
        Lists.newArrayList("p=b")).get(0).getValues().get(0));

    org.apache.hadoop.hive.metastore.api.Partition touched =
        LegacyHmsCalls.getPartition(surface, db, "parts", Lists.newArrayList("a"));
    touched.putToParameters("marker", "1");
    LegacyHmsCalls.alterPartitions(surface, db, "parts",
        Lists.newArrayList(touched), null);
    assertEquals("1", LegacyHmsCalls.getPartition(surface, db, "parts",
        Lists.newArrayList("a")).getParameters().get("marker"));

    LegacyHmsCalls.truncateTable(surface, db, "parts", Lists.newArrayList("p=b"), true);

    assertTrue(LegacyHmsCalls.dropPartition(surface, db, "parts",
        Lists.newArrayList("b"), true, null));
    assertTrue(LegacyHmsCalls.dropPartitionByName(surface, db, "parts", "p=a", true,
        null));

    LegacyHmsCalls.dropTable(surface, db, "parts", true, null);
    LegacyHmsCalls.dropDatabase(surface, db, true, true);
    assertNoHive4OnlyCalls();
  }

  @Test
  public void testColumnStatisticsArePassedToLegacyMethods() throws Exception {
    ThriftHiveMetastore.Iface hms = Mockito.mock(ThriftHiveMetastore.Iface.class);
    Table tbl = EmbeddedHmsTestUtil.newTable(DB, "stats", true, false, false);

    ColumnStatistics tableStats = EmbeddedHmsTestUtil.newColStats(tbl, null);
    Mockito.when(hms.update_table_column_statistics(tableStats)).thenReturn(true);
    assertTrue(LegacyHmsCalls.updateTableColumnStatistics(hms,
        Lists.newArrayList(tableStats)));
    ColumnStatistics partitionStats = EmbeddedHmsTestUtil.newColStats(tbl, "p=a");
    Mockito.when(hms.update_table_column_statistics(partitionStats)).thenReturn(false);
    // The result is for every statistic of the request.
    assertTrue(LegacyHmsCalls.updateTableColumnStatistics(hms,
        Lists.newArrayList(tableStats, partitionStats)));
    assertFalse(LegacyHmsCalls.updateTableColumnStatistics(hms,
        Lists.newArrayList(partitionStats)));

    DeleteColumnStatisticsRequest deleteTable =
        new DeleteColumnStatisticsRequest(DB, "stats");
    deleteTable.setCol_names(Lists.newArrayList("id"));
    deleteTable.setTableLevel(true);
    deleteTable.setEngine("impala");
    Mockito.when(hms.delete_table_column_statistics(DB, "stats", "id", "impala"))
        .thenReturn(true);
    assertTrue(LegacyHmsCalls.deleteColumnStatistics(hms, DB, deleteTable));

    // Without a column the statistics of every column go.
    DeleteColumnStatisticsRequest deleteEveryColumn =
        new DeleteColumnStatisticsRequest(DB, "stats");
    deleteEveryColumn.setTableLevel(true);
    Mockito.when(hms.delete_table_column_statistics(
        eq(DB), eq("stats"), isNull(), any())).thenReturn(true);
    assertTrue(LegacyHmsCalls.deleteColumnStatistics(hms, DB, deleteEveryColumn));

    // Without an engine the request keeps its default.
    DeleteColumnStatisticsRequest deleteParts =
        new DeleteColumnStatisticsRequest(DB, "stats");
    deleteParts.setPart_names(Lists.newArrayList("p=a", "p=b"));
    deleteParts.setCol_names(Lists.newArrayList("id"));
    for (String partName : Lists.newArrayList("p=a", "p=b")) {
      Mockito.when(hms.delete_partition_column_statistics(eq(DB), eq("stats"),
          eq(partName), eq("id"), any())).thenReturn(true);
    }
    assertTrue(LegacyHmsCalls.deleteColumnStatistics(hms, DB, deleteParts));
    for (String partName : Lists.newArrayList("p=a", "p=b")) {
      Mockito.verify(hms).delete_partition_column_statistics(eq(DB), eq("stats"),
          eq(partName), eq("id"), any());
    }
  }

  @Test
  public void testValidWriteIdsGetATransactionList() throws Exception {
    ThriftHiveMetastore.Iface hms = Mockito.mock(ThriftHiveMetastore.Iface.class);
    GetOpenTxnsResponse openTxns = new GetOpenTxnsResponse();
    openTxns.setTxn_high_water_mark(7);
    openTxns.setOpen_txns(Lists.newArrayList(5L));
    openTxns.setAbortedBits(new byte[0]);
    Mockito.when(hms.get_open_txns()).thenReturn(openTxns);
    assertEquals(openTxns, LegacyHmsCalls.getOpenTxns(hms));

    GetValidWriteIdsResponse response = new GetValidWriteIdsResponse();
    Mockito.when(hms.get_valid_write_ids(Mockito.any())).thenReturn(response);
    GetValidWriteIdsRequest request =
        new GetValidWriteIdsRequest(Lists.newArrayList(DB + ".t"));
    assertEquals(response, LegacyHmsCalls.getValidWriteIds(hms, request));
    assertNotNull(request.getValidTxnList());
    ValidReadTxnList filled = new ValidReadTxnList();
    filled.readFromString(request.getValidTxnList());
    assertEquals(7, filled.getHighWatermark());
    assertFalse(filled.isTxnValid(5));
    assertTrue(filled.isTxnValid(6));

    // A transaction list given by the caller is kept, the open transactions are not
    // looked up a third time.
    GetValidWriteIdsRequest given =
        new GetValidWriteIdsRequest(Lists.newArrayList(DB + ".t"));
    given.setValidTxnList(request.getValidTxnList());
    LegacyHmsCalls.getValidWriteIds(hms, given);
    assertEquals(request.getValidTxnList(), given.getValidTxnList());
    Mockito.verify(hms, Mockito.times(2)).get_open_txns();
  }

  @Test
  public void testArgumentsArePassedToLegacyMethods() throws Exception {
    ThriftHiveMetastore.Iface hms = Mockito.mock(ThriftHiveMetastore.Iface.class);
    EnvironmentContext purge = new EnvironmentContext(ImmutableMap.of("ifPurge", "TRUE"));
    Mockito.when(hms.drop_partition_by_name_with_environment_context(
        DB, "t", "p=a", true, purge)).thenReturn(true);
    assertTrue(LegacyHmsCalls.dropPartitionByName(hms, DB, "t", "p=a", true, purge));
    Mockito.verify(hms)
        .drop_partition_by_name_with_environment_context(DB, "t", "p=a", true, purge);
    Mockito.when(hms.drop_partition_by_name(DB, "t", "p=a", true)).thenReturn(true);
    assertTrue(LegacyHmsCalls.dropPartitionByName(hms, DB, "t", "p=a", true, null));
    Mockito.verify(hms).drop_partition_by_name(DB, "t", "p=a", true);

    // Without a context the call is the plain drop_partition, the one of a Hive 3
    // client without an environment context.
    Mockito.when(hms.drop_partition(DB, "t", Lists.newArrayList("a"), true))
        .thenReturn(true);
    assertTrue(LegacyHmsCalls.dropPartition(hms, DB, "t", Lists.newArrayList("a"), true,
        null));
    Mockito.verify(hms).drop_partition(DB, "t", Lists.newArrayList("a"), true);
    Mockito.when(hms.drop_partition_with_environment_context(DB, "t",
        Lists.newArrayList("a"), true, purge)).thenReturn(true);
    assertTrue(LegacyHmsCalls.dropPartition(hms, DB, "t", Lists.newArrayList("a"), true,
        purge));
    Mockito.verify(hms).drop_partition_with_environment_context(DB, "t",
        Lists.newArrayList("a"), true, purge);
  }

  @Test
  public void testDropTablePassesThePurgeContext() throws Exception {
    ThriftHiveMetastore.Iface hms = Mockito.mock(ThriftHiveMetastore.Iface.class);
    EnvironmentContext purge = new EnvironmentContext(ImmutableMap.of("ifPurge", "TRUE"));

    LegacyHmsCalls.dropTable(hms, DB, "t", true, purge);
    Mockito.verify(hms).drop_table_with_environment_context(DB, "t", true, purge);
    Mockito.verify(hms, Mockito.never())
        .drop_table(anyString(), anyString(), anyBoolean());

    LegacyHmsCalls.dropTable(hms, DB, "t", false, null);
    Mockito.verify(hms).drop_table(DB, "t", false);
  }

  @Test
  public void testCreateTablePassesTheEnvironmentContext() throws Exception {
    ThriftHiveMetastore.Iface hms = Mockito.mock(ThriftHiveMetastore.Iface.class);
    Table tbl = EmbeddedHmsTestUtil.newTable(DB, "t", false, false, false);
    EnvironmentContext purge = new EnvironmentContext(ImmutableMap.of("ifPurge", "TRUE"));
    CreateTableRequest req = new CreateTableRequest(tbl);
    req.setEnvContext(purge);

    LegacyHmsCalls.createTable(hms, req);

    Mockito.verify(hms).create_table_with_environment_context(tbl, purge);
    Mockito.verify(hms, Mockito.never()).create_table(any());
  }

  @Test
  public void testTruncateTableOfAllPartitions() throws Exception {
    ThriftHiveMetastore.Iface hms = Mockito.mock(ThriftHiveMetastore.Iface.class);

    LegacyHmsCalls.truncateTable(hms, DB, "t", null, true);

    // Hive 3.1.3 truncates every partition for a null and none for an empty list.
    Mockito.verify(hms).truncate_table(DB, "t", null);
    Mockito.verify(hms, Mockito.never()).truncate_table(anyString(), anyString(),
        anyList());
  }

  @Test
  public void testTruncateTableKeepingTheDataIsRefused() throws Exception {
    ThriftHiveMetastore.Iface hms = Mockito.mock(ThriftHiveMetastore.Iface.class);

    // Hive 3.1.3 deletes the files of a managed table whatever the caller asked for.
    try {
      LegacyHmsCalls.truncateTable(hms, DB, "t", Lists.newArrayList("p=a"), false);
      fail("expected InvalidOperationException");
    } catch (InvalidOperationException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("keeping its data"));
    }
    Mockito.verify(hms, Mockito.never()).truncate_table(anyString(), anyString(),
        any());
  }

  private static void assertNoHive4OnlyCalls() {
    assertEquals(ImmutableSet.of(), Hive3MetastoreSurface.rejectedCalls());
  }
}
