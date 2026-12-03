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
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyShort;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.DefaultMetaStoreFilterHookImpl;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.PartitionDropOptions;
import org.apache.hadoop.hive.metastore.api.AlterPartitionsRequest;
import org.apache.hadoop.hive.metastore.api.AlterPartitionsResponse;
import org.apache.hadoop.hive.metastore.api.AsyncOperationResp;
import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.CompactionInfoStruct;
import org.apache.hadoop.hive.metastore.api.CompactionType;
import org.apache.hadoop.hive.metastore.api.DataConnector;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.DeleteColumnStatisticsRequest;
import org.apache.hadoop.hive.metastore.api.DropDatabaseRequest;
import org.apache.hadoop.hive.metastore.api.DropPartitionRequest;
import org.apache.hadoop.hive.metastore.api.DropTableRequest;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.GetAllWriteEventInfoRequest;
import org.apache.hadoop.hive.metastore.api.GetLatestCommittedCompactionInfoRequest;
import org.apache.hadoop.hive.metastore.api.GetLatestCommittedCompactionInfoResponse;
import org.apache.hadoop.hive.metastore.api.GetValidWriteIdsRequest;
import org.apache.hadoop.hive.metastore.api.GetValidWriteIdsResponse;
import org.apache.hadoop.hive.metastore.api.InsertEventRequestData;
import org.apache.hadoop.hive.metastore.api.InvalidOperationException;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PartitionsRequest;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysRequest;
import org.apache.hadoop.hive.metastore.api.SetPartitionsStatsRequest;
import org.apache.hadoop.hive.metastore.api.SetPartitionsStatsResponse;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.TableValidWriteIds;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore.Iface;
import org.apache.hadoop.hive.metastore.api.TruncateTableRequest;
import org.apache.hadoop.hive.metastore.api.TruncateTableResponse;
import org.apache.hadoop.hive.metastore.api.WriteEventInfo;
import org.apache.hadoop.hive.metastore.api.WriteNotificationLogRequest;
import org.apache.hadoop.hive.metastore.api.WriteNotificationLogResponse;
import org.apache.hadoop.hive.metastore.client.ThriftHiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;
import org.mockito.Answers;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

/**
 * The fallback client over the wire: against a Hive 4 metastore, against the same
 * metastore behind the thrift surface of Hive 3.1.3, and against mocked metastores
 * that show the requests the client sends.
 */
public class ImpalaThriftHiveMetaStoreClientTest {
  private static final String DB_PREFIX = "fallback_client_db_";
  private static final Set<String> NOTHING_REJECTED = ImmutableSet.of();

  private static EmbeddedHmsTestUtil.EmbeddedHms embedded;
  private static MetastoreThriftTestServer hive4;
  private static MetastoreThriftTestServer hive3;

  @Rule
  public TestName testName = new TestName();

  private final List<ImpalaThriftHiveMetaStoreClient> clients_ = new ArrayList<>();

  private interface Call {
    void run() throws Exception;
  }

  @BeforeClass
  public static void startMetastores() throws Exception {
    try {
      embedded = EmbeddedHmsTestUtil.start();
      // The embedded metastore has no transaction store and fails the probe; a
      // metastore of Hive 4 answers it with its open transactions.
      hive4 = MetastoreThriftTestServer.start(
          EmbeddedHmsTestUtil.answeringTheProbe(embedded.hms));
      hive3 = MetastoreThriftTestServer.start(Hive3MetastoreSurface.wrap(embedded.hms));
    } catch (Exception | Error e) {
      stopMetastores();
      throw e;
    }
  }

  @AfterClass
  public static void stopMetastores() throws Exception {
    EmbeddedHmsTestUtil.closeAll(hive3, hive4, embedded);
  }

  @Before
  public void reset() {
    HmsLegacyMode.resetForTests();
    Hive3MetastoreSurface.clearRejectedCalls();
  }

  @After
  public void closeClients() {
    // The test classes share one JVM: the metastore must not stay a Hive 3 one.
    HmsLegacyMode.resetForTests();
    for (ImpalaThriftHiveMetaStoreClient client : clients_) client.close();
    clients_.clear();
  }

  @Test
  public void testHive4MetastoreIsServedByHive4Calls() throws Exception {
    ImpalaThriftHiveMetaStoreClient client = clientOf(hive4);
    assertFalse(client.isLegacyMetastore());
    assertFalse(HmsLegacyMode.isLegacy());

    runScenario(client, dbName());
  }

  @Test
  public void testHive3MetastoreIsServedByLegacyCalls() throws Exception {
    ImpalaThriftHiveMetaStoreClient client = clientOf(hive3);
    assertTrue(client.isLegacyMetastore());
    assertTrue(HmsLegacyMode.isLegacy());
    // Only the probe asked for a thrift method of Hive 4.
    assertEquals(ImmutableSet.of("get_open_txns_req"),
        Hive3MetastoreSurface.rejectedCalls());

    Hive3MetastoreSurface.clearRejectedCalls();
    runScenario(client, dbName());
    assertEquals(NOTHING_REJECTED, Hive3MetastoreSurface.rejectedCalls());
  }

  @Test
  public void testHive4OnlyApisOnAHive3Metastore() throws Exception {
    ImpalaThriftHiveMetaStoreClient client = clientOf(hive3);
    Hive3MetastoreSurface.clearRejectedCalls();

    // Hive data connectors are read as none, writing them fails explicitly.
    assertTrue(client.getAllDataConnectorNames().isEmpty());
    assertNotBeforeHive4(() -> client.createDataConnector(new DataConnector()));
    assertNotBeforeHive4(() -> client.getDataConnector("ds"));
    assertNotBeforeHive4(() -> client.dropDataConnector("ds", false, false));
    assertNotBeforeHive4(() -> client.markCompacted(new CompactionInfoStruct()));

    // Hive 3 has no write event log and no committed compactions: both are empty.
    assertTrue(client.getLatestCommittedCompactionInfo(
        new GetLatestCommittedCompactionInfoRequest(DB_PREFIX + "apis", "t"))
        .getCompactions().isEmpty());
    assertTrue(client.getAllWriteEventInfo(new GetAllWriteEventInfoRequest()).isEmpty());
    // Nothing writes into a log the metastore does not have.
    client.addWriteNotificationLog(new WriteNotificationLogRequest());
    assertEquals(NOTHING_REJECTED, Hive3MetastoreSurface.rejectedCalls());
  }

  @Test
  public void testStatisticsAndTransactionsOnAHive3Metastore() throws Exception {
    // The embedded metastore has no tables for statistics and transactions: the
    // endpoint is a mock that answers like a Hive 3.1.3 metastore.
    String db = DB_PREFIX + "mock";
    Table tbl = EmbeddedHmsTestUtil.newTable(db, "stats", false, false, false);
    ColumnStatistics stats = EmbeddedHmsTestUtil.newColStats(tbl, null);
    Iface hms = hive3Mock();
    Mockito.when(hms.get_open_txns()).thenReturn(EmbeddedHmsTestUtil.openTxns(3, 1L));
    Mockito.when(hms.update_table_column_statistics(stats)).thenReturn(true);
    Mockito.when(hms.delete_table_column_statistics(eq(db), eq("stats"), eq("id"), any()))
        .thenReturn(true);
    Mockito.when(hms.get_valid_write_ids(any())).thenReturn(writeIds(db + ".stats", 1));

    try (MetastoreThriftTestServer metastore = MetastoreThriftTestServer.start(hms)) {
      ImpalaThriftHiveMetaStoreClient client = clientOf(metastore);
      assertTrue(client.isLegacyMetastore());

      assertTrue(client.updateTableColumnStatistics(stats));
      DeleteColumnStatisticsRequest deleteStats =
          new DeleteColumnStatisticsRequest(db, "stats");
      deleteStats.setCol_names(Lists.newArrayList("id"));
      deleteStats.setTableLevel(true);
      assertTrue(client.deleteColumnStatistics(deleteStats));
      assertEquals(3, client.getValidTxns().getHighWatermark());
      assertEquals(1, client.getValidWriteIds(db + ".stats").getHighWatermark());
    }

    Mockito.verify(hms).update_table_column_statistics(stats);
    Mockito.verify(hms).delete_table_column_statistics(
        eq(db), eq("stats"), eq("id"), any());
    // Hive 3.1.3 rejects the request without a transaction list.
    ArgumentCaptor<GetValidWriteIdsRequest> requests =
        ArgumentCaptor.forClass(GetValidWriteIdsRequest.class);
    Mockito.verify(hms).get_valid_write_ids(requests.capture());
    assertTrue(requests.getValue().isSetValidTxnList());
  }

  /** The metastore calls of Impala and the thrift requests they turn into. */
  @Test
  public void testRequestsOfAHive3Metastore() throws Exception {
    String db = DB_PREFIX + "requests";
    Table tbl = EmbeddedHmsTestUtil.newTable(db, "t", true, false, false);
    Partition part = EmbeddedHmsTestUtil.newPartition(tbl, "a");
    List<String> values = Lists.newArrayList("a");
    EnvironmentContext context =
        new EnvironmentContext(ImmutableMap.of("exclusive.read", "true"));
    Iface hms = hive3Mock();
    Mockito.doThrow(new NoSuchObjectException("t is gone"))
        .when(hms).drop_table(db, "t", false);
    Mockito.when(hms.get_open_txns()).thenReturn(EmbeddedHmsTestUtil.openTxns(0));
    Mockito.when(hms.get_valid_write_ids(any())).thenReturn(writeIds(db + ".t", 1));
    Mockito.when(hms.get_database(db))
        .thenReturn(EmbeddedHmsTestUtil.newDatabase(db));
    Mockito.when(hms.get_partition_names(eq(db), eq("t"), anyShort()))
        .thenReturn(Lists.newArrayList("p=a"));

    try (MetastoreThriftTestServer metastore = MetastoreThriftTestServer.start(hms)) {
      ImpalaThriftHiveMetaStoreClient client = clientOf(metastore);

      // A missing table is ignored only with IF EXISTS; the environment context
      // travels.
      client.dropTable("hive", db, "t", false, true, null);
      Mockito.verify(hms).drop_table(db, "t", false);
      client.dropTable("hive", db, "t", true, false, context);
      Mockito.verify(hms).drop_table_with_environment_context(db, "t", true, context);

      // Null partition names truncate the whole table.
      client.truncateTable("hive", db, "t", null, null, null, 0L, true, null);
      client.truncateTable("hive", db, "t", null, Lists.newArrayList("p=a"), null, 0L,
          true, null);
      Mockito.verify(hms).truncate_table(db, "t", null);
      Mockito.verify(hms).truncate_table(db, "t", Lists.newArrayList("p=a"));
      // An empty list truncates none of them.
      client.truncateTable("hive", db, "t", null, Lists.newArrayList(), null, 0L,
          true, null);
      Mockito.verify(hms).truncate_table(db, "t", Lists.newArrayList());

      client.alter_partition(db, "t", part, null);
      Mockito.verify(hms).alter_partitions_with_environment_context(
          eq(db), eq("t"), eq(Lists.newArrayList(part)), any());

      // Partitions are dropped with their data; the context travels, a purge becomes
      // a context of its own.
      client.dropPartition(db, "t", values);
      Mockito.verify(hms).drop_partition(db, "t", values, true);
      client.dropPartition(db, "t", values, context);
      Mockito.verify(hms).drop_partition_with_environment_context(
          db, "t", values, true, context);
      client.dropPartition(db, "t", "p=a", false);
      Mockito.verify(hms).drop_partition_by_name(db, "t", "p=a", false);
      client.dropPartition(db, "t", "p=a", true, context);
      Mockito.verify(hms).drop_partition_by_name_with_environment_context(
          db, "t", "p=a", true, context);
      client.dropPartition("hive", db, "t", values,
          PartitionDropOptions.instance().purgeData(true));
      Mockito.verify(hms).drop_partition_with_environment_context(eq(db), eq("t"),
          eq(values), eq(true),
          argThat(c -> c != null && "TRUE".equals(c.getProperties().get("ifPurge"))));

      client.getDatabase("hive", db);
      Mockito.verify(hms).get_database(db);

      // The database is asked for before its drop: the metastore itself fails on
      // the drop of a database that is not there.
      String missing = db + "_missing";
      Mockito.when(hms.get_database(missing))
          .thenThrow(new NoSuchObjectException(missing));
      client.dropDatabase(dropDatabaseOf("hive", missing, true));
      assertNoSuchObject(
          () -> client.dropDatabase(dropDatabaseOf("hive", missing, false)));
      Mockito.verify(hms, Mockito.never())
          .drop_database(eq(missing), anyBoolean(), anyBoolean());

      // Another client drops the database between the check and the drop.
      String raced = db + "_raced";
      Mockito.when(hms.get_database(raced)).thenReturn(new Database());
      Mockito.doThrow(new NoSuchObjectException(raced)).when(hms)
          .drop_database(eq(raced), anyBoolean(), anyBoolean());
      client.dropDatabase(dropDatabaseOf("hive", raced, true));
      assertNoSuchObject(
          () -> client.dropDatabase(dropDatabaseOf("hive", raced, false)));

      // The maximum is shortened like the Hive client does it.
      client.listPartitionNames("hive", db, "t", Integer.MAX_VALUE);
      client.listPartitionNames("hive", db, "t", 5);
      Mockito.verify(hms).get_partition_names(db, "t", (short) 32767);
      Mockito.verify(hms).get_partition_names(db, "t", (short) 5);
    }
  }

  /**
   * A metastore before Hive 4 knows the catalog of a database only from its name: a
   * plain name is a database of the default catalog, a call for another catalog must
   * not reach it.
   */
  @Test
  public void testTheCatalogOfADatabaseTravelsInItsName() throws Exception {
    String db = DB_PREFIX + "catalog";
    String finance = "@finance#" + db;
    Database database = EmbeddedHmsTestUtil.newDatabase(db);
    Table tbl = EmbeddedHmsTestUtil.newTable(db, "t", true, false, false);
    Partition part = EmbeddedHmsTestUtil.newPartition(tbl, "a");
    List<String> values = Lists.newArrayList("a");
    Iface hms = hive3Mock();
    Mockito.when(hms.get_database(db)).thenReturn(database);
    Mockito.when(hms.get_database(finance)).thenReturn(database);
    Mockito.when(hms.get_partition(finance, "t", values)).thenReturn(part);
    Mockito.when(hms.get_partitions(eq(finance), eq("t"), anyShort()))
        .thenReturn(Lists.newArrayList(part));
    Mockito.when(hms.get_partition_names(eq(finance), eq("t"), anyShort()))
        .thenReturn(Lists.newArrayList("p=a"));

    try (MetastoreThriftTestServer metastore = MetastoreThriftTestServer.start(hms)) {
      ImpalaThriftHiveMetaStoreClient client = clientOf(metastore);

      // The database of the default catalog keeps its plain name.
      client.getDatabase("hive", db);
      client.getDatabase("HIVE", db);
      client.getDatabase(null, db);
      Mockito.verify(hms, Mockito.times(3)).get_database(db);
      Mockito.verify(hms, Mockito.never()).get_database(finance);

      client.getDatabase("finance", db);
      Mockito.verify(hms).get_database(finance);
      client.alterDatabase("finance", db, database);
      Mockito.verify(hms).alter_database(finance, database);
      client.dropDatabase(dropDatabaseOf("finance", db, false));
      Mockito.verify(hms).drop_database(finance, true, true);
      client.dropTable("finance", db, "t", true, false, null);
      Mockito.verify(hms).drop_table(finance, "t", true);
      client.truncateTable("finance", db, "t", null, null, null, 0L, true, null);
      Mockito.verify(hms).truncate_table(finance, "t", null);
      client.alter_table("finance", db, "t", tbl, null, null);
      Mockito.verify(hms).alter_table_with_environment_context(
          eq(finance), eq("t"), eq(tbl), any());
      client.alter_partition("finance", db, "t", part, null);
      Mockito.verify(hms).alter_partitions_with_environment_context(
          eq(finance), eq("t"), eq(Lists.newArrayList(part)), any());
      client.dropPartition("finance", db, "t", "p=a", true);
      Mockito.verify(hms).drop_partition_by_name(finance, "t", "p=a", true);
      client.dropPartition("finance", db, "t", values,
          PartitionDropOptions.instance().deleteData(false));
      Mockito.verify(hms).drop_partition(finance, "t", values, false);
      client.getPartition("finance", db, "t", values);
      Mockito.verify(hms).get_partition(finance, "t", values);
      PartitionsRequest partitions = new PartitionsRequest(db, "t");
      partitions.setCatName("finance");
      assertEquals(1, client.getPartitionsRequest(partitions).getPartitionsSize());
      Mockito.verify(hms).get_partitions(eq(finance), eq("t"), anyShort());
      client.listPartitionNames("finance", db, "t", 5);
      Mockito.verify(hms).get_partition_names(finance, "t", (short) 5);
    }
  }

  /**
   * What Hive 3.1.3 would do differently from what the caller asked for is refused
   * before anything reaches the metastore.
   */
  @Test
  public void testWhatAHive3MetastoreCannotDoIsRefused() throws Exception {
    String db = DB_PREFIX + "refused";
    Database database = EmbeddedHmsTestUtil.newDatabase(db);
    database.setManagedLocationUri("file:///tmp/managed/" + db);
    Iface hms = hive3Mock();
    Mockito.doThrow(new NoSuchObjectException("db is gone"))
        .when(hms).drop_database(db, true, true);
    Mockito.when(hms.get_database(db)).thenThrow(new NoSuchObjectException("db is gone"));
    Mockito.when(hms.get_open_txns()).thenReturn(EmbeddedHmsTestUtil.openTxns(0));
    Mockito.when(hms.get_valid_write_ids(any())).thenReturn(writeIds(db + ".t", 1));

    try (MetastoreThriftTestServer metastore = MetastoreThriftTestServer.start(hms)) {
      ImpalaThriftHiveMetaStoreClient client = clientOf(metastore);

      // Hive 3.1.3 drops the managed location and deletes the data whatever the
      // caller asked for, and ignores the write id of a valid write ids request.
      assertNotBeforeHive4(() -> client.createDatabase(database));
      assertNotBeforeHive4(() -> client.truncateTable(
          "hive", db, "t", null, null, null, 0L, false, null));
      assertNotBeforeHive4(() -> client.getValidWriteIds(db + ".t", 5L));
      Mockito.verify(hms, Mockito.never()).create_database(any());
      Mockito.verify(hms, Mockito.never())
          .truncate_table(anyString(), anyString(), any());
      assertEquals(1, client.getValidWriteIds(db + ".t").getHighWatermark());
      ArgumentCaptor<GetValidWriteIdsRequest> ids =
          ArgumentCaptor.forClass(GetValidWriteIdsRequest.class);
      Mockito.verify(hms).get_valid_write_ids(ids.capture());
      assertFalse(ids.getValue().isSetWriteId());

      // A missing database is ignored only when the request allows it.
      client.dropDatabase(dropDatabaseOf("hive", db, true));
      assertNoSuchObject(() -> client.dropDatabase(dropDatabaseOf("hive", db, false)));
    }
  }

  /** The metastore filter hook of the configuration hides what it does not serve. */
  @Test
  public void testTheFilterHookAppliesToAHive3Metastore() throws Exception {
    assertTheFilterHookApplies(hive3);
  }

  @Test
  public void testTheFilterHookAppliesToAHive4Metastore() throws Exception {
    assertTheFilterHookApplies(hive4);
  }

  private void assertTheFilterHookApplies(MetastoreThriftTestServer endpoint)
      throws Exception {
    HiveConf conf = EmbeddedHmsTestUtil.remoteConf(embedded.conf, endpoint.uri());
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.FILTER_HOOK,
        SecretFilter.class.getName());
    MetastoreConf.setBoolVar(conf,
        MetastoreConf.ConfVars.METASTORE_CLIENT_FILTER_ENABLED, true);
    ImpalaThriftHiveMetaStoreClient client =
        new ImpalaThriftHiveMetaStoreClient(conf, false);
    clients_.add(client);
    String db = dbName();

    client.createDatabase(EmbeddedHmsTestUtil.newDatabase(db));
    client.createDatabase(EmbeddedHmsTestUtil.newDatabase(db + "_secret"));
    assertNoSuchObject(() -> client.getDatabase(db + "_secret"));
    client.createTable(EmbeddedHmsTestUtil.newTable(db, "t", true, false, false));
    Table tbl = client.getTable(db, "t");
    client.add_partitions(Lists.newArrayList(
        EmbeddedHmsTestUtil.newPartition(tbl, "a"),
        EmbeddedHmsTestUtil.newPartition(tbl, "secret")));

    assertEquals(Lists.newArrayList("p=a"),
        client.listPartitionNames("hive", db, "t", -1));
    assertEquals(1,
        client.getPartitionsRequest(new PartitionsRequest(db, "t")).getPartitionsSize());
    assertEquals(1, client.getPartitionsByNames(db, "t",
        Lists.newArrayList("p=a", "p=secret")).size());
    assertEquals("a", client.getPartition(db, "t", Lists.newArrayList("a"))
        .getValues().get(0));
    assertNoSuchObject(
        () -> client.getPartition(db, "t", Lists.newArrayList("secret")));
  }

  /** Hides the partitions and databases whose name contains "secret". */
  public static class SecretFilter extends DefaultMetaStoreFilterHookImpl {
    public SecretFilter(Configuration conf) {
      super(conf);
    }

    @Override
    public Database filterDatabase(Database db) {
      return db.getName().contains("secret") ? null : db;
    }

    @Override
    public Partition filterPartition(Partition partition) {
      return partition.getValues().contains("secret") ? null : partition;
    }

    @Override
    public List<Partition> filterPartitions(List<Partition> partitions) {
      return partitions.stream()
          .filter(partition -> filterPartition(partition) != null)
          .collect(Collectors.toList());
    }

    @Override
    public List<String> filterPartitionNames(String catName, String dbName,
        String tableName, List<String> names) {
      return names.stream()
          .filter(name -> !name.contains("secret"))
          .collect(Collectors.toList());
    }
  }

  /** The same metastore calls against a Hive 4 metastore, for what they send there. */
  @Test
  public void testRequestsOfAHive4Metastore() throws Exception {
    String db = DB_PREFIX + "requests4";
    Table tbl = EmbeddedHmsTestUtil.newTable(db, "t", true, false, false);
    Partition part = EmbeddedHmsTestUtil.newPartition(tbl, "a");
    ColumnStatistics stats = EmbeddedHmsTestUtil.newColStats(tbl, null);
    EnvironmentContext context =
        new EnvironmentContext(ImmutableMap.of("exclusive.read", "true"));
    DataConnector connector = new DataConnector();
    connector.setName("ds");
    Iface hms = Mockito.mock(Iface.class);
    Mockito.when(hms.get_open_txns_req(any()))
        .thenReturn(EmbeddedHmsTestUtil.openTxns(3));
    Mockito.when(hms.get_dataconnectors()).thenReturn(Lists.newArrayList("ds"));
    Mockito.when(hms.get_dataconnector_req(any())).thenReturn(connector);
    Mockito.when(hms.get_valid_write_ids(any())).thenReturn(writeIds(db + ".t", 1));
    Mockito.when(hms.update_table_column_statistics_req(any()))
        .thenReturn(new SetPartitionsStatsResponse(true));
    Mockito.when(hms.delete_column_statistics_req(any())).thenReturn(true);
    Mockito.when(hms.get_all_write_event_info(any()))
        .thenReturn(Lists.newArrayList(writeEvent(db)));
    Mockito.when(hms.get_latest_committed_compaction_info(any()))
        .thenReturn(compactions(compaction(db, "t")));
    AsyncOperationResp finished = new AsyncOperationResp("");
    finished.setFinished(true);
    Mockito.when(hms.drop_table_req(any())).thenReturn(finished);
    Mockito.when(hms.drop_partition_req(any())).thenReturn(true);
    Mockito.when(hms.fetch_partition_names_req(any()))
        .thenReturn(Lists.newArrayList("p=a"));
    Mockito.when(hms.add_write_notification_log(any()))
        .thenReturn(new WriteNotificationLogResponse());
    Mockito.when(hms.truncate_table_req(any()))
        .thenReturn(new TruncateTableResponse());
    Mockito.when(hms.alter_partitions_req(any()))
        .thenReturn(new AlterPartitionsResponse());

    try (MetastoreThriftTestServer metastore = MetastoreThriftTestServer.start(hms)) {
      ImpalaThriftHiveMetaStoreClient client = clientOf(metastore);
      assertFalse(client.isLegacyMetastore());

      assertEquals(Lists.newArrayList("ds"), client.getAllDataConnectorNames());
      assertEquals("ds", client.getDataConnector("ds").getName());
      client.createDataConnector(connector);
      Mockito.verify(hms).create_dataconnector_req(any());
      client.dropDataConnector("ds", false, false);
      Mockito.verify(hms).drop_dataconnector_req(any());

      assertEquals(3, client.getValidTxns().getHighWatermark());
      assertEquals(1, client.getValidWriteIds(db + ".t").getHighWatermark());

      assertTrue(client.updateTableColumnStatistics(stats));
      ArgumentCaptor<SetPartitionsStatsRequest> written =
          ArgumentCaptor.forClass(SetPartitionsStatsRequest.class);
      Mockito.verify(hms).update_table_column_statistics_req(written.capture());
      assertEquals(Lists.newArrayList(stats), written.getValue().getColStats());
      DeleteColumnStatisticsRequest deleteStats =
          new DeleteColumnStatisticsRequest(db, "t");
      deleteStats.setCol_names(Lists.newArrayList("id"));
      deleteStats.setTableLevel(true);
      assertTrue(client.deleteColumnStatistics(deleteStats));
      Mockito.verify(hms).delete_column_statistics_req(deleteStats);

      assertEquals(Lists.newArrayList(writeEvent(db)),
          client.getAllWriteEventInfo(new GetAllWriteEventInfoRequest(1L)));
      InsertEventRequestData files = new InsertEventRequestData();
      files.setFilesAdded(Lists.newArrayList("file://warehouse/file"));
      client.addWriteNotificationLog(
          new WriteNotificationLogRequest(1L, 1L, db, "t", files));
      Mockito.verify(hms).add_write_notification_log(any());
      assertEquals(Lists.newArrayList(compaction(db, "t")),
          client.getLatestCommittedCompactionInfo(
              new GetLatestCommittedCompactionInfoRequest(db, "t"))
              .getCompactions());
      client.markCompacted(compaction(db, "t"));
      Mockito.verify(hms).mark_compacted(any());

      client.dropTable("hive", db, "t", true, false, context);
      ArgumentCaptor<DropTableRequest> dropped =
          ArgumentCaptor.forClass(DropTableRequest.class);
      Mockito.verify(hms, Mockito.atLeastOnce()).drop_table_req(dropped.capture());
      assertEquals(db, dropped.getValue().getDbName());
      assertTrue(dropped.getValue().isDeleteData());
      assertEquals(context, dropped.getValue().getEnvContext());

      client.truncateTable("hive", db, "t", null, Lists.newArrayList("p=a"), null, 0L,
          true, null);
      ArgumentCaptor<TruncateTableRequest> truncated =
          ArgumentCaptor.forClass(TruncateTableRequest.class);
      Mockito.verify(hms).truncate_table_req(truncated.capture());
      assertEquals(Lists.newArrayList("p=a"), truncated.getValue().getPartNames());

      client.alter_partition(db, "t", part, null);
      ArgumentCaptor<AlterPartitionsRequest> altered =
          ArgumentCaptor.forClass(AlterPartitionsRequest.class);
      Mockito.verify(hms).alter_partitions_req(altered.capture());
      assertEquals(Lists.newArrayList(part), altered.getValue().getPartitions());

      assertTrue(client.dropPartition("hive", db, "t", "p=a", true));
      ArgumentCaptor<DropPartitionRequest> droppedPartition =
          ArgumentCaptor.forClass(DropPartitionRequest.class);
      Mockito.verify(hms).drop_partition_req(droppedPartition.capture());
      assertEquals("p=a", droppedPartition.getValue().getPartName());
      assertTrue(droppedPartition.getValue().isDeleteData());

      assertEquals(Lists.newArrayList("p=a"),
          client.listPartitionNames("hive", db, "t", 5));
      ArgumentCaptor<PartitionsRequest> names =
          ArgumentCaptor.forClass(PartitionsRequest.class);
      Mockito.verify(hms).fetch_partition_names_req(names.capture());
      assertEquals((short) 5, names.getValue().getMaxParts());
    }
  }

  @Test
  public void testModeOnNeedsNoProbe() throws Exception {
    HmsLegacyMode.init(HmsLegacyMode.Mode.ON);

    ImpalaThriftHiveMetaStoreClient client = clientOf(hive3);

    assertTrue(client.isLegacyMetastore());
    assertTrue(HmsLegacyMode.isLegacy());
    assertEquals(NOTHING_REJECTED, Hive3MetastoreSurface.rejectedCalls());
  }

  @Test
  public void testModeOffNeedsNoProbe() throws Exception {
    HmsLegacyMode.init(HmsLegacyMode.Mode.OFF);

    ImpalaThriftHiveMetaStoreClient client = clientOf(hive3);

    assertFalse(client.isLegacyMetastore());
    assertFalse(HmsLegacyMode.isLegacy());
    // The metastore is not asked for a method of Hive 4.
    assertEquals(NOTHING_REJECTED, Hive3MetastoreSurface.rejectedCalls());
  }

  @Test
  public void testFailedProbeKeepsTheHive4Calls() throws Exception {
    // The metastore fails the probe with an error that says nothing about its version:
    // an internal one, or the one of a Hive 4 metastore without a transaction store.
    // The probe declares no exceptions, so both arrive as an internal error.
    for (TException error : Lists.newArrayList(
        new TApplicationException(TApplicationException.INTERNAL_ERROR, "broken"),
        new MetaException("no transaction store"))) {
      Iface hms = Mockito.mock(Iface.class, invocation -> { throw error; });
      try (MetastoreThriftTestServer metastore = MetastoreThriftTestServer.start(hms)) {
        ImpalaThriftHiveMetaStoreClient client = clientOf(metastore);
        assertFalse(client.isLegacyMetastore());
        assertFalse(HmsLegacyMode.isLegacy());

        // The client still talks to the metastore the Hive 4 way.
        try {
          client.getDatabase("hive", DB_PREFIX + "broken");
          fail("expected " + error.getClass().getSimpleName());
        } catch (TException e) {
          assertEquals(error.getClass(), e.getClass());
        }
        Mockito.verify(hms).get_database_req(any());
      }
    }
  }

  @Test
  public void testFailedProbeGoesWithWhatTheProcessFoundOut() throws Exception {
    // Every call fails with an error that says nothing about the version.
    Iface hms = Mockito.mock(Iface.class, invocation -> {
      throw new TApplicationException(TApplicationException.INTERNAL_ERROR, "broken");
    });
    // Another client found the metastore to be one before Hive 4.
    HmsLegacyMode.markLegacy();
    try (MetastoreThriftTestServer metastore = MetastoreThriftTestServer.start(hms)) {
      ImpalaThriftHiveMetaStoreClient client = clientOf(metastore);
      assertTrue(client.isLegacyMetastore());
      assertTrue(HmsLegacyMode.isLegacy());

      // The calls of Hive 3 reach a metastore of Hive 4 too.
      try {
        client.getDatabase("hive", DB_PREFIX + "broken");
        fail("expected TApplicationException");
      } catch (TApplicationException e) {
        assertEquals(TApplicationException.INTERNAL_ERROR, e.getType());
      }
      Mockito.verify(hms).get_database(DB_PREFIX + "broken");
    }
  }

  @Test
  public void testUnansweredProbeFailsTheClient() throws Exception {
    // The metastore does not answer the probe: nothing is known about it, the client
    // is like one that cannot connect, and the mark of the process stays unset.
    assertUnansweredProbeFailsTheClient(false);
  }

  @Test
  public void testUnansweredProbeKeepsTheMark() throws Exception {
    assertUnansweredProbeFailsTheClient(true);
  }

  /** The probe gets no answer; the mark of the process is set or not. */
  private void assertUnansweredProbeFailsTheClient(boolean marked) throws Exception {
    Iface silent = Mockito.mock(Iface.class);
    Mockito.when(silent.get_open_txns_req(any()))
        .thenThrow(new TTransportException("read timed out"));
    ImpalaThriftHiveMetaStoreClient client = Mockito.spy(clientOf(hive4));
    Mockito.doReturn(silent).when(client).getClient();
    if (marked) HmsLegacyMode.markLegacy();

    try {
      client.detectLegacy();
      fail("expected MetaException");
    } catch (MetaException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("did not answer"));
    }
    assertEquals(marked, HmsLegacyMode.isLegacy());
  }

  @Test
  public void testAFailedProbeClosesTheConnection() throws Exception {
    // The metastore takes the connection and does not answer the probe in time.
    try (MetastoreThriftTestServer metastore = MetastoreThriftTestServer.start(
        metastoreAnsweringTheProbe(new AtomicBoolean()))) {
      AtomicInteger connections = ThriftHiveMetaStoreClient.getConnCount();
      int before = connections.get();
      try {
        new ImpalaThriftHiveMetaStoreClient(probeConf(metastore), false);
        fail("expected MetaException");
      } catch (MetaException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("did not answer"));
      }
      // The client that was not created keeps no connection.
      assertEquals(before, connections.get());
    }
  }

  @Test
  public void testAFailedProbeOnReconnectClosesTheConnection() throws Exception {
    AtomicBoolean answering = new AtomicBoolean(true);
    try (MetastoreThriftTestServer metastore =
        MetastoreThriftTestServer.start(metastoreAnsweringTheProbe(answering))) {
      ImpalaThriftHiveMetaStoreClient client =
          new ImpalaThriftHiveMetaStoreClient(probeConf(metastore), false);
      clients_.add(client);
      AtomicInteger connections = ThriftHiveMetaStoreClient.getConnCount();
      int before = connections.get();
      // The metastore stops answering before the client connects again.
      answering.set(false);

      try {
        client.reconnect();
        fail("expected MetaException");
      } catch (MetaException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("did not answer"));
      }
      // The client of the failed reconnect keeps no connection, not even its old one.
      assertEquals(before - 1, connections.get());
      // Like a client that cannot connect, it is not usable until it connects again.
      try {
        client.getDatabase("hive", DB_PREFIX + "reconnected");
        fail("expected TTransportException");
      } catch (TTransportException e) {
        // expected
      }
    }
  }

  /** A metastore of Hive 4 that answers the probe while the flag is set. */
  private static Iface metastoreAnsweringTheProbe(AtomicBoolean answering)
      throws TException {
    Iface metastore = Mockito.mock(Iface.class);
    Mockito.when(metastore.get_open_txns_req(any())).thenAnswer(invocation -> {
      // Longer than the client waits for the probe and for its shutdown.
      if (!answering.get()) Thread.sleep(10_000L);
      return EmbeddedHmsTestUtil.openTxns(0);
    });
    return metastore;
  }

  /** The conf of a client that waits a second for an answer of the metastore. */
  private static HiveConf probeConf(MetastoreThriftTestServer metastore) {
    HiveConf conf = EmbeddedHmsTestUtil.remoteConf(embedded.conf, metastore.uri());
    MetastoreConf.setTimeVar(conf, MetastoreConf.ConfVars.CLIENT_SOCKET_TIMEOUT,
        1000, TimeUnit.MILLISECONDS);
    return conf;
  }

  @Test
  public void testReconnectAsksTheMetastoreAgain() throws Exception {
    AtomicBoolean hive3BehindTheAddress = new AtomicBoolean();
    // Thrift servers differ in how they name an unknown method.
    Iface hms = Mockito.mock(Iface.class, invocation -> {
      if (invocation.getMethod().getName().equals("get_open_txns_req")) {
        if (hive3BehindTheAddress.get()) {
          throw new TApplicationException(TApplicationException.WRONG_METHOD_NAME,
              "Invalid method name: 'get_open_txns_req'");
        }
        return EmbeddedHmsTestUtil.openTxns(0);
      }
      return Answers.RETURNS_DEFAULTS.answer(invocation);
    });
    try (MetastoreThriftTestServer metastore = MetastoreThriftTestServer.start(hms)) {
      ImpalaThriftHiveMetaStoreClient client = clientOf(metastore);
      assertFalse(client.isLegacyMetastore());

      // A metastore of Hive 3 replaces the one of Hive 4 behind the address.
      hive3BehindTheAddress.set(true);
      client.reconnect();
      assertTrue(client.isLegacyMetastore());
      // The mark of the process follows what the metastore answered.
      assertTrue(HmsLegacyMode.isLegacy());

      // And back: the part of the process without a client asks the mark, the reload
      // events are sent again.
      hive3BehindTheAddress.set(false);
      client.reconnect();
      assertFalse(client.isLegacyMetastore());
      assertFalse(HmsLegacyMode.isLegacy());
    }
  }

  @Test
  public void testModeAutoKeepsWhatTheClientsFoundOut() {
    // The backend configuration is created more than once on a coordinator.
    HmsLegacyMode.init(HmsLegacyMode.Mode.AUTO);
    HmsLegacyMode.markLegacy();
    HmsLegacyMode.init(HmsLegacyMode.Mode.AUTO);
    assertTrue(HmsLegacyMode.isLegacy());

    HmsLegacyMode.init(HmsLegacyMode.Mode.ON);
    assertTrue(HmsLegacyMode.isLegacy());
    HmsLegacyMode.init(HmsLegacyMode.Mode.OFF);
    assertFalse(HmsLegacyMode.isLegacy());
  }

  private String dbName() {
    return DB_PREFIX + testName.getMethodName().replace("test", "").toLowerCase();
  }

  /** A fallback client connected to the endpoint; it is closed after the test. */
  private ImpalaThriftHiveMetaStoreClient clientOf(
      MetastoreThriftTestServer endpoint) throws Exception {
    ImpalaThriftHiveMetaStoreClient client = new ImpalaThriftHiveMetaStoreClient(
        EmbeddedHmsTestUtil.remoteConf(embedded.conf, endpoint.uri()), false);
    clients_.add(client);
    return client;
  }

  /** A metastore that answers the probe like Hive 3.1.3 and nothing else. */
  private static Iface hive3Mock() throws Exception {
    Iface hms = Mockito.mock(Iface.class);
    Mockito.when(hms.get_open_txns_req(any())).thenThrow(
        new TApplicationException(TApplicationException.UNKNOWN_METHOD,
            "Invalid method name: 'get_open_txns_req'"));
    return hms;
  }

  /** The call fails before it reaches the metastore, with an error that says why. */
  private static void assertNotBeforeHive4(Call call) throws Exception {
    try {
      call.run();
      fail("expected InvalidOperationException");
    } catch (InvalidOperationException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("predates Hive 4"));
    }
  }

  private static void assertNoSuchObject(Call call) throws Exception {
    try {
      call.run();
      fail("expected NoSuchObjectException");
    } catch (NoSuchObjectException e) {
      // expected
    }
  }

  private static DropDatabaseRequest dropDatabaseOf(String catalog, String db,
      boolean ignoreUnknownDb) {
    DropDatabaseRequest req = new DropDatabaseRequest();
    req.setName(db);
    req.setCatalogName(catalog);
    req.setDeleteData(true);
    req.setCascade(true);
    req.setIgnoreUnknownDb(ignoreUnknownDb);
    return req;
  }

  private static GetValidWriteIdsResponse writeIds(String table, long highWatermark) {
    TableValidWriteIds tableWriteIds = new TableValidWriteIds();
    tableWriteIds.setFullTableName(table);
    tableWriteIds.setWriteIdHighWaterMark(highWatermark);
    tableWriteIds.setInvalidWriteIds(Lists.newArrayList());
    tableWriteIds.setMinOpenWriteId(Long.MAX_VALUE);
    tableWriteIds.setAbortedBits(new byte[0]);
    GetValidWriteIdsResponse response = new GetValidWriteIdsResponse();
    response.setTblValidWriteIds(Lists.newArrayList(tableWriteIds));
    return response;
  }

  private static CompactionInfoStruct compaction(String db, String table) {
    CompactionInfoStruct compaction = new CompactionInfoStruct();
    compaction.setId(1);
    compaction.setDbname(db);
    compaction.setTablename(table);
    compaction.setType(CompactionType.MINOR);
    return compaction;
  }

  private static GetLatestCommittedCompactionInfoResponse compactions(
      CompactionInfoStruct... compactions) {
    GetLatestCommittedCompactionInfoResponse response =
        new GetLatestCommittedCompactionInfoResponse();
    response.setCompactions(Lists.newArrayList(compactions));
    return response;
  }

  private static WriteEventInfo writeEvent(String db) {
    WriteEventInfo event = new WriteEventInfo();
    event.setWriteId(1);
    event.setDatabase(db);
    event.setTable("t");
    event.setFiles("file://warehouse/file");
    return event;
  }

  /**
   * The metastore calls Impala makes for databases, tables and partitions.
   */
  private static void runScenario(IMetaStoreClient c, String db) throws Exception {
    c.createDatabase(EmbeddedHmsTestUtil.newDatabase(db));
    assertEquals(db, c.getDatabase(db).getName());
    Database database = c.getDatabase(db);
    database.setDescription("changed");
    c.alterDatabase("hive", db, database);
    assertEquals("changed", c.getDatabase(db).getDescription());

    Table parent = EmbeddedHmsTestUtil.newTable(db, "parent", false, false, false);
    c.createTable(parent);
    Table child = EmbeddedHmsTestUtil.newTable(db, "child", true, false, false);
    c.createTableWithConstraints(child,
        Lists.newArrayList(EmbeddedHmsTestUtil.primaryKey(db, "child", "id", "child_pk")),
        Lists.newArrayList(), null, null, null, null);
    assertEquals(1, c.getPrimaryKeys(new PrimaryKeysRequest(db, "child")).size());

    Table stored = c.getTable(db, "child");
    c.add_partitions(Lists.newArrayList(
        EmbeddedHmsTestUtil.newPartition(stored, "a"),
        EmbeddedHmsTestUtil.newPartition(stored, "b")));
    assertEquals(2,
        c.getPartitionsRequest(new PartitionsRequest(db, "child")).getPartitionsSize());
    assertEquals(Lists.newArrayList("p=a", "p=b"),
        c.listPartitionNames("hive", db, "child", -1));
    assertEquals(2, c.getPartitionsByNames(db, "child",
        Lists.newArrayList("p=a", "p=b")).size());
    assertEquals("a", c.getPartition(db, "child", Lists.newArrayList("a"))
        .getValues().get(0));

    stored.putToParameters("marker", "1");
    c.alter_table("hive", db, "child", stored, null, null);
    assertEquals("1", c.getTable(db, "child").getParameters().get("marker"));
    Partition partition = c.getPartition(db, "child", Lists.newArrayList("a"));
    partition.putToParameters("marker", "1");
    c.alter_partition(db, "child", partition, null);
    assertEquals("1", c.getPartition(db, "child", Lists.newArrayList("a"))
        .getParameters().get("marker"));
    partition.putToParameters("marker", "2");
    c.alter_partitions(db, "child", Lists.newArrayList(partition), null, null, 0L);
    assertEquals("2", c.getPartition(db, "child", Lists.newArrayList("a"))
        .getParameters().get("marker"));

    c.truncateTable("hive", db, "child", null, Lists.newArrayList("p=b"), null, 0L, true,
        null);
    assertTrue(c.dropPartition(db, "child", Lists.newArrayList("b"), true));
    c.dropTable("hive", db, "child", true, false);
    c.dropTable("hive", db, "parent", true, false);
    c.dropDatabase(db, true, false, true);
    assertFalse(c.tableExists(db, "child"));
  }
}
