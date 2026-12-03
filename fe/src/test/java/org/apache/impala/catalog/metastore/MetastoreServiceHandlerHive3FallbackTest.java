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
import static org.mockito.ArgumentMatchers.anyString;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;

import java.util.concurrent.locks.ReentrantLock;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.AsyncOperationResp;
import org.apache.hadoop.hive.metastore.api.CurrentNotificationEventId;
import org.apache.hadoop.hive.metastore.api.DropDatabaseRequest;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.PartitionsRequest;
import org.apache.hadoop.hive.metastore.api.PrimaryKeysRequest;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore.Iface;
import org.apache.hadoop.hive.metastore.client.ThriftHiveMetaStoreClient;
import org.apache.impala.catalog.CatalogServiceCatalog;
import org.apache.impala.catalog.MetaStoreClientPool.MetaStoreClient;
import org.apache.impala.service.BackendConfig;
import org.apache.impala.service.CatalogOpExecutor;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.AdditionalAnswers;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

/**
 * The metastore endpoint of catalogd in front of a Hive 3.1.3 metastore and in front
 * of a Hive 4 one: a coordinator with the fallback client sends its thrift methods and
 * catalogd forwards them.
 */
public class MetastoreServiceHandlerHive3FallbackTest {
  private interface Call {
    void run() throws Exception;
  }

  @Before
  public void reset() {
    HmsLegacyMode.resetForTests();
    Hive3MetastoreSurface.clearRejectedCalls();
  }

  @After
  public void resetLegacyMode() {
    // The test classes share one JVM: the metastore must not stay a Hive 3 one.
    HmsLegacyMode.resetForTests();
  }

  @Test
  public void testCoordinatorCallsReachAHive3MetastoreThroughCatalogd()
      throws Exception {
    withMockedBackendConfig(() -> {
      // The metastore client of catalogd is a fallback client too: its answer to the
      // probe marks the metastore of the process.
      try (EmbeddedHmsTestUtil.EmbeddedHms metastore = EmbeddedHmsTestUtil.start();
          MetastoreThriftTestServer hive3 = MetastoreThriftTestServer.start(
              Hive3MetastoreSurface.wrap(metastore.hms));
          ImpalaThriftHiveMetaStoreClient catalogdClient = connect(metastore, hive3)) {
        assertTrue(catalogdClient.isLegacyMetastore());
        // catalogd serves a drop through its metastore client: the raw connection
        // must not see it.
        Iface rawConnection = Mockito.mock(Iface.class,
            AdditionalAnswers.delegatesTo(catalogdClient.getClient()));
        MetastoreServiceHandler catalogd =
            catalogdForwardingTo(rawConnection, catalogdClient::dropDatabase);
        try (MetastoreThriftTestServer endpoint =
            MetastoreThriftTestServer.start(catalogd)) {
          try (ImpalaThriftHiveMetaStoreClient coordinator =
              connect(metastore, endpoint)) {
            assertTrue(coordinator.isLegacyMetastore());
            Hive3MetastoreSurface.clearRejectedCalls();
            String db = "coordinator_db";

            coordinator.createDatabase(EmbeddedHmsTestUtil.newDatabase(db));
            Table child = EmbeddedHmsTestUtil.newTable(db, "child", true, false, false);
            coordinator.createTable(child);
            Table stored = coordinator.getTable(db, "child");
            coordinator.add_partitions(Lists.newArrayList(
                EmbeddedHmsTestUtil.newPartition(stored, "a"),
                EmbeddedHmsTestUtil.newPartition(stored, "b")));

            // The metastore calls of a coordinator catalog.
            assertTrue(coordinator.getAllDatabases().contains(db));
            assertEquals(db, coordinator.getDatabase(db).getName());
            assertEquals("child", coordinator.getTable(db, "child").getTableName());
            assertEquals("child",
                coordinator.getTableMeta(db, "child", null).get(0).getTableName());
            assertEquals(Lists.newArrayList("p=a", "p=b"),
                coordinator.listPartitionNames("hive", db, "child", -1));
            PartitionsRequest partitions = new PartitionsRequest(db, "child");
            assertEquals(2,
                coordinator.getPartitionsRequest(partitions).getPartitionsSize());
            assertTrue(coordinator.getPrimaryKeys(
                new PrimaryKeysRequest(db, "child")).isEmpty());

            // The DDL of a coordinator in local catalog mode goes through catalogd
            // too.
            coordinator.truncateTable("hive", db, "child", null,
                Lists.newArrayList("p=a"), null, 0L, true, null);
            coordinator.dropTable("hive", db, "child", true, false);
            coordinator.dropDatabase(db, true, false, true);
            // The metastore client of catalogd serves the drops.
            coordinator.dropDatabase("missing_" + db, true, true, true);
            Mockito.verify(rawConnection, Mockito.never())
                .drop_database(anyString(), anyBoolean(), anyBoolean());
            Mockito.verify(rawConnection, Mockito.never()).drop_database_req(any());
            assertEquals(ImmutableSet.of(), Hive3MetastoreSurface.rejectedCalls());
            // A coordinator that took the metastore for a Hive 4 one asks with
            // drop_database_req: the client of Hive 4 asks again until the answer says
            // the drop is over.
            String droppedInTheCall = "dropped_in_the_call";
            coordinator.createDatabase(EmbeddedHmsTestUtil.newDatabase(droppedInTheCall));
            DropDatabaseRequest drop = new DropDatabaseRequest();
            drop.setName(droppedInTheCall);
            drop.setDeleteData(true);
            drop.setCascade(true);
            assertTrue(catalogd.drop_database_req(drop).isFinished());
            assertFalse(catalogdClient.tableExists("hive", droppedInTheCall));
            assertEquals(ImmutableSet.of(), Hive3MetastoreSurface.rejectedCalls());
            // The database is gone in the metastore catalogd serves.
            assertFalse(catalogdClient.tableExists("hive", db));
            try {
              catalogdClient.getDatabase(db);
              fail("expected NoSuchObjectException");
            } catch (NoSuchObjectException e) {
              // expected
            }
          }
        }
      }
    });
  }

  @Test
  public void testCoordinatorDropsTheDatabaseOfAHive4Metastore() throws Exception {
    withMockedBackendConfig(() -> {
      try (EmbeddedHmsTestUtil.EmbeddedHms metastore = EmbeddedHmsTestUtil.start()) {
        // The metastore answered the probe like Hive 4: catalogd forwards the
        // asynchronous drop instead of dropping the database itself.
        Iface hive4 = Mockito.mock(Iface.class);
        Mockito.when(hive4.get_open_txns_req(any()))
            .thenReturn(EmbeddedHmsTestUtil.openTxns(0));
        AsyncOperationResp finished = new AsyncOperationResp("");
        finished.setFinished(true);
        Mockito.when(hive4.drop_database_req(any())).thenReturn(finished);
        MetastoreServiceHandler catalogd = catalogdForwardingTo(hive4);
        try (MetastoreThriftTestServer endpoint =
                MetastoreThriftTestServer.start(catalogd)) {
          try (ImpalaThriftHiveMetaStoreClient coordinator =
                  connect(metastore, endpoint)) {
            assertFalse(coordinator.isLegacyMetastore());

            coordinator.dropDatabase("coordinator_db4", true, false, true);

            ArgumentCaptor<DropDatabaseRequest> dropped =
                ArgumentCaptor.forClass(DropDatabaseRequest.class);
            Mockito.verify(hive4).drop_database_req(dropped.capture());
            assertEquals("coordinator_db4", dropped.getValue().getName());
            Mockito.verify(hive4, Mockito.never())
                .drop_database(any(), anyBoolean(), anyBoolean());
          }
        }
      }
    });
  }

  private static void withMockedBackendConfig(Call test) throws Exception {
    BackendConfig previous = BackendConfig.INSTANCE;
    BackendConfig.INSTANCE = Mockito.mock(BackendConfig.class);
    try {
      test.run();
    } finally {
      BackendConfig.INSTANCE = previous;
    }
  }

  /** A coordinator with the fallback client, connected to catalogd as to a metastore. */
  private static ImpalaThriftHiveMetaStoreClient connect(
      EmbeddedHmsTestUtil.EmbeddedHms metastore, MetastoreThriftTestServer catalogd)
      throws Exception {
    return new ImpalaThriftHiveMetaStoreClient(
        EmbeddedHmsTestUtil.remoteConf(metastore.conf, catalogd.uri()), false);
  }

  private interface DropDatabase {
    void run(DropDatabaseRequest req) throws Exception;
  }

  /**
   * catalogd in front of a metastore it reaches through the raw thrift connection;
   * the catalog behind it is mocked.
   */
  private static MetastoreServiceHandler catalogdForwardingTo(Iface hms)
      throws Exception {
    return catalogdForwardingTo(hms, req -> {});
  }

  /** catalogd in front of a metastore, a drop of a database served through its client. */
  private static MetastoreServiceHandler catalogdForwardingTo(Iface hms,
      DropDatabase dropDatabase) throws Exception {
    CatalogOpExecutor catalogOpExecutor = Mockito.mock(CatalogOpExecutor.class);
    CatalogServiceCatalog catalog = Mockito.mock(CatalogServiceCatalog.class);
    Mockito.when(catalogOpExecutor.getCatalog()).thenReturn(catalog);
    Mockito.when(catalogOpExecutor.getMetastoreDdlLock()).thenReturn(new ReentrantLock());
    MetaStoreClient client = Mockito.mock(MetaStoreClient.class);
    IMetaStoreClient hiveClient = Mockito.mock(IMetaStoreClient.class);
    ThriftHiveMetaStoreClient thriftClient =
        Mockito.mock(ThriftHiveMetaStoreClient.class);
    Mockito.when(catalog.getMetaStoreClient()).thenReturn(client);
    Mockito.when(client.getHiveClient()).thenReturn(hiveClient);
    Mockito.when(hiveClient.getThriftClient()).thenReturn(thriftClient);
    Mockito.when(hiveClient.getCurrentNotificationEventId())
        .thenReturn(new CurrentNotificationEventId(0));
    Mockito.when(thriftClient.getClient()).thenReturn(hms);
    Mockito.doAnswer(invocation -> {
      dropDatabase.run(invocation.getArgument(0));
      return null;
    }).when(hiveClient).dropDatabase(any(DropDatabaseRequest.class));
    return Mockito.mock(MetastoreServiceHandler.class, Mockito.withSettings()
        .useConstructor(catalogOpExecutor, false)
        .defaultAnswer(Mockito.CALLS_REAL_METHODS));
  }
}
