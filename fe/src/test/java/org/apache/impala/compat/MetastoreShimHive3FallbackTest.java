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

package org.apache.impala.compat;

import static org.apache.hadoop.hive.metastore.api.hive_metastoreConstants.ACCESSTYPE_NONE;
import static org.apache.hadoop.hive.metastore.api.hive_metastoreConstants.ACCESSTYPE_READONLY;
import static org.apache.hadoop.hive.metastore.api.hive_metastoreConstants.ACCESSTYPE_READWRITE;
import static org.apache.hadoop.hive.metastore.api.hive_metastoreConstants.ACCESSTYPE_WRITEONLY;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.primitives.Longs;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.hadoop.hive.common.ValidWriteIdList;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.FireEventRequest;
import org.apache.hadoop.hive.metastore.api.FireEventResponse;
import org.apache.hadoop.hive.metastore.api.InsertEventRequestData;
import org.apache.hadoop.hive.metastore.api.NotificationEvent;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.messaging.CommitTxnMessage;
import org.apache.hadoop.hive.metastore.messaging.MessageBuilder;
import org.apache.hadoop.hive.metastore.messaging.MessageEncoder;
import org.apache.hadoop.hive.metastore.messaging.MessageFactory;
import org.apache.hadoop.hive.metastore.messaging.json.JSONMessageEncoder;
import org.apache.impala.catalog.CatalogServiceCatalog;
import org.apache.impala.catalog.HdfsTable;
import org.apache.impala.catalog.MetaStoreClientPool.MetaStoreClient;
import org.apache.impala.catalog.TableWriteId;
import org.apache.impala.catalog.events.MetastoreEventsProcessor;
import org.apache.impala.catalog.metastore.HmsLegacyMode;
import org.apache.impala.common.Metrics;
import org.apache.impala.hive.common.MutableValidWriteIdList.WriteIdStatus;
import org.apache.impala.service.BackendConfig;
import org.apache.impala.service.CatalogOpExecutor;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

/**
 * The behavior of MetastoreShim that depends on the metastore being older than Hive 4.
 * The capabilities are never registered: a coordinator does not register them.
 */
public class MetastoreShimHive3FallbackTest {
  private static final byte WRITABLE = ACCESSTYPE_WRITEONLY | ACCESSTYPE_READWRITE;
  private static final String DB = "db";
  private static final String TBL = "tbl";

  private IMetaStoreClient hiveClient_;
  private MetaStoreClient metaStoreClient_;

  @Before
  public void reset() throws Exception {
    HmsLegacyMode.resetForTests();
    hiveClient_ = Mockito.mock(IMetaStoreClient.class);
    Mockito.when(hiveClient_.fireListenerEvent(any()))
        .thenReturn(eventIds(11L), eventIds(12L));
    metaStoreClient_ = Mockito.mock(MetaStoreClient.class);
    Mockito.when(metaStoreClient_.getHiveClient()).thenReturn(hiveClient_);
  }

  @After
  public void resetLegacyMode() {
    // The test classes share one JVM: the metastore must not stay a Hive 3 one.
    HmsLegacyMode.resetForTests();
  }

  @Test
  public void testAccessTypeComesFromTheMetastore() {
    Table readWrite = newTable("MANAGED_TABLE", new HashMap<>());
    readWrite.setAccessType(ACCESSTYPE_READWRITE);
    assertEquals("READWRITE", MetastoreShim.getTableAccessType(readWrite));
    assertTrue(MetastoreShim.hasTableCapability(readWrite, WRITABLE));

    // A Hive 4 metastore leaves the access type unset for a table it does not support.
    assertEquals("NONE",
        MetastoreShim.getTableAccessType(newTable("MANAGED_TABLE", new HashMap<>())));
    assertFalse(MetastoreShim.hasTableCapability(
        newTable("EXTERNAL_TABLE", new HashMap<>()), ACCESSTYPE_READONLY));
  }

  /** A table that carries an access type keeps it on a metastore before Hive 4. */
  @Test
  public void testATableWithAnAccessTypeKeepsIt() {
    HmsLegacyMode.markLegacy();
    Table computed = newTable("MANAGED_TABLE", params());
    computed.setAccessType(ACCESSTYPE_READONLY);

    assertEquals("READONLY", MetastoreShim.getTableAccessType(computed));
  }

  @Test
  public void testAccessTypeOfAHive3TableIsDerivedFromItsProperties() {
    HmsLegacyMode.markLegacy();

    assertAccess("EXTERNAL_TABLE", params(), ACCESSTYPE_READWRITE);
    assertAccess("EXTERNAL_TABLE", params("numBuckets", "4"), ACCESSTYPE_READWRITE);
    assertAccess("MANAGED_TABLE", params(), ACCESSTYPE_READWRITE);
    assertAccess("MANAGED_TABLE", params("transactional", "true"), ACCESSTYPE_READWRITE);
    assertAccess("MANAGED_TABLE",
        params("transactional", "true", "transactional_properties", "insert_only"),
        ACCESSTYPE_READWRITE);
    assertAccess("VIRTUAL_VIEW", params(), ACCESSTYPE_READONLY);
    assertAccess("MATERIALIZED_VIEW", params(), ACCESSTYPE_READONLY);
    assertAccess("UNKNOWN_TYPE", params(), ACCESSTYPE_NONE);
    // A table created by an older Impala carries its access type as a property.
    assertAccess("EXTERNAL_TABLE", params("accessType", "2"), ACCESSTYPE_READONLY);
    // A table that requires capabilities only serves a processor that has them.
    assertAccess("MANAGED_TABLE", params("OBJCAPABILITIES", "HIVEFULLACIDWRITE"),
        ACCESSTYPE_READWRITE);
    assertAccess("EXTERNAL_TABLE", params("OBJCAPABILITIES", "EXTREAD,EXTWRITE"),
        ACCESSTYPE_READWRITE);
    assertAccess("EXTERNAL_TABLE", params("OBJCAPABILITIES", "NOIMPALACAPABILITY"),
        ACCESSTYPE_NONE);
    // A table that requires a capability Impala does not have is read only, or not
    // served at all.
    assertAccess("EXTERNAL_TABLE",
        params("OBJCAPABILITIES", "EXTREAD,NOIMPALACAPABILITY"), ACCESSTYPE_READONLY);
    assertAccess("EXTERNAL_TABLE",
        params("numBuckets", "4", "OBJCAPABILITIES", "EXTREAD,NOIMPALACAPABILITY"),
        ACCESSTYPE_READONLY);
    assertAccess("MANAGED_TABLE", params("OBJCAPABILITIES", "NOIMPALACAPABILITY"),
        ACCESSTYPE_READONLY);
    // HIVEFULLACIDWRITE is enough to write a transactional table, an insert-only one
    // that requires a capability Impala does not have included.
    assertAccess("MANAGED_TABLE",
        params("transactional", "true", "transactional_properties", "insert_only",
            "OBJCAPABILITIES", "NOIMPALACAPABILITYWRITE"),
        ACCESSTYPE_READWRITE);
    assertAccess("MANAGED_TABLE",
        params("transactional", "true", "transactional_properties", "insert_only",
            "OBJCAPABILITIES", "HIVEMANAGEDINSERTWRITE,HIVECACHEINVALIDATE"),
        ACCESSTYPE_READWRITE);
    assertAccess("MANAGED_TABLE",
        params("transactional", "true", "OBJCAPABILITIES", "NOIMPALACAPABILITYWRITE"),
        ACCESSTYPE_READWRITE);
    // Hive 3 marks a table without buckets with -1: it is written like one with 0.
    assertAccess("EXTERNAL_TABLE", params("numBuckets", "-1",
        "OBJCAPABILITIES", "SPARKDECIMAL,SPARKBUCKET,EXTREAD,EXTWRITE"),
        ACCESSTYPE_READWRITE);
    assertAccess("EXTERNAL_TABLE",
        params("numBuckets", "-1", "OBJCAPABILITIES", "EXTREAD,NOIMPALACAPABILITY"),
        ACCESSTYPE_READONLY);
    assertAccess("VIRTUAL_VIEW", params("OBJCAPABILITIES", "NOIMPALACAPABILITY"),
        ACCESSTYPE_NONE);
    assertAccess("VIRTUAL_VIEW", params("OBJCAPABILITIES", "HIVESQL"),
        ACCESSTYPE_READONLY);
    assertAccess("MATERIALIZED_VIEW", params("OBJCAPABILITIES", "NOIMPALACAPABILITY"),
        ACCESSTYPE_NONE);
  }

  @Test
  public void testReloadEventIsNotSentToAHive3Metastore() throws Exception {
    HmsLegacyMode.markLegacy();

    assertTrue(MetastoreShim.fireReloadEventHelper(metaStoreClient_, true,
        Lists.newArrayList("a"), DB, TBL, new HashMap<>()).isEmpty());
    Mockito.verify(hiveClient_, Mockito.never()).fireListenerEvent(any());
  }

  @Test
  public void testReloadEventIsSentToAHive4Metastore() throws Exception {
    HmsLegacyMode.resetForTests();

    assertEquals(Lists.newArrayList(11L), MetastoreShim.fireReloadEventHelper(
        metaStoreClient_, true, Lists.newArrayList("a"), DB, TBL, new HashMap<>()));
    Mockito.verify(hiveClient_).fireListenerEvent(any());
  }

  @Test
  public void testInsertEventsGoOneByOneToAHive3Metastore() throws Exception {
    HmsLegacyMode.markLegacy();
    InsertEventRequestData partitionA = insertEvent("a");
    InsertEventRequestData partitionB = insertEvent("b");

    // The metastore answers with the identifiers of the events.
    assertEquals(Lists.newArrayList(11L, 12L), MetastoreShim.fireInsertEventHelper(
        hiveClient_, Lists.newArrayList(partitionA, partitionB),
        Lists.newArrayList(partitionA.getPartitionVal(), partitionB.getPartitionVal()),
        DB, TBL));

    ArgumentCaptor<FireEventRequest> events =
        ArgumentCaptor.forClass(FireEventRequest.class);
    Mockito.verify(hiveClient_, Mockito.times(2)).fireListenerEvent(events.capture());
    assertEquals(Lists.newArrayList("a"),
        events.getAllValues().get(0).getPartitionVals());
    assertEquals(partitionA, events.getAllValues().get(0).getData().getInsertData());
    assertEquals(Lists.newArrayList("b"),
        events.getAllValues().get(1).getPartitionVals());
    assertEquals(partitionB, events.getAllValues().get(1).getData().getInsertData());
  }

  @Test
  public void testInsertEventsAreSentInBulkToAHive4Metastore() throws Exception {
    HmsLegacyMode.resetForTests();
    InsertEventRequestData partitionA = insertEvent("a");
    InsertEventRequestData partitionB = insertEvent("b");

    assertEquals(Lists.newArrayList(11L), MetastoreShim.fireInsertEventHelper(
        hiveClient_, Lists.newArrayList(partitionA, partitionB),
        Lists.newArrayList(partitionA.getPartitionVal(), partitionB.getPartitionVal()),
        DB, TBL));

    ArgumentCaptor<FireEventRequest> events =
        ArgumentCaptor.forClass(FireEventRequest.class);
    Mockito.verify(hiveClient_).fireListenerEvent(events.capture());
    assertEquals(Lists.newArrayList(partitionA, partitionB),
        events.getValue().getData().getInsertDatas());
  }

  /**
   * Hive 3.1.3 writes its events as plain JSON, Hive 4 gzips them: an event is read
   * with the deserializer of its own format.
   */
  @Test
  public void testEventsAreReadInTheirMessageFormat() throws Exception {
    CommitTxnMessage commit = new MessageBuilder().buildCommitTxnMessage(7L, null, null);
    MessageEncoder plain = JSONMessageEncoder.getInstance();
    MessageEncoder gzipped =
        MessageFactory.getDefaultInstance(MetastoreConf.newMetastoreConf());
    NotificationEvent ofHive3 = commitTxnEvent(1, plain.getMessageFormat(),
        plain.getSerializer().serialize(commit));
    NotificationEvent ofHive4 = commitTxnEvent(2, gzipped.getMessageFormat(),
        gzipped.getSerializer().serialize(commit));

    assertEquals(Long.valueOf(7L), MetastoreEventsProcessor
        .getMessageDeserializer(ofHive3)
        .getCommitTxnMessage(ofHive3.getMessage()).getTxnId());
    assertEquals(Long.valueOf(7L), MetastoreEventsProcessor
        .getMessageDeserializer(ofHive4)
        .getCommitTxnMessage(ofHive4.getMessage()).getTxnId());

    // The configured deserializer alone cannot read the events of Hive 3.1.3.
    try {
      MetastoreEventsProcessor.getMessageDeserializer()
          .getCommitTxnMessage(ofHive3.getMessage());
      fail("expected a decoding error");
    } catch (IllegalArgumentException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("Illegal base64 character"));
    }

    // An event without a format, or of an unknown one, gets the configured one.
    Class<?> configured = MetastoreShim.getMessageDeserializer().getClass();
    assertEquals(configured,
        MetastoreShim.getMessageDeserializer((String) null).getClass());
    assertEquals(configured, MetastoreShim.getMessageDeserializer("").getClass());
    assertEquals(configured,
        MetastoreShim.getMessageDeserializer("no-such-format").getClass());
  }

  @Test
  public void testACommitWithoutWriteEventsRefreshesTheTablesOfTheTransaction()
      throws Exception {
    HmsLegacyMode.markLegacy();
    MetastoreShim.resetWarningsForTests();
    withMockedBackendConfig(() -> {
      CatalogOpExecutor catalogd =
          catalogdOfTheTransaction(committedBeforeTheRefresh_);
      // The event of Hive 3.1.3, written as plain JSON; its metastore answers with no
      // write events.
      NotificationEvent event = commitTxnEvent(50, JSONMessageEncoder.FORMAT,
          JSONMessageEncoder.getInstance().getSerializer()
              .serialize(new MessageBuilder().buildCommitTxnMessage(9L, null, null)));

      new MetastoreShim.CommitTxnEvent(catalogd, new Metrics(), event).processIfEnabled();

      CatalogServiceCatalog catalog = catalogd.getCatalog();
      // The table is refreshed as a whole, once for all the write ids of the table,
      // after its write id is committed.
      Mockito.verify(catalog).reloadTableIfExists("db", "pending", "CommitTxnEvent",
          50L, false);
      assertTrue(committedBeforeTheRefresh_.getAndSet(false));
      Mockito.verify(catalog).addWriteIdsToTable("db", "pending", 50L,
          Lists.newArrayList(6L), WriteIdStatus.COMMITTED);
      // A table that was written through catalogd is up to date, a table that is not
      // loaded has nothing cached to refresh.
      Mockito.verify(catalog, Mockito.never()).reloadTableIfExists(
          eq("db"), eq("committed"), any(), anyLong(), anyBoolean());
      Mockito.verify(catalog, Mockito.never()).reloadTableIfExists(
          eq("db"), eq("unloaded"), any(), anyLong(), anyBoolean());
      Mockito.verify(catalog).addWriteIdsToTable("db", "committed", 50L,
          Lists.newArrayList(7L), WriteIdStatus.COMMITTED);
      // The tables of the transaction are known: nothing is left to report.
      assertFalse(MetastoreShim.commitsOfOtherEnginesWarned());
    });
  }

  @Test
  public void testACommitOfAnotherEngineIsReportedOnceOnAHive3Metastore()
      throws Exception {
    HmsLegacyMode.markLegacy();
    MetastoreShim.resetWarningsForTests();
    withMockedBackendConfig(() -> {
      // No table of this catalogd waited for the write ids of transaction 10.
      CatalogOpExecutor catalogd = catalogdOfTheTransaction();
      NotificationEvent event = commitTxnEvent(51, JSONMessageEncoder.FORMAT,
          JSONMessageEncoder.getInstance().getSerializer()
              .serialize(new MessageBuilder().buildCommitTxnMessage(10L, null, null)));

      new MetastoreShim.CommitTxnEvent(catalogd, new Metrics(), event).processIfEnabled();

      assertTrue(MetastoreShim.commitsOfOtherEnginesWarned());
      Mockito.verify(catalogd.getCatalog(), Mockito.never()).reloadTableIfExists(
          any(), any(), any(), anyLong(), anyBoolean());
    });
  }

  @Test
  public void testACommitWithoutWriteEventsOnAHive4MetastoreRefreshesNothing()
      throws Exception {
    MetastoreShim.resetWarningsForTests();
    withMockedBackendConfig(() -> {
      CatalogOpExecutor catalogd = catalogdOfTheTransaction();
      NotificationEvent event = commitTxnEvent(50, "gzip(json-2.0)",
          MessageFactory.getDefaultInstance(MetastoreConf.newMetastoreConf())
              .getSerializer()
              .serialize(new MessageBuilder().buildCommitTxnMessage(9L, null, null)));

      new MetastoreShim.CommitTxnEvent(catalogd, new Metrics(), event).processIfEnabled();

      // A transaction without write events wrote nothing.
      CatalogServiceCatalog catalog = catalogd.getCatalog();
      Mockito.verify(catalog, Mockito.never()).reloadTableIfExists(
          any(), any(), any(), anyLong(), anyBoolean());
      Mockito.verify(catalog).addWriteIdsToTable("db", "pending", 50L,
          Lists.newArrayList(5L), WriteIdStatus.COMMITTED);
      // The write events of Hive 4 tell the tables of every transaction.
      assertFalse(MetastoreShim.commitsOfOtherEnginesWarned());
    });
  }

  private static NotificationEvent commitTxnEvent(long eventId, String format,
      String message) {
    NotificationEvent event = new NotificationEvent();
    event.setEventId(eventId);
    event.setEventTime(1);
    event.setEventType("COMMIT_TXN");
    event.setMessageFormat(format);
    event.setMessage(message);
    return event;
  }

  /**
   * catalogd with the tables of transaction 9: "pending" waits for its commit, the
   * write id of "committed" is known as committed already, "unloaded" is not loaded.
   */
  // Set when the write id of "pending" is committed, read when it is refreshed.
  private final AtomicBoolean committedBeforeTheRefresh_ = new AtomicBoolean();

  private static CatalogOpExecutor catalogdOfTheTransaction() throws Exception {
    return catalogdOfTheTransaction(null);
  }

  private static CatalogOpExecutor catalogdOfTheTransaction(
      AtomicBoolean committedBeforeTheRefresh) throws Exception {
    CatalogOpExecutor catalogd = Mockito.mock(CatalogOpExecutor.class);
    CatalogServiceCatalog catalog = Mockito.mock(CatalogServiceCatalog.class);
    Mockito.when(catalogd.getCatalog()).thenReturn(catalog);
    if (committedBeforeTheRefresh != null) {
      Mockito.doAnswer(invocation -> {
        committedBeforeTheRefresh.set(true);
        return null;
      }).when(catalog).addWriteIdsToTable(eq("db"), eq("pending"), anyLong(),
          eq(Lists.newArrayList(5L)), any());
      Mockito.when(catalog.reloadTableIfExists(eq("db"), eq("pending"), any(), anyLong(),
          anyBoolean())).thenAnswer(invocation -> {
            // The refresh happens after the commit, and once.
            boolean committed = committedBeforeTheRefresh.getAndSet(false);
            assertTrue("the write id is committed before the table is refreshed",
                committed);
            return true;
          });
    }
    MetaStoreClient client = Mockito.mock(MetaStoreClient.class);
    IMetaStoreClient hiveClient = Mockito.mock(IMetaStoreClient.class);
    Mockito.when(catalog.getMetaStoreClient()).thenReturn(client);
    Mockito.when(client.getHiveClient()).thenReturn(hiveClient);
    Mockito.when(hiveClient.getAllWriteEventInfo(any())).thenReturn(Lists.newArrayList());
    HdfsTable pending = loadedTable(false, 5L, 6L);
    HdfsTable committed = loadedTable(true, 7L);
    Mockito.when(catalog.getTable("db", "pending")).thenReturn(pending);
    Mockito.when(catalog.getTable("db", "committed")).thenReturn(committed);
    Mockito.when(catalog.removeWriteIds(9L)).thenReturn(ImmutableSet.of(
        new TableWriteId("db", "pending", 0, 5), new TableWriteId("db", "pending", 0, 6),
        new TableWriteId("db", "committed", 0, 7),
        new TableWriteId("db", "unloaded", 0, 8)));
    return catalogd;
  }

  private static HdfsTable loadedTable(boolean committed, long... writeIds) {
    ValidWriteIdList validWriteIds = Mockito.mock(ValidWriteIdList.class);
    for (long writeId : writeIds) {
      Mockito.when(validWriteIds.isWriteIdValid(writeId)).thenReturn(committed);
    }
    HdfsTable table = Mockito.mock(HdfsTable.class);
    Mockito.when(table.getValidWriteIds()).thenReturn(validWriteIds);
    return table;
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

  private interface Call {
    void run() throws Exception;
  }

  private static FireEventResponse eventIds(long... eventIds) {
    FireEventResponse response = new FireEventResponse();
    response.setEventIds(Longs.asList(eventIds));
    return response;
  }

  private static InsertEventRequestData insertEvent(String partition) {
    InsertEventRequestData data = new InsertEventRequestData();
    data.setFilesAdded(Lists.newArrayList("file-" + partition));
    data.setPartitionVal(Lists.newArrayList(partition));
    return data;
  }

  private static void assertAccess(String tableType, Map<String, String> parameters,
      byte expected) {
    Table tbl = newTable(tableType, parameters);
    assertEquals(tableType + " " + parameters, expected, MetastoreShim.accessTypeOf(tbl));
    // A table can be written when it is write only or read-write, as Analyzer asks.
    assertEquals((expected & WRITABLE) != 0,
        MetastoreShim.hasTableCapability(tbl, WRITABLE));
  }

  private static Table newTable(String tableType, Map<String, String> parameters) {
    Table tbl = new Table();
    tbl.setTableType(tableType);
    tbl.setParameters(parameters);
    StorageDescriptor sd = new StorageDescriptor();
    sd.setNumBuckets(Integer.parseInt(parameters.getOrDefault("numBuckets", "0")));
    tbl.setSd(sd);
    return tbl;
  }

  private static Map<String, String> params(String... keyValues) {
    Map<String, String> params = new HashMap<>();
    for (int i = 0; i < keyValues.length; i += 2) {
      params.put(keyValues[i], keyValues[i + 1]);
    }
    return params;
  }
}
