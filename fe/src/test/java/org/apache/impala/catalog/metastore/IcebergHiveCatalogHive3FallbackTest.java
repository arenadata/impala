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

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.ConfigProperties;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.hive.HiveCatalog;
import org.apache.iceberg.types.Types;
import org.apache.impala.catalog.MetaStoreClientPool;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * The Hive catalog of Iceberg with the metastore client of the pool of Impala, against
 * the thrift surface of a Hive 3.1.3 metastore and against a Hive 4 one.
 */
public class IcebergHiveCatalogHive3FallbackTest {
  private static final String DB = "iceberg_fallback_db";
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.required(1, "id", Types.IntegerType.get()));
  private static final ImmutableSet<String> NOTHING_REJECTED = ImmutableSet.of();

  private static EmbeddedHmsTestUtil.EmbeddedHms embedded;
  private static MetastoreThriftTestServer hive3;
  private static MetastoreThriftTestServer hive4;

  @BeforeClass
  public static void startMetastores() throws Exception {
    try {
      embedded = EmbeddedHmsTestUtil.start();
      hive3 = MetastoreThriftTestServer.start(Hive3MetastoreSurface.wrap(embedded.hms));
      hive4 = MetastoreThriftTestServer.start(
          EmbeddedHmsTestUtil.answeringTheProbe(embedded.hms));
    } catch (Exception | Error e) {
      stopMetastores();
      throw e;
    }
  }

  @AfterClass
  public static void stopMetastores() throws Exception {
    EmbeddedHmsTestUtil.closeAll(hive4, hive3, embedded);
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
  public void testIcebergTableOfAHive3Metastore() throws Exception {
    runScenario(hive3, "hive3");

    // The client of Iceberg found the metastore like the client of the pool does, and
    // only the probe asked for a thrift method of Hive 4.
    assertTrue(HmsLegacyMode.isLegacy());
    assertEquals(ImmutableSet.of("get_open_txns_req"),
        Hive3MetastoreSurface.rejectedCalls());
  }

  @Test
  public void testIcebergTableOfAHive4Metastore() throws Exception {
    runScenario(hive4, "hive4");

    assertFalse(HmsLegacyMode.isLegacy());
    assertEquals(NOTHING_REJECTED, Hive3MetastoreSurface.rejectedCalls());
  }

  private static void runScenario(MetastoreThriftTestServer metastore, String suffix)
      throws Exception {
    // The catalog keeps clients of the metastore.
    try (HiveCatalog catalog = icebergCatalogOf(metastore)) {
      runScenario(catalog, suffix);
    }
  }

  private static void runScenario(HiveCatalog catalog, String suffix) {
    Namespace namespace = Namespace.of(DB + "_" + suffix);
    catalog.createNamespace(namespace);
    TableIdentifier created = TableIdentifier.of(namespace, "created");
    Table table = catalog.createTable(
        created, SCHEMA, PartitionSpec.unpartitioned(), ImmutableMap.of());
    assertEquals(SCHEMA.asStruct(), catalog.loadTable(created).schema().asStruct());
    assertEquals(ImmutableList.of(created), catalog.listTables(namespace));

    // Every commit of the table replaces it in the metastore.
    String location = table.location();
    TableIdentifier renamed = TableIdentifier.of(namespace, "renamed");
    catalog.renameTable(created, renamed);
    assertEquals(location, catalog.loadTable(renamed).location());
    catalog.loadTable(renamed).updateProperties().set("note", "committed").commit();
    assertEquals("committed", catalog.loadTable(renamed).properties().get("note"));

    assertTrue(catalog.dropTable(renamed, false));
    assertFalse(catalog.dropTable(renamed, false));
    catalog.dropNamespace(namespace);
  }

  /**
   * The Hive catalog of Iceberg configured like IcebergHiveCatalog does it: the
   * metastore client of the pool of Impala.
   */
  private static HiveCatalog icebergCatalogOf(MetastoreThriftTestServer metastore) {
    HiveConf conf = EmbeddedHmsTestUtil.remoteConf(embedded.conf, metastore.uri());
    // The embedded metastore has no lock tables: a commit takes no Hive lock here.
    conf.setBoolean(ConfigProperties.LOCK_HIVE_ENABLED, false);
    MetaStoreClientPool.useFallbackClient(conf);
    HiveCatalog catalog = new HiveCatalog();
    catalog.setConf(conf);
    catalog.initialize("impala", ImmutableMap.of(
        CatalogProperties.FILE_IO_IMPL, HadoopFileIO.class.getName()));
    return catalog;
  }
}
