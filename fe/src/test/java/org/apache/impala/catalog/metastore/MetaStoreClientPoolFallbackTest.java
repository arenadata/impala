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

import com.google.common.collect.ImmutableSet;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.impala.catalog.MetaStoreClientPool;
import org.apache.impala.catalog.MetaStoreClientPool.MetaStoreClient;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;

/** The metastore clients the pool hands out, with the fallback on and off. */
public class MetaStoreClientPoolFallbackTest {
  private static final String NOT_A_CLIENT = "example.NotAClient";

  @Rule
  public TestName testName = new TestName();

  private final List<Path> tempDirs_ = new ArrayList<>();

  private interface ClientCheck {
    void run(MetaStoreClient client) throws Exception;
  }

  @Before
  public void reset() {
    HmsLegacyMode.resetForTests();
    Hive3MetastoreSurface.clearRejectedCalls();
  }

  @After
  public void cleanUp() {
    // The test classes share one JVM: the metastore must not stay a Hive 3 one.
    HmsLegacyMode.resetForTests();
    for (Path dir : tempDirs_) FileUtil.fullyDelete(dir.toFile());
  }

  @Test
  public void testPoolCreatesTheFallbackClient() throws Exception {
    // The embedded metastore is the Hive of the running jars: the client is not
    // marked as serving a metastore older than Hive 4.
    checkClientOf(newEmbeddedConf(), client -> {
      assertTrue(client.getHiveClient().getThriftClient()
          instanceof ImpalaThriftHiveMetaStoreClient);
      assertFalse(HmsLegacyMode.isLegacy());
    });
  }

  @Test
  public void testPoolCreatesTheHiveClientWhenTheFallbackIsOff() throws Exception {
    HmsLegacyMode.init(HmsLegacyMode.Mode.OFF);

    checkClientOf(newEmbeddedConf(), client -> assertFalse(
        client.getHiveClient().getThriftClient()
            instanceof ImpalaThriftHiveMetaStoreClient));
  }

  @Test
  public void testAConfiguredClientIsKeptWithoutBeingAsked() throws Exception {
    // A cluster that set its own client implementation keeps it when Impala is
    // upgraded: the fallback is not forced on it.
    HiveConf conf = newEmbeddedConf();
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.METASTORE_CLIENT_IMPL,
        NOT_A_CLIENT);

    new MetaStoreClientPool(0, 0, conf).close();

    assertEquals(NOT_A_CLIENT,
        MetastoreConf.getVar(conf, MetastoreConf.ConfVars.METASTORE_CLIENT_IMPL));
  }

  @Test
  public void testTheFallbackSwitchedOnReplacesTheConfiguredClient() throws Exception {
    HmsLegacyMode.init(HmsLegacyMode.Mode.ON);
    HiveConf conf = newEmbeddedConf();
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.METASTORE_CLIENT_IMPL,
        NOT_A_CLIENT);

    checkClientOf(conf, client -> assertTrue(
        client.getHiveClient().getThriftClient()
            instanceof ImpalaThriftHiveMetaStoreClient));
  }

  @Test
  public void testTheFallbackOffLeavesTheConfiguredClientImplementation()
      throws Exception {
    HmsLegacyMode.init(HmsLegacyMode.Mode.OFF);
    HiveConf conf = newEmbeddedConf();
    MetastoreConf.setVar(conf, MetastoreConf.ConfVars.METASTORE_CLIENT_IMPL,
        NOT_A_CLIENT);

    new MetaStoreClientPool(0, 0, conf).close();

    assertEquals(NOT_A_CLIENT,
        MetastoreConf.getVar(conf, MetastoreConf.ConfVars.METASTORE_CLIENT_IMPL));
  }

  @Test
  public void testCallsOfThePoolClientReachAHive3Metastore() throws Exception {
    // A pool as Impala creates it, against the embedded metastore behind the thrift
    // surface of Hive 3.1.3.
    String db = "pool_client_db";
    try (EmbeddedHmsTestUtil.EmbeddedHms metastore = EmbeddedHmsTestUtil.start();
        MetastoreThriftTestServer hive3 =
            MetastoreThriftTestServer.start(Hive3MetastoreSurface.wrap(metastore.hms))) {
      HiveConf conf = EmbeddedHmsTestUtil.remoteConf(metastore.conf, hive3.uri());
      MetaStoreClientPool pool = new MetaStoreClientPool(1, 0, conf);
      try (MetaStoreClient client = pool.getClient()) {
        ImpalaThriftHiveMetaStoreClient fallback =
            (ImpalaThriftHiveMetaStoreClient) client.getHiveClient().getThriftClient();
        assertTrue(fallback.isLegacyMetastore());
        // The probe asked for the thrift method of Hive 4 itself.
        assertEquals(ImmutableSet.of("get_open_txns_req"),
            Hive3MetastoreSurface.rejectedCalls());
        Hive3MetastoreSurface.clearRejectedCalls();

        client.getHiveClient().createDatabase(EmbeddedHmsTestUtil.newDatabase(db));
        assertEquals(db, client.getHiveClient().getDatabase(db).getName());
        assertEquals(ImmutableSet.of(), Hive3MetastoreSurface.rejectedCalls());
      } finally {
        pool.close();
      }
    }
  }

  /** Runs the check with a client of a new pool of one client, then closes the pool. */
  private void checkClientOf(HiveConf conf, ClientCheck check) throws Exception {
    MetaStoreClientPool pool = new MetaStoreClientPool(1, 0, conf);
    try (MetaStoreClient client = pool.getClient()) {
      check.run(client);
    } finally {
      pool.close();
    }
  }

  private HiveConf newEmbeddedConf() throws Exception {
    // The embedded metastore creates the database directory itself.
    Path derbyDir = Files.createTempDirectory("impala-embedded-hms-pool")
        .resolve("metastore_db");
    tempDirs_.add(derbyDir.getParent());
    return EmbeddedHmsTestUtil.embeddedConf(derbyDir);
  }
}
