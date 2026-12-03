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

package org.apache.impala.catalog.iceberg;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.iceberg.hadoop.ConfigProperties;
import org.apache.impala.catalog.metastore.HmsLegacyMode;
import org.apache.impala.catalog.metastore.ImpalaThriftHiveMetaStoreClient;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/**
 * The Hive catalog of Iceberg connects to the metastore with the client that has the
 * fallback for metastores older than Hive 4.
 */
public class IcebergHiveCatalogFallbackTest {
  @Before
  public void reset() {
    HmsLegacyMode.resetForTests();
  }

  @After
  public void resetLegacyMode() {
    // The test classes share one JVM: the fallback must be on for the others.
    HmsLegacyMode.resetForTests();
  }

  @Test
  public void testTheCatalogUsesTheFallbackClient() {
    HiveConf conf = IcebergHiveCatalog.hiveCatalogConf();

    assertEquals(ImpalaThriftHiveMetaStoreClient.class.getName(),
        MetastoreConf.getVar(conf, MetastoreConf.ConfVars.METASTORE_CLIENT_IMPL));
    assertTrue(conf.getBoolean(ConfigProperties.ENGINE_HIVE_ENABLED, false));
  }

  @Test
  public void testTheCatalogUsesTheDefaultClientWithoutTheFallback() {
    HmsLegacyMode.init(HmsLegacyMode.Mode.OFF);

    HiveConf conf = IcebergHiveCatalog.hiveCatalogConf();

    assertEquals(MetastoreConf.ConfVars.METASTORE_CLIENT_IMPL.getDefaultVal(),
        MetastoreConf.getVar(conf, MetastoreConf.ConfVars.METASTORE_CLIENT_IMPL));
  }
}
