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

import org.apache.impala.service.BackendConfig;
import org.apache.impala.thrift.TBackendGflags;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** The hms_legacy_fallback flag, as the backend hands it to the frontend. */
public class HmsLegacyFallbackFlagTest {
  @Before
  public void reset() {
    HmsLegacyMode.resetForTests();
  }

  @After
  public void resetLegacyMode() {
    // The test classes share one JVM: the metastore must not stay a Hive 3 one.
    HmsLegacyMode.resetForTests();
  }

  @Test
  public void testFlagSelectsTheMode() {
    BackendConfig previous = BackendConfig.INSTANCE;
    try {
      // A configuration without the flag asks the metastore.
      assertEquals(HmsLegacyMode.Mode.AUTO, modeOf(new TBackendGflags()));

      TBackendGflags flags = new TBackendGflags();
      // The backend passes the values in lower case.
      flags.setHms_legacy_fallback("auto");
      assertEquals(HmsLegacyMode.Mode.AUTO, modeOf(flags));
      assertFalse(HmsLegacyMode.isLegacy());

      flags.setHms_legacy_fallback("on");
      assertEquals(HmsLegacyMode.Mode.ON, modeOf(flags));
      assertTrue(HmsLegacyMode.isLegacy());

      flags.setHms_legacy_fallback("off");
      assertEquals(HmsLegacyMode.Mode.OFF, modeOf(flags));
      assertFalse(HmsLegacyMode.isLegacy());

      flags.setHms_legacy_fallback("sometimes");
      try {
        BackendConfig.create(flags, false);
        fail("expected IllegalArgumentException");
      } catch (IllegalArgumentException e) {
        assertTrue(e.getMessage(), e.getMessage().contains("hms_legacy_fallback"));
      }
    } finally {
      BackendConfig.INSTANCE = previous;
    }
  }

  @Test
  public void testTheConfigurationCreatedAgainKeepsWhatTheClientsFoundOut() {
    BackendConfig previous = BackendConfig.INSTANCE;
    try {
      BackendConfig.create(new TBackendGflags(), false);

      // The first clients connected; the request pool service creates the
      // configuration again.
      HmsLegacyMode.markLegacy();
      BackendConfig.create(new TBackendGflags(), false);

      assertTrue(HmsLegacyMode.isLegacy());
      assertEquals(HmsLegacyMode.Mode.AUTO, HmsLegacyMode.getMode());
    } finally {
      BackendConfig.INSTANCE = previous;
    }
  }

  private static HmsLegacyMode.Mode modeOf(TBackendGflags flags) {
    BackendConfig.create(flags, false);
    return HmsLegacyMode.getMode();
  }
}
