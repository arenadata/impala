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

package org.apache.impala.tsql;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

import org.apache.impala.authorization.User;
import org.apache.impala.common.RuntimeEnv;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

/** Short-name conversion used for procedure owners. Needs no catalog. */
public class TsqlImpalaAccessTest {
  @Before
  public void setUp() {
    RuntimeEnv.INSTANCE.setTestEnv(true);
    User.setRulesForTesting("RULE:[1:$1] RULE:[2:$1]");
  }

  @After
  public void tearDown() {
    RuntimeEnv.INSTANCE.reset();
  }

  @Test
  public void shortUserStripsTheRealm() {
    TsqlImpalaAccess access = new TsqlImpalaAccess(null);
    assertEquals("alice", access.shortUser("alice@REALM"));
    assertEquals("alice", access.shortUser("alice"));
    assertNull(access.shortUser(null));
    assertEquals("", access.shortUser(""));
  }
}
