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

import java.util.Locale;

import org.junit.Assert;
import org.junit.Test;

public class ComputeStatsStmtTest {
  @Test
  public void testSampledStatsSqlWithDecimalComma() {
    Locale original = Locale.getDefault(Locale.Category.FORMAT);
    try {
      Locale.setDefault(Locale.Category.FORMAT, Locale.forLanguageTag("ru-RU"));
      Assert.assertEquals("0,5", String.format("%.1f", 0.5));
      Assert.assertEquals("SAMPLED_NDV(c, 0.5000000000) AS c",
          ComputeStatsStmt.sampledNdvSql("c", 0.5));
      Assert.assertEquals("CAST(ROUND(COUNT(*) / 0.5000000000) AS BIGINT)",
          ComputeStatsStmt.sampledCountSql(0.5));
    } finally {
      Locale.setDefault(Locale.Category.FORMAT, original);
    }
  }
}
