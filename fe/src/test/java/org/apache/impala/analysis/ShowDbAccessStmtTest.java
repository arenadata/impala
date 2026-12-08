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

import java.lang.reflect.Field;

import org.apache.impala.tsql.ShowDbAccessStmt;
import org.junit.Test;

/** SHOW PROCEDURES must stay on the single-column privilege whitelist. */
public final class ShowDbAccessStmtTest {
  private static int failed;

  @Test
  public void all() {
    main(new String[0]);
  }

  public static void main(String[] args) {
    try {
      AnalysisContext.AnalysisResult result = new AnalysisContext.AnalysisResult();
      Field stmt = AnalysisContext.AnalysisResult.class.getDeclaredField("stmt_");
      stmt.setAccessible(true);
      stmt.set(result, new ShowDbAccessStmt("default"));
      check(result.isSingleColumnPrivStmt(),
          "SHOW PROCEDURES must be a single-column priv stmt");

      stmt.set(result, null);
      check(!result.isSingleColumnPrivStmt(), "null statement is not whitelisted");
    } catch (ReflectiveOperationException e) {
      fail(e.toString());
    }
    if (failed > 0) {
      System.err.println(failed + " test(s) failed");
      throw new AssertionError(failed + " test(s) failed");
    }
    System.out.println("ShowDbAccessStmtTest OK");
  }

  private static void check(boolean cond, String message) {
    if (!cond) fail(message);
  }

  private static void fail(String message) {
    failed++;
    System.err.println("FAIL " + message);
  }
}
