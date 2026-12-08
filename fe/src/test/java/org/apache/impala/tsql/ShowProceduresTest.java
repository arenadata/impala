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

import java.util.List;
import java.util.function.Predicate;

import org.apache.impala.util.PatternMatcher;
import org.junit.Test;

/** SHOW PROCEDURES syntax and the rows built from a procedure store. */
public final class ShowProceduresTest {
  private static int failed;

  @Test
  public void all() {
    main(new String[0]);
  }

  public static void main(String[] args) {
    check(ShowProcedures.parse(null) == null, "null");
    check(ShowProcedures.parse("") == null, "empty");
    check(ShowProcedures.parse("SHOW TABLES") == null, "show tables");
    check(ShowProcedures.parse("SHOW PROCEDURESX") == null, "not the keyword");
    check(ShowProcedures.parse("TSQL\nSHOW PROCEDURES") == null, "tsql batch");
    check(ShowProcedures.parse("SELECT 1") == null, "select");

    ShowProcedures.Stmt bare = ShowProcedures.parse("SHOW PROCEDURES");
    check(bare != null && bare.database == null && bare.pattern == null, "bare");
    ShowProcedures.Stmt commented = ShowProcedures.parse("  -- note\nSHOW PROCEDURES");
    check(commented != null && commented.database == null, "comment");
    ShowProcedures.Stmt cased = ShowProcedures.parse("show procedures;");
    check(cased != null && cased.database == null && cased.pattern == null, "case and semicolon");

    ShowProcedures.Stmt inDb = ShowProcedures.parse("SHOW PROCEDURES IN Default");
    check(inDb != null && "default".equals(inDb.database) && inDb.pattern == null, "in db");
    ShowProcedures.Stmt quoted = ShowProcedures.parse("SHOW PROCEDURES IN `Default`");
    check(quoted != null && "default".equals(quoted.database), "backtick db");
    ShowProcedures.Stmt escaped = ShowProcedures.parse("SHOW PROCEDURES IN `we``ird`");
    check(escaped != null && "we`ird".equals(escaped.database), "escaped backtick");

    ShowProcedures.Stmt like = ShowProcedures.parse("SHOW PROCEDURES LIKE 'Add*'");
    check(like != null && like.database == null && "Add*".equals(like.pattern), "like");
    ShowProcedures.Stmt barePattern = ShowProcedures.parse("SHOW PROCEDURES 'a|b'");
    check(barePattern != null && "a|b".equals(barePattern.pattern), "bare pattern");
    ShowProcedures.Stmt both = ShowProcedures.parse(
        "SHOW PROCEDURES IN `sales` LIKE 'add*' ; -- done");
    check(both != null && "sales".equals(both.database) && "add*".equals(both.pattern),
        "in and like");
    ShowProcedures.Stmt doubled = ShowProcedures.parse("SHOW PROCEDURES 'O''Brien*'");
    check(doubled != null && "O'Brien*".equals(doubled.pattern), "doubled quote");
    ShowProcedures.Stmt emptyLike = ShowProcedures.parse("SHOW PROCEDURES LIKE ''");
    check(emptyLike != null && "".equals(emptyLike.pattern), "empty pattern");

    expectFail("SHOW PROCEDURES IN");
    expectFail("SHOW PROCEDURES IN ;");
    expectFail("SHOW PROCEDURES LIKE");
    expectFail("SHOW PROCEDURES IN db extra");
    expectFail("SHOW PROCEDURES 'a' 'b'");
    expectFail("SHOW PROCEDURES 'unterminated");
    expectFail("SHOW PROCEDURES IN 'db'");
    expectFail("SHOW PROCEDURES IN ``");
    expectFail("SHOW PROCEDURES IN `default`; SELECT 1");

    TsqlRuntime.MemoryStore store = new TsqlRuntime.MemoryStore();
    store.upsert("default", "Add_Up", "alice", "TSQL\nCREATE PROCEDURE add_up AS BEGIN END");
    store.upsert("default", "load_one", "bob", "LPSQL\nCREATE PROCEDURE load_one AS BEGIN END");
    store.upsert("default", "plain", "cara", "CREATE PROCEDURE plain AS BEGIN END");
    store.upsert("other", "skipped", "dave", "TSQL\nCREATE PROCEDURE skipped AS BEGIN END");
    List<List<String>> rows = ShowProcedures.rows(store, "default", null);
    check(rows.size() == 2, "hpl/sql source is omitted, was " + rows.size());
    check(rowIs(rows.get(0), "add_up", "TSQL", "alice"), "add_up row " + rows.get(0));
    check(rowIs(rows.get(1), "load_one", "LPSQL", "bob"), "load row " + rows.get(1));
    PatternMatcher openBracket = PatternMatcher.createHivePatternMatcher("[");
    check(openBracket != null && !openBracket.matches("add_up"), "unclosed bracket");

    Predicate<String> onlyAdd = new Predicate<String>() {
      @Override
      public boolean test(String name) {
        return name.startsWith("add");
      }
    };
    rows = ShowProcedures.rows(store, "default", onlyAdd);
    check(rows.size() == 1 && "add_up".equals(rows.get(0).get(0)), "filtered");
    check(ShowProcedures.rows(store, "missing", null).isEmpty(), "other database");
    List<TsqlProcedureStore.Entry> filtered = store.describe("default", onlyAdd);
    check(filtered.size() == 1 && "add_up".equals(filtered.get(0).name),
        "describe filter skips load_one");
    List<TsqlProcedureStore.Entry> all = store.describe("default", null);
    check(all.size() == 2, "null filter keeps both dialects");

    if (failed > 0) {
      System.err.println(failed + " test(s) failed");
      throw new AssertionError(failed + " test(s) failed");
    }
    System.out.println("ShowProceduresTest OK");
  }

  private static boolean rowIs(List<String> row, String name, String dialect, String owner) {
    return row.size() == 3 && name.equals(row.get(0)) && dialect.equals(row.get(1))
        && owner.equals(row.get(2));
  }

  private static void expectFail(String sql) {
    try {
      ShowProcedures.Stmt stmt = ShowProcedures.parse(sql);
      fail("expected parse failure for " + sql + " but got " + stmt);
    } catch (TsqlParser.ParseException expected) {
      // ok
    }
  }

  private static void check(boolean cond, String message) {
    if (!cond) fail(message);
  }

  private static void fail(String message) {
    failed++;
    System.err.println("FAIL " + message);
  }
}
