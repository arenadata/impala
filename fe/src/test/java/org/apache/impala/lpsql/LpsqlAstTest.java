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

package org.apache.impala.lpsql;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

import org.apache.impala.tsql.TsqlAst;
import org.apache.impala.tsql.TsqlParser;
import org.junit.Test;

/** Keyword to AST. One case per LPSQL form. */
public final class LpsqlAstTest {
  private static int failed;

  @Test
  public void all() {
    main(new String[0]);
  }

  public static void main(String[] args) {
    expect("LPSQL $$ BEGIN NULL; END $$", "RawSql");
    expect("LPSQL 'BEGIN NULL; END'", "RawSql");
    expect("LPSQL \"BEGIN NULL; END\"", "RawSql");
    expect("CREATE OR REPLACE PROCEDURE p (IN x INT) BEGIN END",
        "CreateProc p lpsql\n  Param x INT in");
    expect("CREATE PROCEDURE p (x INT, OUT y STRING) BEGIN END",
        "CreateProc p lpsql\n  Param x INT in\n  Param y STRING out");
    expect("DECLARE n INT;", "DeclareVar n INT");
    expect("DECLARE n INT = 1;", "DeclareVar n INT = Literal 1");
    expect("DECLARE s = 'a';", "DeclareVar s null = Literal 'a'");
    expect("n = 1;", "SetStmt n = Literal 1");
    expect("IF n > 0 THEN SET n = 1; ELSE SET n = 2; END IF;",
        "IfStmt (Literal n > Literal 0)\n"
            + "  then\n"
            + "    SetStmt n = Literal 1\n"
            + "  else\n"
            + "    SetStmt n = Literal 2");
    expect("WHILE n > 0 LOOP LEAVE; END LOOP;",
        "WhileStmt (Literal n > Literal 0)\n  BreakStmt");
    expect("LOOP LEAVE; END LOOP;",
        "WhileStmt Literal 1\n  BreakStmt");
    expect("FOR i IN 1..n LOOP LEAVE; END LOOP;",
        "SetStmt i = Literal 1\n"
            + "DeclareVar lpsql_for_hi_1 BIGINT = Literal n\n"
            + "WhileStmt (Var i <= Var lpsql_for_hi_1)\n"
            + "  BreakStmt\n"
            + "  SetStmt i = (Var i + Literal 1)");
    expect("SELECT COUNT(*) INTO n FROM t;",
        "SelectAssign n SELECT COUNT(*) FROM t");
    expect("EXECUTE IMMEDIATE 'SELECT 1';", "ExecString Literal 'SELECT 1'");
    expect("EXECUTE sql;", "ExecString Literal sql");
    expect("n = 'a' || b;", "SetStmt n = (Literal 'a' || Literal b)");
    expect("DECLARE c CURSOR;", "DeclareCursor c");
    expect("DECLARE c CURSOR FOR 'SHOW TABLES';",
        "DeclareCursor c dynamic=Literal 'SHOW TABLES'");
    expect("OPEN c;", "OpenCursor c");
    expect("FETCH c INTO a, b;", "FetchCursor c a, b");
    expect("CLOSE c;", "CloseCursor c");
    expect("FOR c IN ('SHOW TABLES') LOOP EXECUTE IMMEDIATE c.name; END LOOP;",
        "DeclareCursor c dynamic=Literal 'SHOW TABLES'\n"
            + "OpenCursor c\n"
            + "FetchCursor c\n"
            + "WhileStmt (Var @@fetch_status = Literal 0)\n"
            + "  ExecString CursorField c.name\n"
            + "  FetchCursor c\n"
            + "CloseCursor c");
    expect("BEGIN EXECUTE IMMEDIATE 'SELECT 1'; EXCEPTION WHEN OTHERS THEN n = 0; END;",
        "TryStmt\n"
            + "  body\n"
            + "    ExecString Literal 'SELECT 1'\n"
            + "  handler\n"
            + "    SetStmt n = Literal 0");
    expect("CALL p(1, 2);",
        "ExecProc p\n  Arg Literal 1\n  Arg Literal 2");
    expect("CALL custom_db.flight_lp_rows(3);",
        "ExecProc custom_db.flight_lp_rows\n  Arg Literal 3");
    expect("CREATE OR REPLACE PROCEDURE custom_db.p (IN x INT) BEGIN END;",
        "CreateProc custom_db.p lpsql\n  Param x INT in");
    expect("DROP PROCEDURE custom_db.p;", "DropProc custom_db.p");
    expectFail("CALL a.b.c(1);");
    expect("RETURN;", "ReturnStmt");
    expect("IF SQLCODE <> 0 THEN LEAVE; END IF;",
        "IfStmt (Var @@sqlcode <> Literal 0)\n  then\n    BreakStmt");
    expect("n = QUOTE_LITERAL(s);", "SetStmt n = Call QUOTE_LITERAL(Literal s)");
    expect("DECLARE n INT; SELECT n AS result;",
        "DeclareVar n INT\nBareSelect SELECT n AS result");
    expect("DECLARE n INT; SELECT :n AS n;",
        "DeclareVar n INT\nBareSelect SELECT @n AS n");
    expectFail("USE other;");
    expectFail("GOTO x;");
    expectFail("n %TYPE;");
    expectFail("SELECT 1 AS a; SELECT 2 AS b;");
    check(LpsqlParser.looksLikeLpsql("LPSQL CREATE OR REPLACE PROCEDURE p (IN x INT) BEGIN END"),
        "leading LPSQL");
    check(LpsqlParser.looksLikeLpsql("LPSQL $$ BEGIN NULL; END $$"), "wrapper");
    check(!LpsqlParser.looksLikeLpsql("CREATE OR REPLACE PROCEDURE p (IN x INT) BEGIN END"),
        "OR REPLACE is not an entry point");
    check(!LpsqlParser.looksLikeLpsql("TSQL CREATE PROCEDURE p @x INT AS BEGIN END"),
        "TSQL is the other dialect");
    expectFail("LPSQL DECLARE @n INT = 1;");
    expectFail("LPSQL BEGIN TRY SET n = 1; END TRY BEGIN CATCH END CATCH;");
    expectFail("LPSQL FETCH NEXT FROM c INTO n;");
    examplesParse();
    if (failed > 0) {
      System.err.println(failed + " test(s) failed");
      throw new AssertionError(failed + " test(s) failed");
    }
    System.out.println("LpsqlAstTest OK");
  }

  private static void examplesParse() {
    String[] names = new String[] {
      "lpsql_demo_proc.sql",
      "lpsql_show_table_cursor.sql",
      "lpsql_create_runtime_dict.sql",
      "lpsql_show_tables.sql",
      "lpsql_scd1_load.sql",
      "lpsql_stats_missing_proc.sql"
    };
    for (String name : names) {
      try {
        String text = readExample(name);
        if (text == null) {
          fail("missing example " + name);
          continue;
        }
        for (String batch : text.split("(?m)^GO\\s*$")) {
          String body = batch.trim();
          if (body.isEmpty() || body.startsWith("--")) continue;
          if (org.apache.impala.tsql.DialectCheck.leadingIs(body, "TSQL")) TsqlParser.parse(body);
          else if (org.apache.impala.tsql.DialectCheck.leadingIs(body, "LPSQL")) LpsqlParser.parse(body);
        }
      } catch (TsqlParser.ParseException e) {
        fail(name + ": " + e.getMessage());
      } catch (java.io.IOException e) {
        fail(name + ": " + e.getMessage());
      }
    }
  }

  private static String readExample(String name) throws java.io.IOException {
    java.io.InputStream in = LpsqlAstTest.class.getResourceAsStream("/tsql/examples/" + name);
    if (in != null) {
      try {
        java.io.ByteArrayOutputStream buf = new java.io.ByteArrayOutputStream();
        byte[] chunk = new byte[4096];
        int n;
        while ((n = in.read(chunk)) >= 0) buf.write(chunk, 0, n);
        return new String(buf.toByteArray(), StandardCharsets.UTF_8);
      } finally {
        in.close();
      }
    }
    File file = new File("lpsql-dev/examples/" + name);
    if (!file.isFile()) file = new File("impala/fe/src/test/resources/tsql/examples/" + name);
    if (!file.isFile()) return null;
    return new String(Files.readAllBytes(file.toPath()), StandardCharsets.UTF_8);
  }

  private static void expect(String src, String dump) {
    try {
      String actual = TsqlAst.dump(LpsqlParser.parse(src));
      if (!dump.equals(actual)) {
        fail("source [" + src + "]\nexpected:\n" + dump + "\nactual:\n" + actual);
      }
    } catch (TsqlParser.ParseException e) {
      fail("source [" + src + "] threw " + e.getMessage());
    }
  }

  private static void expectFail(String src) {
    try {
      LpsqlParser.parse(src);
      fail("expected parse failure for " + src);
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
