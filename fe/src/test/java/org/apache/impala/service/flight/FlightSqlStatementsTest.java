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

package org.apache.impala.service.flight;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import org.junit.Test;

public class FlightSqlStatementsTest {
  @Test
  public void testIsQuery() {
    for (String q : new String[] {"select 1", "  WITH a AS (SELECT 1) SELECT * FROM a",
        "values (1)", "show tables", "describe t", "desc t", "explain select 1",
        "(select 1) union all (select 2)", "-- c\n/* d */ select 1",
        "with a as (select 1 x) select x from a union all select 2",
        // does not parse: taken for a query, running it reports the error
        "with broken"}) {
      assertTrue(q, FlightSqlStatements.isQuery(q));
    }
    for (String q : new String[] {"create table t (a int)", "insert into t values (1)",
        "drop table t", "use db", "set mem_limit=1g", "invalidate metadata t", "", "  ",
        null, "/* unterminated", "with a as (select 1 x) insert into t select x from a",
        "WITH a AS (SELECT 1 x) INSERT OVERWRITE t SELECT x FROM a",
        "with a as (select 1 x) upsert into t select x from a"}) {
      assertFalse(String.valueOf(q), FlightSqlStatements.isQuery(q));
    }
    assertEquals("select", FlightSqlStatements.firstKeyword("--x\nSELECT 1"));
    assertNull(FlightSqlStatements.firstKeyword("-- only a comment"));
  }

  @Test
  public void testIsProcedure() {
    for (String q : new String[] {"LPSQL CALL p(1)", "lpsql\nCALL p(1);",
        "-- c\n/* d */ LPSQL $$ BEGIN SELECT 1; END $$", "TSQL\nEXEC p 1",
        "LPSQL\nCREATE OR REPLACE PROCEDURE p () BEGIN SELECT 1; END"}) {
      assertTrue(q, FlightSqlStatements.isProcedure(q));
      // run before their schema is known: not a query
      assertFalse(q, FlightSqlStatements.isQuery(q));
    }
    for (String q : new String[] {"select lpsql from t", "call p(1)", "lpsqlx",
        "show procedures", "", null}) {
      assertFalse(q, FlightSqlStatements.isProcedure(q));
    }
  }

  /**
   * The same test as Impala's (DialectCheck.leadingIs): a BOM before the keyword is
   * skipped, a name character after it makes it another word, '(' is not skipped.
   */
  @Test
  public void testIsProcedureAsImpala() {
    for (String q : new String[] {"\uFEFFLPSQL CALL p(2)", "\uFEFF TSQL EXEC p 1",
        "\uFEFF-- c\nLPSQL CALL p(2)"}) {
      assertTrue(q, FlightSqlStatements.isProcedure(q));
    }
    for (String q : new String[] {"LPSQL2 CALL p(2)", "LPSQL_x CALL p(2)", "TSQL1 EXEC p",
        "(LPSQL CALL p(2))"}) {
      assertFalse(q, FlightSqlStatements.isProcedure(q));
    }
    // a BOM before a query
    assertTrue(FlightSqlStatements.isQuery("\uFEFFselect 1"));
    assertFalse(FlightSqlStatements.isQuery("\uFEFFWITH a AS (SELECT 1 x) "
        + "INSERT INTO t SELECT x FROM a"));
    // and before a session statement: read as without it, not rejected
    assertSession("USE", "db2", null, "\uFEFFuse db2");
    assertSession("SET", "mem_limit", "1g", "\uFEFF set mem_limit=1g");
    assertSession("UNSET_ALL", null, null, "\uFEFF-- c\nUNSET ALL");
  }

  /**
   * A batch that only creates / drops procedures returns no rows: an update, not run
   * at prepare time; a batch that may return rows (CALL, EXEC, a block) is.
   */
  @Test
  public void testOnlyDefinesProcedures() {
    for (String q : new String[] {
        "LPSQL\nCREATE OR REPLACE PROCEDURE p () BEGIN SELECT 1; END",
        "TSQL\nCREATE OR ALTER PROCEDURE p @n INT AS\nBEGIN\n  SELECT @n;\nEND\nGO\n",
        "TSQL\nDROP PROCEDURE p;", "LPSQL DROP PROCEDURE db.p;",
        // LPSQL NULL; does nothing (an empty statement)
        "LPSQL NULL; DROP PROCEDURE p", "LPSQL DROP PROCEDURE p; NULL;"}) {
      assertTrue(q, FlightSqlStatements.onlyDefinesProcedures(q));
      assertFalse(q, FlightSqlStatements.runsAtPrepare(q));
      assertTrue(q, FlightSqlStatements.isProcedure(q));
    }
    for (String q : new String[] {"LPSQL CALL p(1)", "TSQL\nEXEC p 1",
        "LPSQL BEGIN INSERT INTO t VALUES (1); END",
        "TSQL\nDROP PROCEDURE p;\nEXEC q 1",
        // does not parse: Impala reports it, run as before
        "LPSQL CREATE PROCEDURE"}) {
      assertFalse(q, FlightSqlStatements.onlyDefinesProcedures(q));
      assertTrue(q, FlightSqlStatements.runsAtPrepare(q));
    }
    assertFalse(FlightSqlStatements.runsAtPrepare("select 1"));
  }

  /**
   * A '--' comment ends at \r as well as \n (Impala's lexer: LineTerminator =
   * \r|\n|\r\n): otherwise a DML after a lone \r would be taken for part of the comment,
   * the statement for a query, and the DML run by GetSchema or prepare.
   */
  @Test
  public void testLineCommentEndsAtCarriageReturn() {
    for (String q : new String[] {"WITH a AS (SELECT 1 x) -- c\rINSERT INTO t SELECT x FROM a",
        "WITH a AS (SELECT 1 x) -- c\r\nINSERT INTO t SELECT x FROM a",
        "-- c\rinsert into t values (1)", "-- select\rdrop table t"}) {
      assertFalse(q, FlightSqlStatements.isQuery(q));
    }
    assertEquals("insert", FlightSqlStatements.firstKeyword("-- c\rinsert into t values (1)"));
    assertEquals("select", FlightSqlStatements.firstKeyword("-- c\r\nselect 1"));
    assertTrue(FlightSqlStatements.isQuery("-- insert\rselect 1"));
    assertSession("USE", "db2", null, "-- c\ruse db2");
  }

  @Test
  public void testSessionStatements() {
    assertSession("USE", "db2", null, "use db2");
    assertSession("USE", "my db", null, " /* c */ USE `My DB`;");
    assertSession("SET", "mem_limit", "1g", "set MEM_LIMIT=1g");
    assertSession("SET", "mem_limit", "2gb", "SET mem_limit = '2gb' ;");
    assertSession("SET", "num_nodes", "-1", "set num_nodes=-1");
    assertSession("SET", "explain_level", "", "set explain_level=''");
    assertSession("SET", "request_pool", "root.a-b", "set request_pool=\"root.a-b\"");
    assertSession("SET", "query_name", "my report", "set query_name=my report;");
    // SET option= resets the option, as in impala-shell
    assertSession("SET", "mem_limit", "", "set mem_limit=");
    assertSession("SET", "mem_limit", "", "SET MEM_LIMIT = ;");
    assertSession("UNSET", "mem_limit", null, "unset mem_limit");
    assertSession("UNSET_ALL", null, null, "UNSET ALL");
    // SET and SET ALL list the options: queries, not session changes
    for (String q : new String[] {"set", "SET ALL;", "select 1", "", null}) {
      assertNull(String.valueOf(q), FlightSqlStatements.sessionStatement(q));
    }
    assertTrue(FlightSqlStatements.isQuery("set"));
    assertTrue(FlightSqlStatements.isQuery("set all"));
    assertFalse(FlightSqlStatements.isQuery("set mem_limit=1g"));
    // statements it cannot read are rejected, never run
    for (String q : new String[] {"use", "use a b", "use db.t", "set mem_limit",
        "set mem_limit 1g", "unset", "unset a b", "(use db)", "use `a\\`b`"}) {
      try {
        FlightSqlStatements.sessionStatement(q);
        fail("not rejected: " + q);
      } catch (FlightSqlStatements.SessionSyntaxException e) {
        assertTrue(e.getMessage(), e.getMessage().startsWith("Cannot read this"));
      }
    }
  }

  private static void assertSession(String kind, String name, String value, String sql) {
    FlightSqlStatements.SessionStatement s = FlightSqlStatements.sessionStatement(sql);
    assertEquals(sql, kind, s.kind.name());
    assertEquals(sql, name, s.name);
    assertEquals(sql, value, s.value);
  }
}
