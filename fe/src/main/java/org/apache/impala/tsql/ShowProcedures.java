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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.function.Predicate;

/**
 * {@code SHOW PROCEDURES [IN db] [[LIKE] 'pattern']}. Recognized before the
 * Impala parser, so a batch that is not {@code TSQL} or {@code LPSQL} can list
 * procedures. {@code db} is a plain identifier or a backtick-quoted name.
 * The pattern is returned as written; the caller decides how it matches.
 */
public final class ShowProcedures {
  public static final class Stmt {
    /** Lowercase database, or null when the session database should be used. */
    public final String database;
    /** Pattern text without quotes, or null when every name matches. */
    public final String pattern;

    private Stmt(String database, String pattern) {
      this.database = database;
      this.pattern = pattern;
    }
  }

  private ShowProcedures() {}

  /**
   * Null when {@code sql} is not {@code SHOW PROCEDURES}. Malformed
   * {@code SHOW PROCEDURES} throws {@link TsqlParser.ParseException}.
   */
  public static Stmt parse(String sql) {
    if (sql == null) return null;
    int i = DialectCheck.skipIgnored(sql, 0);
    if (!DialectCheck.startsWithKeyword(sql, i, "SHOW")) return null;
    i = DialectCheck.skipIgnored(sql, i + "SHOW".length());
    if (!DialectCheck.startsWithKeyword(sql, i, "PROCEDURES")) return null;
    i = DialectCheck.skipIgnored(sql, i + "PROCEDURES".length());

    String database = null;
    if (DialectCheck.startsWithKeyword(sql, i, "IN")) {
      i = DialectCheck.skipIgnored(sql, i + "IN".length());
      Ident db = readDatabase(sql, i);
      if (db == null) {
        throw new TsqlParser.ParseException("SHOW PROCEDURES IN requires a database name");
      }
      database = db.value;
      i = DialectCheck.skipIgnored(sql, db.end);
    }

    String pattern = null;
    boolean like = DialectCheck.startsWithKeyword(sql, i, "LIKE");
    if (like) i = DialectCheck.skipIgnored(sql, i + "LIKE".length());
    if (i < sql.length() && sql.charAt(i) == '\'') {
      Quoted quoted = readPattern(sql, i);
      pattern = quoted.value;
      i = quoted.end;
    } else if (like) {
      throw new TsqlParser.ParseException("SHOW PROCEDURES LIKE requires a quoted pattern");
    }
    requireEnd(sql, i);
    return new Stmt(database, pattern);
  }

  /**
   * One row per procedure: name, dialect ({@code TSQL}, {@code LPSQL}, or empty),
   * owner. Names are lowercase. {@code nameFilter} sees the lowercase name;
   * null keeps every name.
   */
  public static List<List<String>> rows(TsqlProcedureStore store, String database,
      Predicate<String> nameFilter) {
    if (store == null || database == null) return Collections.emptyList();
    List<String> names = store.list(database);
    if (names == null || names.isEmpty()) return Collections.emptyList();
    List<List<String>> out = new ArrayList<List<String>>();
    for (String name : names) {
      if (name == null) continue;
      String listed = name.toLowerCase(Locale.ROOT);
      if (nameFilter != null && !nameFilter.test(listed)) continue;
      String source = store.getSource(database, listed);
      String dialect = "";
      if (DialectCheck.leadingIs(source, "LPSQL")) dialect = "LPSQL";
      else if (DialectCheck.leadingIs(source, "TSQL")) dialect = "TSQL";
      String owner = store.getOwner(database, listed);
      if (owner == null) owner = "";
      List<String> row = new ArrayList<String>(3);
      row.add(listed);
      row.add(dialect);
      row.add(owner);
      out.add(row);
    }
    return out;
  }

  private static void requireEnd(String sql, int i) {
    i = DialectCheck.skipIgnored(sql, i);
    if (i >= sql.length()) return;
    if (sql.charAt(i) == ';') {
      i = DialectCheck.skipIgnored(sql, i + 1);
      if (i >= sql.length()) return;
      throw new TsqlParser.ParseException("SHOW PROCEDURES does not allow text after ';'");
    }
    throw new TsqlParser.ParseException(
        "Unexpected text in SHOW PROCEDURES: " + sql.substring(i).trim());
  }

  private static Ident readDatabase(String sql, int i) {
    if (i >= sql.length()) return null;
    if (sql.charAt(i) == '`') return readBacktick(sql, i);
    if (!isIdentStart(sql.charAt(i))) return null;
    int j = i + 1;
    while (j < sql.length() && isIdentChar(sql.charAt(j))) j++;
    return new Ident(sql.substring(i, j).toLowerCase(Locale.ROOT), j);
  }

  private static Ident readBacktick(String sql, int i) {
    StringBuilder name = new StringBuilder();
    int j = i + 1;
    while (j < sql.length()) {
      char c = sql.charAt(j);
      if (c == '`') {
        if (j + 1 < sql.length() && sql.charAt(j + 1) == '`') {
          name.append('`');
          j += 2;
          continue;
        }
        if (name.length() == 0) {
          throw new TsqlParser.ParseException("SHOW PROCEDURES IN requires a database name");
        }
        return new Ident(name.toString().toLowerCase(Locale.ROOT), j + 1);
      }
      name.append(c);
      j++;
    }
    throw new TsqlParser.ParseException("Unclosed ` in SHOW PROCEDURES");
  }

  /** A single-quoted pattern. A doubled quote is one quote character. */
  private static Quoted readPattern(String sql, int i) {
    StringBuilder value = new StringBuilder();
    int j = i + 1;
    while (j < sql.length()) {
      char c = sql.charAt(j);
      if (c == '\'') {
        if (j + 1 < sql.length() && sql.charAt(j + 1) == '\'') {
          value.append('\'');
          j += 2;
          continue;
        }
        return new Quoted(value.toString(), j + 1);
      }
      value.append(c);
      j++;
    }
    throw new TsqlParser.ParseException("Unclosed string in SHOW PROCEDURES");
  }

  private static boolean isIdentStart(char c) {
    return Character.isLetter(c) || c == '_';
  }

  private static boolean isIdentChar(char c) {
    return Character.isLetterOrDigit(c) || c == '_';
  }

  private static final class Ident {
    final String value;
    final int end;

    Ident(String value, int end) {
      this.value = value;
      this.end = end;
    }
  }

  private static final class Quoted {
    final String value;
    final int end;

    Quoted(String value, int end) {
      this.value = value;
      this.end = end;
    }
  }
}
