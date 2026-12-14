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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

import org.apache.impala.lpsql.LpsqlParser;
import org.apache.impala.tsql.TsqlAst;
import org.apache.impala.tsql.TsqlParser;

/**
 * Statement classification without Impala's parser (it needs the native frontend, which
 * plain FE tests do not have): by the first keyword, and for WITH by the keyword of the
 * statement after the WITH list. Comments, quoted text and parentheses are skipped.
 */
final class FlightSqlStatements {
  private FlightSqlStatements() {}

  private static final Set<String> QUERY_KEYWORDS = new HashSet<>(Arrays.asList(
      "select", "with", "values", "show", "describe", "desc", "explain", "table"));

  /** Keywords of the statement after a WITH list that does not return rows. */
  private static final Set<String> WITH_UPDATE_KEYWORDS = new HashSet<>(
      Arrays.asList("insert", "upsert", "update", "delete", "merge"));
  private static final Set<String> WITH_QUERY_KEYWORDS =
      new HashSet<>(Arrays.asList("select", "values"));

  /** Statements that change the session: see {@link #sessionStatement}. */
  private static final Set<String> SESSION_KEYWORDS =
      new HashSet<>(Arrays.asList("use", "set", "unset"));

  /**
   * True for a procedure batch (LPSQL or T-SQL: CALL, CREATE PROCEDURE, a block). It
   * may return rows, but its result schema is known only when it has run to the end, so
   * it is neither a query (no schema without running it) nor an update.
   */
  static boolean isProcedure(String sql) {
    // Impala's own test (TsqlFrontend): a leading LPSQL / TSQL keyword after a BOM,
    // blanks and comments, not followed by a name character
    return LpsqlParser.looksLikeLpsql(sql) || TsqlParser.looksLikeTsql(sql);
  }

  /**
   * True for a procedure batch that only creates and drops procedures (CREATE [OR
   * ALTER] PROCEDURE, DROP PROCEDURE): it returns no rows, so it needs no result
   * schema and is an update, not run at prepare time. False if it does not parse
   * (Impala reports that error when it runs).
   */
  static boolean onlyDefinesProcedures(String sql) {
    if (!isProcedure(sql)) return false;
    TsqlAst.Script script;
    try {
      script = LpsqlParser.looksLikeLpsql(sql)
          ? LpsqlParser.parse(sql) : TsqlParser.parse(sql);
    } catch (RuntimeException e) {
      return false;
    }
    boolean defines = false;
    for (TsqlAst.Stmt stmt : script.statements) {
      if (stmt instanceof TsqlAst.CreateProc || stmt instanceof TsqlAst.DropProc) {
        defines = true;
      } else if (!isNoop(stmt)) {
        return false;
      }
    }
    return defines;
  }

  /** A statement that does nothing: Noop, or LPSQL's NULL; (an empty RawSql). */
  private static boolean isNoop(TsqlAst.Stmt stmt) {
    return stmt instanceof TsqlAst.Noop || (stmt instanceof TsqlAst.RawSql
        && ((TsqlAst.RawSql) stmt).sql.trim().isEmpty());
  }

  /**
   * True for a procedure batch that may return rows (CALL, EXEC, a block): started
   * when it is prepared, as its result schema is known only once it has run.
   */
  static boolean runsAtPrepare(String sql) {
    return isProcedure(sql) && !onlyDefinesProcedures(sql);
  }

  /**
   * True for statements that return rows (queries, SHOW, DESCRIBE, EXPLAIN, SET and SET
   * ALL that list the query options). WITH ... INSERT / UPSERT / UPDATE / DELETE / MERGE
   * is not a query.
   */
  static boolean isQuery(String sql) {
    String keyword = firstKeyword(sql);
    if ("set".equals(keyword)) return listsOptions(sql);
    if (keyword == null || !QUERY_KEYWORDS.contains(keyword)) return false;
    if (!keyword.equals("with")) return true;
    List<Token> tokens = tokens(sql);
    if (tokens.isEmpty()) return true;
    Token with = null;
    for (Token t : tokens) {
      if (with == null) {
        if (t.isWord("with")) with = t;
      } else if (t.depth == with.depth && t.word) {
        String k = t.lower();
        if (WITH_UPDATE_KEYWORDS.contains(k)) return false;
        if (WITH_QUERY_KEYWORDS.contains(k)) return true;
      }
    }
    // e.g. WITH ... (SELECT ...): a query; malformed statements fail when run
    return true;
  }

  /** A word, quoted text or other character of a statement, at a parenthesis depth. */
  static final class Token {
    final String text;
    /** Unquoted identifier, keyword or number. */
    final boolean word;
    /** Text in ', " or ` quotes (unquoted, escapes resolved). */
    final boolean quoted;
    final int depth;
    /** Offsets of the token in the statement (end exclusive). */
    final int start;
    final int end;

    Token(String text, boolean word, boolean quoted, int depth, int start, int end) {
      this.text = text;
      this.word = word;
      this.quoted = quoted;
      this.depth = depth;
      this.start = start;
      this.end = end;
    }

    String lower() { return text.toLowerCase(Locale.ROOT); }
    boolean isWord(String w) { return word && text.equalsIgnoreCase(w); }
    boolean isSymbol(char c) {
      return !word && !quoted && text.length() == 1 && text.charAt(0) == c;
    }
  }

  /**
   * The tokens of 'sql' without comments and whitespace; empty for null, or for an
   * unterminated comment or quote.
   */
  static List<Token> tokens(String sql) {
    if (sql == null) return Collections.emptyList();
    List<Token> out = new ArrayList<>();
    int depth = 0;
    int i = 0;
    int n = sql.length();
    while (i < n) {
      char c = sql.charAt(i);
      // a BOM is skipped as in firstKeyword
      if (Character.isWhitespace(c) || c == '\uFEFF') {
        i++;
      } else if (sql.startsWith("--", i)) {
        i = lineCommentEnd(sql, i);
      } else if (sql.startsWith("/*", i)) {
        int end = sql.indexOf("*/", i + 2);
        if (end < 0) return Collections.emptyList();
        i = end + 2;
      } else if (c == '\'' || c == '"' || c == '`') {
        StringBuilder text = new StringBuilder();
        int j = i + 1;
        while (j < n && sql.charAt(j) != c) {
          if (sql.charAt(j) == '\\' && j + 1 < n) j++;
          text.append(sql.charAt(j++));
        }
        if (j >= n) return Collections.emptyList();
        out.add(new Token(text.toString(), false, true, depth, i, j + 1));
        i = j + 1;
      } else if (Character.isLetterOrDigit(c) || c == '_') {
        int start = i;
        while (i < n && (Character.isLetterOrDigit(sql.charAt(i))
            || sql.charAt(i) == '_' || sql.charAt(i) == '.')) {
          i++;
        }
        out.add(new Token(sql.substring(start, i), true, false, depth, start, i));
      } else {
        if (c == ')') depth--;
        out.add(new Token(String.valueOf(c), false, false, depth, i, i + 1));
        if (c == '(') depth++;
        i++;
      }
    }
    return out;
  }

  /** A statement that changes the client's session state. */
  static final class SessionStatement {
    enum Kind { USE, SET, UNSET, UNSET_ALL }

    final Kind kind;
    /** USE: the database; SET / UNSET: the option name (lower case). */
    final String name;
    /** SET: the value; empty resets the option to its default. */
    final String value;

    SessionStatement(Kind kind, String name, String value) {
      this.kind = kind;
      this.name = name;
      this.value = value;
    }

    @Override
    public String toString() { return kind + " " + name + "=" + value; }
  }

  /** Thrown for USE / SET / UNSET statements this endpoint cannot read. */
  static final class SessionSyntaxException extends IllegalArgumentException {
    SessionSyntaxException(String message) { super(message); }
  }

  /**
   * The session change 'sql' makes: USE db, SET option=value, UNSET option, UNSET ALL;
   * null for other statements, including SET and SET ALL that only list the options.
   * Throws SessionSyntaxException for USE / SET / UNSET it cannot read (they are not run:
   * running one on a pooled HS2 session would leave its state there).
   */
  static SessionStatement sessionStatement(String sql) {
    String keyword = firstKeyword(sql);
    if (keyword == null || !SESSION_KEYWORDS.contains(keyword)) return null;
    List<Token> tokens = withoutTrailingSemicolons(tokens(sql));
    // the keyword can follow parentheses: (USE db) is not valid SQL anyway
    if (tokens.isEmpty() || !tokens.get(0).isWord(keyword)) throw syntax(keyword, sql);
    List<Token> rest = tokens.subList(1, tokens.size());
    switch (keyword) {
      case "use":
        if (rest.size() != 1 || !(rest.get(0).word || rest.get(0).quoted)
            || rest.get(0).text.isEmpty() || rest.get(0).text.contains(".")
            || rest.get(0).text.indexOf('`') >= 0) {
          throw syntax(keyword, sql);
        }
        return new SessionStatement(SessionStatement.Kind.USE,
            rest.get(0).text.toLowerCase(Locale.ROOT), null);
      case "unset":
        if (rest.size() != 1 || !rest.get(0).word) throw syntax(keyword, sql);
        return rest.get(0).isWord("all")
            ? new SessionStatement(SessionStatement.Kind.UNSET_ALL, null, null)
            : new SessionStatement(
                SessionStatement.Kind.UNSET, rest.get(0).lower(), null);
      default: // set
        if (rest.isEmpty() || (rest.size() == 1 && rest.get(0).isWord("all"))) {
          return null; // lists the options: a query
        }
        if (rest.size() < 2 || !rest.get(0).word || !rest.get(1).isSymbol('=')) {
          throw syntax(keyword, sql);
        }
        // SET option= resets it, as in impala-shell (same as SET option='')
        if (rest.size() == 2) {
          return new SessionStatement(SessionStatement.Kind.SET, rest.get(0).lower(), "");
        }
        List<Token> value = rest.subList(2, rest.size());
        String text;
        if (value.size() == 1 && value.get(0).quoted) {
          text = value.get(0).text;
        } else {
          for (Token t : value) {
            if (t.quoted) throw syntax(keyword, sql);
          }
          // as written (Impala checks it when the option is applied)
          text = sql.substring(value.get(0).start, value.get(value.size() - 1).end);
        }
        return new SessionStatement(
            SessionStatement.Kind.SET, rest.get(0).lower(), text.trim());
    }
  }

  /** True for SET and SET ALL, which list the query options. */
  private static boolean listsOptions(String sql) {
    List<Token> tokens = withoutTrailingSemicolons(tokens(sql));
    return tokens.size() == 1 || (tokens.size() == 2 && tokens.get(1).isWord("all"));
  }

  private static List<Token> withoutTrailingSemicolons(List<Token> tokens) {
    int end = tokens.size();
    while (end > 0 && tokens.get(end - 1).isSymbol(';')) end--;
    return tokens.subList(0, end);
  }

  private static SessionSyntaxException syntax(String keyword, String sql) {
    return new SessionSyntaxException("Cannot read this "
        + keyword.toUpperCase(Locale.ROOT) + " statement (supported: USE db, "
        + "SET option=value, SET option= to reset it, SET ALL to list the options, "
        + "UNSET option, UNSET ALL): " + sql.trim());
  }

  /**
   * Why a session statement cannot run for a client without a bearer token: its state
   * would have nowhere to live.
   */
  static String needsClientSession(String sql) {
    return firstKeyword(sql).toUpperCase(Locale.ROOT) + " needs a Flight SQL session: "
        + "log in once and send the bearer token with later calls (the JDBC driver and "
        + "ADBC do). Without one, qualify table names with their database (db.table).";
  }

  /**
   * Offset just past the '--' comment at 'from': its line ends at \n or \r, as in
   * Impala's lexer (LineTerminator = \r|\n|\r\n); a lone \r must end it too, or text
   * Impala runs as a statement would be read here as part of the comment.
   */
  private static int lineCommentEnd(String sql, int from) {
    for (int i = from; i < sql.length(); i++) {
      char c = sql.charAt(i);
      if (c == '\n' || c == '\r') return i + 1;
    }
    return sql.length();
  }

  /** The first keyword in lower case, or null. */
  static String firstKeyword(String sql) {
    if (sql == null) return null;
    int i = 0;
    int n = sql.length();
    while (i < n) {
      char c = sql.charAt(i);
      if (Character.isWhitespace(c) || c == '(' || c == '\uFEFF') {
        i++;
      } else if (sql.startsWith("--", i)) {
        i = lineCommentEnd(sql, i);
      } else if (sql.startsWith("/*", i)) {
        int end = sql.indexOf("*/", i + 2);
        if (end < 0) return null;
        i = end + 2;
      } else {
        int start = i;
        while (i < n && Character.isLetter(sql.charAt(i))) i++;
        return i > start ? sql.substring(start, i).toLowerCase(Locale.ROOT) : null;
      }
    }
    return null;
  }
}
