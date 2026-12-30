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
import java.util.List;
import java.util.Locale;

/**
 * Recursive-descent parser for the T-SQL subset accepted by this build.
 * LPSQL spellings (EXECUTE IMMEDIATE, FOR i IN, SELECT INTO, a leading LPSQL
 * wrapper) are syntax errors.
 */
public final class TsqlParser {
  public static final class ParseException extends RuntimeException {
    public ParseException(String message) {
      super(message);
    }
  }

  private final String source;
  private final List<Tok> toks;
  private int p;
  private int loopDepth;

  private TsqlParser(String source, List<Tok> toks) {
    this.source = source == null ? "" : source;
    this.toks = toks;
  }

  private ParseException error(String message) {
    return new ParseException(locate() + message);
  }

  private String locate() {
    if (isEof()) return "at end: ";
    int offset = peek().offset;
    if (offset < 0) return "";
    int line = 1;
    int column = 1;
    int limit = Math.min(offset, source.length());
    for (int i = 0; i < limit; i++) {
      if (source.charAt(i) == '\n') {
        line++;
        column = 1;
      } else {
        column++;
      }
    }
    return "line " + line + ", column " + column + ": ";
  }

  public static boolean looksLikeTsql(String sql) {
    return DialectCheck.leadingIs(sql, "TSQL");
  }

  public static TsqlAst.Script parse(String sql) {
    String body = DialectCheck.stripLeading(sql, "TSQL");
    DialectCheck.verifyTsql(body);
    List<Tok> toks = lex(body);
    TsqlParser parser = new TsqlParser(body, toks);
    TsqlAst.Script script = new TsqlAst.Script();
    parser.skipSemi();
    while (!parser.isEof()) {
      script.statements.add(parser.parseStmt());
      parser.skipSemi();
    }
    validateBareSelect(script.statements, true);
    validateSingleCreate(script);
    return script;
  }

  public static void validateSingleCreate(TsqlAst.Script script) {
    int creates = countCreates(script.statements);
    if (creates == 0) return;
    if (creates != 1 || script.statements.size() != 1
        || !(script.statements.get(0) instanceof TsqlAst.CreateProc)) {
      throw new ParseException("CREATE PROCEDURE must be the only statement in its batch");
    }
  }

  /** CREATE at any depth counts, so a nested procedure is rejected. */
  private static int countCreates(List<TsqlAst.Stmt> stmts) {
    int n = 0;
    if (stmts == null) return n;
    for (TsqlAst.Stmt s : stmts) {
      if (s instanceof TsqlAst.CreateProc) {
        n += 1 + countCreates(((TsqlAst.CreateProc) s).body);
      } else if (s instanceof TsqlAst.IfStmt) {
        TsqlAst.IfStmt iff = (TsqlAst.IfStmt) s;
        n += countCreates(iff.thenBody) + countCreates(iff.elseBody);
      } else if (s instanceof TsqlAst.WhileStmt) {
        n += countCreates(((TsqlAst.WhileStmt) s).body);
      } else if (s instanceof TsqlAst.TryStmt) {
        TsqlAst.TryStmt t = (TsqlAst.TryStmt) s;
        n += countCreates(t.body) + countCreates(t.handler);
      } else if (s instanceof TsqlAst.Block) {
        n += countCreates(((TsqlAst.Block) s).body);
      }
    }
    return n;
  }

  public static void validateBareSelect(List<TsqlAst.Stmt> stmts, boolean outermost) {
    for (int i = 0; i < stmts.size(); i++) {
      TsqlAst.Stmt s = stmts.get(i);
      if (s instanceof TsqlAst.BareSelect) {
        if (!outermost || i != stmts.size() - 1) {
          throw new ParseException(
              "A bare SELECT is allowed only as the last statement of the outermost body");
        }
      } else if (s instanceof TsqlAst.IfStmt) {
        TsqlAst.IfStmt iff = (TsqlAst.IfStmt) s;
        validateBareSelect(iff.thenBody, false);
        validateBareSelect(iff.elseBody, false);
      } else if (s instanceof TsqlAst.WhileStmt) {
        validateBareSelect(((TsqlAst.WhileStmt) s).body, false);
      } else if (s instanceof TsqlAst.TryStmt) {
        TsqlAst.TryStmt t = (TsqlAst.TryStmt) s;
        validateBareSelect(t.body, false);
        validateBareSelect(t.handler, false);
      } else if (s instanceof TsqlAst.CreateProc) {
        validateBareSelect(((TsqlAst.CreateProc) s).body, true);
      }
    }
  }

  private TsqlAst.Stmt parseStmt() {
    if (check("USE")) {
      throw error("USE is not allowed inside a procedure or batch");
    }
    if (check("CREATE")) {
      if (isCreateProcedure()) return parseCreate();
      return new TsqlAst.RawSql(readRawSql());
    }
    if (check("DROP") && (lookaheadIs(1, "PROCEDURE") || lookaheadIs(1, "PROC"))) {
      return parseDropProc();
    }
    if (check("PRINT") || check("RAISERROR") || check("GOTO") || check("WAITFOR")) {
      throw error(peekText() + " is not supported");
    }
    if (check("COMMIT") || check("ROLLBACK") || check("SAVE")) {
      throw error(peekText() + " is not supported");
    }
    if (check("THROW")) return parseThrow();
    if (check("DECLARE")) return parseDeclare();
    if (check("SET")) return parseSet();
    if (check("SELECT")) return parseSelect();
    if (check("IF")) return parseIf();
    if (check("WHILE")) return parseWhile();
    if (check("BEGIN")) {
      if (lookaheadIs(1, "TRAN") || lookaheadIs(1, "TRANSACTION")) {
        throw error("BEGIN TRAN is not supported");
      }
      return parseBegin();
    }
    if (check("EXEC") || check("EXECUTE")) return parseExec();
    if (check("CALL")) return parseCall();
    if (check("RETURN")) {
      bump();
      TsqlAst.ReturnStmt ret = new TsqlAst.ReturnStmt();
      if (!isEof() && !check(";") && !check("GO") && !boundaryKeyword()) ret.value = parseExpr();
      return ret;
    }
    if (check("BREAK")) {
      if (loopDepth == 0) throw error("BREAK is not inside a WHILE loop");
      bump();
      return new TsqlAst.BreakStmt();
    }
    if (check("CONTINUE")) {
      if (loopDepth == 0) throw error("CONTINUE is not inside a WHILE loop");
      bump();
      return new TsqlAst.ContinueStmt();
    }
    if (check("OPEN")) {
      bump();
      return new TsqlAst.OpenCursor(plainName());
    }
    if (check("FETCH")) return parseFetch();
    if (check("CLOSE")) {
      bump();
      return new TsqlAst.CloseCursor(plainName());
    }
    if (check("DEALLOCATE")) {
      bump();
      return new TsqlAst.DeallocateCursor(plainName());
    }
    if (check("FOR")) {
      throw error("FOR loops are not T-SQL");
    }
    if (check("SHOW")) return new TsqlAst.RawSql(readRawSql());
    return new TsqlAst.RawSql(readRawSql());
  }

  private TsqlAst.Stmt parseCreate() {
    bump(); // CREATE
    if (check("OR")) {
      bump();
      expect("ALTER");
    }
    if (!(check("PROCEDURE") || check("PROC"))) {
      throw error("Only CREATE PROCEDURE is accepted as a T-SQL statement");
    }
    bump();
    TsqlAst.CreateProc proc = new TsqlAst.CreateProc();
    String[] name = qualifiedName();
    proc.database = name[0];
    proc.name = name[1];
    if (check("(")) {
      bump();
      if (!check(")")) parseParams(proc);
      expect(")");
    } else if (checkAt()) {
      parseParams(proc);
    }
    if (check("WITH")) {
      throw error(
          "WITH EXECUTE AS is not supported; procedures run with the caller's privileges");
    }
    expect("AS");
    int saved = loopDepth;
    loopDepth = 0;
    try {
      while (!isEof()) {
        proc.body.add(parseStmt());
        skipSemi();
      }
    } finally {
      loopDepth = saved;
    }
    proc.source = "tsql\n";
    return proc;
  }

  private TsqlAst.Stmt parseDropProc() {
    bump(); // DROP
    bump(); // PROCEDURE or PROC
    TsqlAst.DropProc drop = new TsqlAst.DropProc();
    if (check("IF") && lookaheadIs(1, "EXISTS")) {
      bump();
      bump();
      drop.ifExists = true;
    }
    String[] name = qualifiedName();
    drop.database = name[0];
    drop.name = name[1];
    return drop;
  }

  private TsqlAst.Stmt parseThrow() {
    bump();
    TsqlAst.ThrowStmt t = new TsqlAst.ThrowStmt();
    if (isEof() || check(";") || check("GO") || boundaryKeyword()) return t;
    t.number = parseExpr();
    expect(",");
    t.message = parseExpr();
    expect(",");
    t.state = parseExpr();
    return t;
  }

  /** {@code [database.]name}. The database is null when the name is unqualified. */
  private String[] qualifiedName() {
    String first = ident();
    if (check(".") && lookaheadIdent(1)) {
      bump();
      return new String[] {first, ident()};
    }
    return new String[] {null, first};
  }

  private void parseParams(TsqlAst.CreateProc proc) {
    do {
      if (check(",")) bump();
      String name = atName();
      String type = ident();
      if (check("(")) {
        bump();
        readRawBalanced();
      }
      TsqlAst.Expr def = null;
      if (check("=")) {
        bump();
        def = parseExpr();
      }
      boolean output = false;
      if (check("OUTPUT") || check("OUT")) {
        bump();
        output = true;
      }
      proc.params.add(new TsqlAst.Param(name, type, output, def));
    } while (check(",") || checkAt());
  }

  private TsqlAst.Stmt parseDeclare() {
    bump();
    if (checkAt()) {
      String name = atName();
      if (check("CURSOR")) {
        throw error("Declare the cursor name before CURSOR: DECLARE c CURSOR FOR ...");
      }
      String type = ident();
      if (check("(")) {
        bump();
        readRawBalanced();
      }
      TsqlAst.Expr init = null;
      if (check("=")) {
        bump();
        init = parseExpr();
      }
      return new TsqlAst.DeclareVar(name, type, init);
    }
    String cursor = plainName();
    expect("CURSOR");
    expect("FOR");
    if (checkAt() || checkString()) {
      return new TsqlAst.DeclareCursor(cursor, null, parseExpr());
    }
    return new TsqlAst.DeclareCursor(cursor, readRawSql(), null);
  }

  private TsqlAst.Stmt parseSet() {
    bump();
    if (!checkAt()) {
      String option = ident().toUpperCase(Locale.ROOT);
      if (option.equals("NOCOUNT") || option.equals("XACT_ABORT") || option.equals("ANSI_NULLS")
          || option.equals("QUOTED_IDENTIFIER")) {
        if (check("ON") || check("OFF")) bump();
        return new TsqlAst.Noop();
      }
      throw error("Unsupported SET " + option);
    }
    String name = atName();
    expect("=");
    return new TsqlAst.SetStmt(name, parseExpr());
  }

  private TsqlAst.Stmt parseSelect() {
    int start = p;
    bump(); // SELECT
    if (checkAt() && lookaheadIs(1, "=")) {
      TsqlAst.SelectAssign assign = new TsqlAst.SelectAssign();
      StringBuilder sql = new StringBuilder("SELECT ");
      boolean first = true;
      do {
        if (check(",")) bump();
        String target = atName();
        expect("=");
        assign.targets.add(target);
        String piece = readSelectExpr();
        if (!first) sql.append(", ");
        sql.append(piece);
        first = false;
      } while (check(","));
      if (!isEof() && !check(";") && !check("GO") && !boundaryKeyword()) {
        sql.append(' ').append(readRawSql());
      }
      assign.sql = sql.toString().trim();
      return assign;
    }
    p = start;
    String sql = readRawSql();
    String upper = sql.toUpperCase(Locale.ROOT);
    if (upper.contains(" INTO ")) {
      throw error("SELECT INTO is not T-SQL. Use SELECT @var = ...");
    }
    return new TsqlAst.BareSelect(sql);
  }

  private TsqlAst.Stmt parseIf() {
    bump();
    TsqlAst.IfStmt iff = new TsqlAst.IfStmt();
    iff.condition = parseExpr();
    iff.thenBody.addAll(parseBody());
    if (check("ELSE")) {
      bump();
      iff.elseBody.addAll(parseBody());
    }
    return iff;
  }

  private TsqlAst.Stmt parseWhile() {
    bump();
    TsqlAst.WhileStmt w = new TsqlAst.WhileStmt();
    w.condition = parseExpr();
    loopDepth++;
    try {
      w.body.addAll(parseBody());
    } finally {
      loopDepth--;
    }
    return w;
  }

  private TsqlAst.Stmt parseBegin() {
    bump();
    if (check("TRY")) {
      bump();
      TsqlAst.TryStmt t = new TsqlAst.TryStmt();
      t.body.addAll(parseStmtsUntil("END"));
      expect("END");
      expect("TRY");
      expect("BEGIN");
      expect("CATCH");
      t.handler.addAll(parseStmtsUntil("END"));
      expect("END");
      expect("CATCH");
      return t;
    }
    List<TsqlAst.Stmt> body = parseStmtsUntil("END");
    expect("END");
    TsqlAst.Block block = new TsqlAst.Block();
    block.body.addAll(body);
    return block;
  }

  private List<TsqlAst.Stmt> parseBody() {
    if (check("BEGIN")) {
      TsqlAst.Stmt s = parseBegin();
      if (s instanceof TsqlAst.Block) return ((TsqlAst.Block) s).body;
      List<TsqlAst.Stmt> one = new ArrayList<TsqlAst.Stmt>();
      one.add(s);
      return one;
    }
    List<TsqlAst.Stmt> one = new ArrayList<TsqlAst.Stmt>();
    one.add(parseStmt());
    skipSemi();
    return one;
  }

  private List<TsqlAst.Stmt> parseStmtsUntil(String endKw) {
    List<TsqlAst.Stmt> out = new ArrayList<TsqlAst.Stmt>();
    skipSemi();
    while (!isEof() && !check(endKw)) {
      out.add(parseStmt());
      skipSemi();
    }
    return out;
  }

  private TsqlAst.Stmt parseExec() {
    String kw = bump().text;
    if (check("IMMEDIATE")) {
      throw error("EXECUTE IMMEDIATE is not T-SQL. Use EXEC(@sql)");
    }
    if (check("(") || checkString()) {
      if (check("(")) bump();
      TsqlAst.Expr text = parseExpr();
      if (check(")")) bump();
      return new TsqlAst.ExecString(text);
    }
    if (checkAt() && !lookaheadIs(1, "=")) {
      TsqlAst.Expr text = parseExpr();
      return new TsqlAst.ExecString(text);
    }
    String returnTarget = null;
    if (checkAt() && lookaheadIs(1, "=")) {
      returnTarget = atName();
      expect("=");
    }
    String[] name = qualifiedName();
    TsqlAst.ExecProc call = finishExecProc(name[1]);
    call.database = name[0];
    call.returnTarget = returnTarget;
    return call;
  }

  private TsqlAst.Stmt parseCall() {
    bump();
    String[] name = qualifiedName();
    TsqlAst.ExecProc call = new TsqlAst.ExecProc();
    call.database = name[0];
    call.name = name[1];
    if (check("(")) {
      bump();
      if (!check(")")) {
        do {
          if (check(",")) bump();
          call.args.add(new TsqlAst.Arg(null, parseExpr(), false));
        } while (check(","));
      }
      expect(")");
    }
    return call;
  }

  private TsqlAst.ExecProc finishExecProc(String name) {
    TsqlAst.ExecProc call = new TsqlAst.ExecProc();
    call.name = name;
    while (!isEof() && !check(";") && !check("GO") && !boundaryKeyword()) {
      if (check(",")) bump();
      String param = null;
      TsqlAst.Expr value;
      if (checkAt() && lookaheadIs(1, "=")) {
        param = atName();
        expect("=");
        value = parseExpr();
      } else {
        value = parseExpr();
      }
      boolean output = false;
      if (check("OUTPUT") || check("OUT")) {
        bump();
        output = true;
      }
      call.args.add(new TsqlAst.Arg(param, value, output));
      if (!check(",") && !(checkAt() && lookaheadIs(1, "=")) && !checkString()
          && !checkNumber() && !checkAt()) {
        break;
      }
    }
    return call;
  }

  private TsqlAst.Stmt parseFetch() {
    bump();
    if (check("NEXT")) bump();
    if (check("FROM")) bump();
    TsqlAst.FetchCursor fetch = new TsqlAst.FetchCursor();
    fetch.name = plainName();
    expect("INTO");
    do {
      if (check(",")) bump();
      fetch.targets.add(atName());
    } while (check(","));
    return fetch;
  }

  private TsqlAst.Expr parseExpr() {
    return parseOr();
  }

  private TsqlAst.Expr parseOr() {
    TsqlAst.Expr e = parseAnd();
    while (check("OR")) {
      bump();
      e = new TsqlAst.Binary("OR", e, parseAnd());
    }
    return e;
  }

  private TsqlAst.Expr parseAnd() {
    TsqlAst.Expr e = parseNot();
    while (check("AND")) {
      bump();
      e = new TsqlAst.Binary("AND", e, parseNot());
    }
    return e;
  }

  private TsqlAst.Expr parseNot() {
    if (check("NOT")) {
      bump();
      return new TsqlAst.Unary("NOT", parseNot());
    }
    return parseCmp();
  }

  private TsqlAst.Expr parseCmp() {
    TsqlAst.Expr e = parseAdd();
    if (check("=") || check("!=") || check("<>") || check("<") || check(">")
        || check("<=") || check(">=")) {
      String op = bump().text;
      e = new TsqlAst.Binary(op, e, parseAdd());
    }
    if (check("IS")) {
      bump();
      boolean neg = false;
      if (check("NOT")) {
        bump();
        neg = true;
      }
      expect("NULL");
      e = new TsqlAst.IsNull(e, neg);
    }
    return e;
  }

  private TsqlAst.Expr parseAdd() {
    TsqlAst.Expr e = parseMul();
    while (check("+") || check("-")) {
      String op = bump().text;
      e = new TsqlAst.Binary(op, e, parseMul());
    }
    return e;
  }

  private TsqlAst.Expr parseMul() {
    TsqlAst.Expr e = parsePrimary();
    while (check("*") || check("/") || check("%")) {
      String op = bump().text;
      e = new TsqlAst.Binary(op, e, parsePrimary());
    }
    return e;
  }

  private TsqlAst.Expr parsePrimary() {
    if (check("-")) {
      // Leading minus is numeric negation. Unary is reserved for NOT.
      bump();
      return new TsqlAst.Binary("-", new TsqlAst.Literal("0", false), parsePrimary());
    }
    if (check("(")) {
      bump();
      TsqlAst.Expr e = parseExpr();
      expect(")");
      return e;
    }
    if (checkString()) {
      return new TsqlAst.Literal(SqlText.value(bump().text), true);
    }
    if (checkNumber()) {
      return new TsqlAst.Literal(bump().text, false);
    }
    if (check("NULL")) {
      bump();
      return new TsqlAst.Literal(null, false);
    }
    if (checkAt()) {
      return new TsqlAst.Var(atName());
    }
    if (checkIdent()) {
      String name = ident();
      if (check("(")) {
        bump();
        TsqlAst.Call call = new TsqlAst.Call();
        call.name = name;
        if (!check(")")) {
          do {
            if (check(",")) bump();
            // CAST(expr AS type). The value stays argument 0; the type is not evaluated.
            call.args.add(parseExpr());
            if (check("AS")) {
              bump();
              String typeName = ident();
              if (call.name != null && call.name.equalsIgnoreCase("CAST")) {
                call.castType = typeName;
              }
              if (check("(")) {
                bump();
                readRawBalanced();
              }
            }
          } while (check(","));
        }
        expect(")");
        return call;
      }
      return new TsqlAst.Literal(name, false);
    }
    throw error("Expected expression at " + peekText());
  }

  private String readRawSql() {
    StringBuilder sb = new StringBuilder();
    int depth = 0;
    int caseDepth = 0;
    Tok prev = null;
    while (!isEof()) {
      Tok t = peek();
      if (t.kind != Kind.STRING && depth == 0
          && (t.text.equals(";") || t.text.equalsIgnoreCase("GO"))) break;
      boolean word = t.kind == Kind.IDENT;
      if (word && t.text.equalsIgnoreCase("CASE")) caseDepth++;
      else if (word && t.text.equalsIgnoreCase("END") && caseDepth > 0) caseDepth--;
      else if (depth == 0 && caseDepth == 0 && sb.length() > 0 && startsTsqlStatement(prev, t)) {
        break;
      }
      if (t.kind != Kind.STRING && t.text.equals("(")) depth++;
      if (t.kind != Kind.STRING && t.text.equals(")")) depth--;
      if (sb.length() > 0) sb.append(t.leadingSpace ? ' ' : "");
      if (t.kind == Kind.STRING) sb.append('\'').append(t.text).append('\'');
      else sb.append(t.text);
      if (word || t.kind == Kind.SYMBOL) prev = t;
      bump();
    }
    return sb.toString().trim();
  }

  private boolean startsTsqlStatement(Tok prev, Tok t) {
    if (t.kind != Kind.IDENT) return false;
    String word = t.text.toUpperCase(Locale.ROOT);
    if (word.equals("SET")) return lookaheadKind(1) == Kind.AT;
    if (word.equals("IF")) return !ddlIfExists(prev) && !inExpression(prev);
    if (word.equals("CREATE")) return prev == null || !prev.text.equalsIgnoreCase("SHOW");
    return word.equals("ELSE") || word.equals("END") || word.equals("BEGIN") || word.equals("WHILE")
        || word.equals("DECLARE") || word.equals("EXEC") || word.equals("EXECUTE")
        || word.equals("RETURN") || word.equals("BREAK") || word.equals("CONTINUE")
        || word.equals("OPEN") || word.equals("FETCH") || word.equals("CLOSE")
        || word.equals("DEALLOCATE") || word.equals("THROW");
  }

  private boolean ddlIfExists(Tok prev) {
    if (prev == null || prev.kind != Kind.IDENT) return false;
    String head = prev.text.toUpperCase(Locale.ROOT);
    boolean name = head.equals("TABLE") || head.equals("VIEW") || head.equals("DATABASE")
        || head.equals("SCHEMA") || head.equals("FUNCTION") || head.equals("COLUMN")
        || head.equals("DROP") || head.equals("ADD") || head.equals("STATS");
    if (!name) return false;
    return lookaheadIs(1, "EXISTS") || (lookaheadIs(1, "NOT") && lookaheadIs(2, "EXISTS"));
  }

  private boolean inExpression(Tok prev) {
    if (prev == null) return false;
    String text = prev.text.toUpperCase(Locale.ROOT);
    return text.equals("SELECT") || text.equals(",") || text.equals("(") || text.equals("=")
        || text.equals("<") || text.equals(">") || text.equals("!") || text.equals("+")
        || text.equals("-") || text.equals("*") || text.equals("/") || text.equals("%")
        || text.equals("<=") || text.equals(">=") || text.equals("<>") || text.equals("!=")
        || text.equals("AND") || text.equals("OR") || text.equals("NOT") || text.equals("WHEN")
        || text.equals("THEN") || text.equals("ELSE") || text.equals("WHERE") || text.equals("ON")
        || text.equals("BY") || text.equals("HAVING") || text.equals("IN") || text.equals("DISTINCT");
  }

  private Kind lookaheadKind(int n) {
    if (p + n >= toks.size()) return Kind.EOF;
    return toks.get(p + n).kind;
  }

  private void readRawBalanced() {
    int depth = 1;
    while (!isEof() && depth > 0) {
      Tok t = bump();
      if (t.text.equals("(")) depth++;
      if (t.text.equals(")")) depth--;
    }
  }

  private String readSelectExpr() {
    StringBuilder sb = new StringBuilder();
    int depth = 0;
    while (!isEof()) {
      if (depth == 0 && (check(",") || check(";") || check("GO") || check("FROM")
          || check("WHERE") || check("GROUP") || check("ORDER") || check("LIMIT")
          || check("HAVING"))) {
        break;
      }
      Tok t = peek();
      if (t.text.equals("(")) depth++;
      if (t.text.equals(")")) depth = Math.max(0, depth - 1);
      if (sb.length() > 0) sb.append(' ');
      if (t.kind == Kind.STRING) sb.append('\'').append(t.text).append('\'');
      else sb.append(t.text);
      bump();
    }
    return sb.toString();
  }

  private String textFrom(int from, int to) {
    StringBuilder sb = new StringBuilder();
    for (int i = from; i < to; i++) {
      Tok t = toks.get(i);
      if (sb.length() > 0) sb.append(' ');
      if (t.kind == Kind.STRING) sb.append('\'').append(t.text).append('\'');
      else sb.append(t.text);
    }
    return sb.toString();
  }

  private boolean boundaryKeyword() {
    return check("BEGIN") || check("END") || check("IF") || check("ELSE") || check("WHILE")
        || check("DECLARE") || check("SET") || check("EXEC") || check("EXECUTE")
        || check("RETURN") || check("BREAK") || check("CONTINUE") || check("OPEN")
        || check("FETCH") || check("CLOSE") || check("DEALLOCATE") || check("CREATE")
        || check("GO");
  }

  private void skipSemi() {
    while (check(";") || check("GO")) bump();
  }

  private boolean isEof() {
    return p >= toks.size();
  }

  private Tok peek() {
    if (isEof()) return new Tok(Kind.EOF, "", false);
    return toks.get(p);
  }

  private String peekText() {
    return peek().text;
  }

  private boolean check(String text) {
    return !isEof() && toks.get(p).kind != Kind.STRING
        && toks.get(p).text.equalsIgnoreCase(text);
  }

  private boolean lookaheadIs(int n, String text) {
    return p + n < toks.size() && toks.get(p + n).kind != Kind.STRING
        && toks.get(p + n).text.equalsIgnoreCase(text);
  }

  private boolean lookaheadIdent(int n) {
    return p + n < toks.size() && toks.get(p + n).kind == Kind.IDENT;
  }

  private boolean checkAt() {
    return !isEof() && toks.get(p).kind == Kind.AT;
  }

  private boolean checkString() {
    return !isEof() && toks.get(p).kind == Kind.STRING;
  }

  private boolean checkNumber() {
    return !isEof() && toks.get(p).kind == Kind.NUMBER;
  }

  private boolean checkIdent() {
    return !isEof() && toks.get(p).kind == Kind.IDENT;
  }

  private Tok bump() {
    if (isEof()) throw error("Unexpected end of script");
    return toks.get(p++);
  }

  private void expect(String text) {
    if (!check(text)) throw error("Expected " + text + " at " + peekText());
    bump();
  }

  private String ident() {
    if (!checkIdent() && !isKeyword(peekText())) {
      throw error("Expected identifier at " + peekText());
    }
    return bump().text;
  }

  private boolean isCreateProcedure() {
    int i = 1;
    if (p + i < toks.size() && toks.get(p + i).text.equalsIgnoreCase("OR")) {
      i += 2; // ALTER
    }
    return p + i < toks.size()
        && (toks.get(p + i).text.equalsIgnoreCase("PROCEDURE")
            || toks.get(p + i).text.equalsIgnoreCase("PROC"));
  }

  private String plainName() {
    if (checkAt()) return atName();
    return ident();
  }

  private String atName() {
    if (!checkAt()) throw error("Expected @name at " + peekText());
    String raw = bump().text;
    if (raw.startsWith("@@")) return raw.toLowerCase(Locale.ROOT);
    while (raw.startsWith("@")) raw = raw.substring(1);
    return raw;
  }

  private enum Kind { IDENT, AT, STRING, NUMBER, SYMBOL, EOF }

  private static final class Tok {
    final Kind kind;
    final String text;
    final boolean leadingSpace;
    final int offset;

    Tok(Kind kind, String text, boolean leadingSpace) {
      this(kind, text, leadingSpace, -1);
    }

    Tok(Kind kind, String text, boolean leadingSpace, int offset) {
      this.kind = kind;
      this.text = text;
      this.leadingSpace = leadingSpace;
      this.offset = offset;
    }
  }

  static List<Tok> lex(String sql) {
    List<Tok> out = new ArrayList<Tok>();
    int i = 0;
    boolean space = false;
    while (i < sql.length()) {
      char c = sql.charAt(i);
      if (Character.isWhitespace(c)) {
        space = true;
        i++;
        continue;
      }
      if (c == '-' && i + 1 < sql.length() && sql.charAt(i + 1) == '-') {
        while (i < sql.length() && sql.charAt(i) != '\n') i++;
        space = true;
        continue;
      }
      if (c == '/' && i + 1 < sql.length() && sql.charAt(i + 1) == '*') {
        i += 2;
        while (i + 1 < sql.length() && !(sql.charAt(i) == '*' && sql.charAt(i + 1) == '/')) i++;
        i = Math.min(sql.length(), i + 2);
        space = true;
        continue;
      }
      if (c == '\'') {
        int j = SqlText.skipSourceLiteral(sql, i);
        out.add(new Tok(Kind.STRING, SqlText.impalaBody(sql, i, j), space, i));
        space = false;
        i = j;
        continue;
      }
      if (c == '@') {
        int j = i + 1;
        while (j < sql.length() && (Character.isLetterOrDigit(sql.charAt(j)) || sql.charAt(j) == '_')) j++;
        String name = "@" + sql.substring(i + 1, j);
        if (name.equals("@")) name = "@@";
        if (sql.startsWith("@@", i)) {
          j = i + 2;
          while (j < sql.length() && (Character.isLetterOrDigit(sql.charAt(j)) || sql.charAt(j) == '_')) j++;
          name = sql.substring(i, j);
        }
        out.add(new Tok(Kind.AT, name, space, i));
        space = false;
        i = j;
        continue;
      }
      if (Character.isDigit(c)) {
        int j = i + 1;
        while (j < sql.length() && (Character.isDigit(sql.charAt(j)) || sql.charAt(j) == '.')) j++;
        out.add(new Tok(Kind.NUMBER, sql.substring(i, j), space, i));
        space = false;
        i = j;
        continue;
      }
      if (Character.isLetter(c) || c == '_') {
        int j = i + 1;
        while (j < sql.length() && (Character.isLetterOrDigit(sql.charAt(j)) || sql.charAt(j) == '_')) j++;
        out.add(new Tok(Kind.IDENT, sql.substring(i, j), space, i));
        space = false;
        i = j;
        continue;
      }
      if (i + 1 < sql.length()) {
        String two = sql.substring(i, i + 2);
        if (two.equals("!=") || two.equals("<>") || two.equals("<=") || two.equals(">=")) {
          out.add(new Tok(Kind.SYMBOL, two, space, i));
          space = false;
          i += 2;
          continue;
        }
      }
      out.add(new Tok(Kind.SYMBOL, String.valueOf(c), space, i));
      space = false;
      i++;
    }
    return out;
  }

  private static boolean isKeyword(String text) {
    return text != null && text.length() > 0;
  }
}
