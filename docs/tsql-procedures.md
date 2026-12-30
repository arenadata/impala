# T-SQL and LPSQL procedures

A client batch is a procedure batch only when its first keyword is `TSQL` or `LPSQL`.
The two dialects share one runtime. Send the whole batch as one string. In
impala-shell a line that is only `GO` ends the batch; interactive `TSQL` and `LPSQL`
batches are not split on semicolons.

## What is accepted

- `CREATE [OR ALTER] PROCEDURE` (T-SQL) and `CREATE [OR REPLACE] PROCEDURE` (LPSQL).
  The statement must be the only one in its batch. Names may be `database.procedure`
  in both dialects, including `CALL` and `DROP PROCEDURE`.   A qualified name uses
  that database. An unqualified name uses the session database, including an
  unqualified `CALL` inside a procedure that was itself called with a qualifier.
  Table names inside the body follow the same rule, because `USE` is rejected.
  A qualified `CALL` or `DROP PROCEDURE` requires `ANY` on the named database,
  the same privilege as `USE`.
  Parameters may have defaults (`@p INT = 5`, or LPSQL `p INT DEFAULT 5`).
  A parameter that is left out keeps its default. A positional argument cannot
  follow a named one, and a parameter name cannot be given twice.
- `EXEC`, `CALL`, `EXEC(@sql)`, `EXEC @rc = procedure`. `EXEC('SHOW PROCEDURES')`
  works: the dynamic statement re-enters the frontend. A batch whose first keyword
  is `TSQL` or `LPSQL` is not a listing, so `TSQL` followed by `SHOW PROCEDURES`
  is a parse error.
- `DECLARE`, `SET`, `IF`, `WHILE`, `BEGIN`/`END`, `TRY`/`CATCH`, LPSQL
  `EXCEPTION WHEN OTHERS`.
- Cursors: `DECLARE c CURSOR FOR`, `OPEN`, `FETCH`, `CLOSE`, `DEALLOCATE`.
  `CLOSE` drops the buffered rows.
- `RETURN [expr]`, `THROW`, `DROP PROCEDURE`.
- Arithmetic `+ - * / %`, comparisons, and `||` in LPSQL.
- `QUOTE_LITERAL`, `ERROR_MESSAGE()`, `ERROR_NUMBER()`, `@@FETCH_STATUS`, `@@ERROR`,
  `@@SQLCODE`.

`WITH EXECUTE AS OWNER` and `SECURITY DEFINER` are rejected. A procedure runs with
the caller's privileges. Each statement inside it is authorized on its own.
Replacing or dropping a procedure requires the owner, or `ALL` on the database when
authorization is enabled. Creating one requires `CREATE` on the database.

## Variables

Each call has its own variables and cursors. `RETURN` leaves that call.
`BREAK` and `CONTINUE` do not cross into the caller. An OUTPUT argument copies the
callee's value back. A T-SQL variable must be declared; `@idd` is an error, not NULL.
`@@ERROR` is not the same variable as `@error`.

Comparisons with NULL are unknown, so `IF @x <> 1` is not taken when `@x` is NULL.
T-SQL string comparison is case-insensitive. LPSQL string comparison is not.

Inside an LPSQL SQL statement a variable is `:name`. A bare identifier is a column,
so `INSERT INTO t SELECT id FROM s` reads the column even when a variable named `id`
exists. Procedure expressions (`IF`, `SET`, `WHILE`) still use the bare name.

## Literals

In procedure source a quote is escaped by doubling it (`O''Brien`) and a backslash
is an ordinary character (`'C:\data\'`). The text sent to Impala uses backslash
escapes. `EXEC(@sql)` is already Impala SQL and is not rewritten.

## Limits and cancellation

| Flag | Default | Meaning |
|---|---|---|
| `--enable_tsql` | true | When false, reject procedure batches, `SHOW PROCEDURES`, and procedure rows on `getFunctions`. |
| `--tsql_max_steps` | 1000000 | Statements per batch. 0 is unlimited. |
| `--tsql_max_nesting` | 32 | Nested calls. |
| `--tsql_max_concurrent_batches` | 32 | Batches at once on this coordinator. |
| `--tsql_max_cursor_rows` | 100000 | Rows one cursor may buffer. |
| `--tsql_max_result_rows` | 100000 | Rows returned to the client. |

`ExecuteStatement` returns a handle while the batch is still running, so
`KILL QUERY`, the web UI, `exec_time_limit_s` and Ctrl+C in impala-shell can cancel
it. `GetResultSetMetadata` waits until the batch has produced its final schema.
A loop that runs no SQL yields often enough for cancellation to be noticed.

## Listing procedures

`SHOW PROCEDURES [IN database] [[LIKE] 'pattern']` returns one row per procedure
in a database. Without `IN`, that database is the current one. `database` may be
a plain name or backtick-quoted. The pattern uses Hive wildcards (`*` and `|`)
and is case-insensitive. A trailing semicolon is allowed. The statement requires
the same database privilege as `SHOW TABLES` (`ANY`), including on `default`.

Stored procedures need a Hive 4.x metastore (ADH 4.4 or newer). Hive HPL/SQL
procedures live in the same metastore table and are omitted: a listing includes
only sources whose first keyword is `TSQL` or `LPSQL`.

| Column | Meaning |
|---|---|
| `name` | Procedure name, lowercase |
| `dialect` | `TSQL` or `LPSQL`, from the stored batch |
| `owner` | Owner recorded at create time |

The statement is not a `TSQL` or `LPSQL` batch. It is recognized before Impala's
parser. It is not accepted as a static statement inside a procedure body.

HiveServer2 has no `GetProcedures` call, so the stock Hive JDBC driver answers
`DatabaseMetaData.getProcedures()` with an empty result and never asks the
server. A `getFunctions` call that names a schema also returns procedures in
that schema. `REMARKS` is `stored procedure` and `FUNCTION_NAME` is the
procedure name. A call with no schema (null, empty or `%`) does not list them,
so built-in function lookup is unchanged.

The Arenadata `hive-jdbc` driver in the `hive/` checkout (version
`4.3.0.3-4.5.0-0`, and later releases that include the same change) fills
`getProcedures()` when the server reports its name as `Impala`. It runs
``SHOW PROCEDURES IN `db` `` and puts the dialect in `REMARKS`. Against
HiveServer2 the driver still returns no procedures. `supportsStoredProcedures()`
is true only for Impala. `getProcedureColumns()` stays empty.

## Audit log

When `--audit_event_log_dir` is set, procedure operations are written to the
same JSON audit file as standard SQL. No separate flag is required. The
`statement_type` is `SHOW_PROCEDURES`, `LPSQL`, or `TSQL`. A planned operation
is recorded on success and on failure, including an authorization failure. A
syntax error is not recorded.

`SHOW PROCEDURES` records the database with privilege `ANY`. A batch records
each static `CREATE PROCEDURE`, `EXEC` / `CALL`, and `DROP PROCEDURE` as a
`FUNCTION` object named `database.procedure`. The privilege is `CREATE` for
`CREATE PROCEDURE`, `SELECT` for `EXEC` / `CALL`, and `DROP` for
`DROP PROCEDURE`. An `EXEC` / `CALL` or `DROP PROCEDURE` that runs inside a
stored procedure is added to the same record. SQL that the batch runs is also
recorded as its own `QUERY`, `DML`, or `DDL` event.

A privilege or ownership denial on a procedure operation ends the batch with an
`AuthorizationException`, even inside `TRY`/`CATCH` or `EXCEPTION WHEN OTHERS`,
and the record has `authorization_failure: true`. When the denial happens during
planning, `catalog_objects` is empty, as it is for other SQL.

`SHOW CREATE PROCEDURE` and `DESCRIBE PROCEDURE` are not statements in this
release, so they do not appear in the audit log.

Example `SHOW_PROCEDURES` record:

```json
{
  "1710000000000": {
    "query_id": "fb4b4b4b4b4b4b4b:fb4b4b4b4b4b4b4b",
    "session_id": "fb4b4b4b4b4b4b4b:fb4b4b4b4b4b4b4b",
    "start_time": "2026-12-23 05:00:00.000000",
    "authorization_failure": false,
    "status": "",
    "user": "analyst",
    "impersonator": null,
    "statement_type": "SHOW_PROCEDURES",
    "network_address": "127.0.0.1:12345",
    "sql_statement": "SHOW PROCEDURES",
    "catalog_objects": [
      {"name": "default", "object_type": "DATABASE", "privilege": "ANY"}
    ]
  }
}
```

## Known limits

A procedure's client result uses the column types of its final `SELECT`.
A `BINARY` column is returned to the client as `STRING`.
`NULL` concatenated with `+` or `||` is treated as an empty string. There is no
separate EXECUTE privilege in Ranger.

## Flight SQL

Over Arrow Flight SQL a procedure batch that may return rows (`CALL`, `EXEC`, a block,
or a batch mixing these with `DROP PROCEDURE`) runs when it is prepared, because its
result schema is known only after it has run. The first execution of the prepared
statement returns the result of that run and does not run the batch again. Every later
execution of the same prepared statement runs the whole batch again, so a batch that is
executed more than once must be safe to repeat: for example, a `DROP PROCEDURE` in it
fails the second time, and an `INSERT` in a block adds its rows again. A batch with
`CREATE PROCEDURE` has no other statements (see above), and a batch that only drops
procedures is an update: neither is run at prepare time, both run on each execution.
