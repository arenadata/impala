# T-SQL and LPSQL procedures

A client batch is a procedure batch only when its first keyword is `TSQL` or `LPSQL`.
The two dialects share one runtime. Send the whole batch as one string. In
impala-shell a line that is only `GO` ends the batch; interactive `TSQL` and `LPSQL`
batches are not split on semicolons.

## What is accepted

- `CREATE [OR ALTER] PROCEDURE` (T-SQL) and `CREATE [OR REPLACE] PROCEDURE` (LPSQL).
  The statement must be the only one in its batch, including inside `IF`, `WHILE`,
  `TRY`, and another procedure body. `EXEC('TSQL CREATE PROCEDURE ...')` submits a
  separate batch, which is authorized and audited on its own. Names may be `database.procedure`
  in both dialects, including `CALL` and `DROP PROCEDURE`.   A qualified name uses
  that database. An unqualified name uses the session database, including an
  unqualified `CALL` inside a procedure that was itself called with a qualifier.
  Table names inside the body follow the same rule, because `USE` is rejected.
  When Ranger is on, a procedure is the Hive `udf` resource
  `database=<db>, udf=<procedure>` (lowercase name, no signature).
  `CREATE PROCEDURE` needs `create`. `CALL` and `EXEC proc` need `select`,
  including an unqualified call and every nested call. `DROP PROCEDURE` needs
  `drop`. Replacing or dropping a procedure owned by someone else also needs
  `all`. A `udf=*` policy covers functions and procedures of that name.
  Ranger sees the stored owner, so a `{OWNER}` item matches the user who created
  the procedure. That user can run, replace, and drop it without another grant.
  The owner is stored and compared as the short user name, the same name Impala
  stores for a database or a table. A row that already holds `user@REALM` still
  matches that user. A procedure that does not exist yet is checked as the
  database owner, the same owner `CREATE TABLE` uses, so the database owner can
  create procedures. Anyone else still needs an explicit `udf` grant.
  `DROP PROCEDURE IF EXISTS` on a missing database is a no-op once the drop is
  allowed. `CREATE` and `DROP` of one procedure name are serialized within one
  coordinator. Two coordinators can still race.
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
When authorization is off, only the stored owner may replace a procedure.
When Ranger is on, the checks above also write a Ranger access audit on allow
and on deny. `CREATE` is audited once, at analysis. `CALL`, `EXEC`, `DROP`,
and a replace of another user's procedure are audited when the batch runs.
`SHOW PROCEDURES` is unchanged: `ANY` on the database, the same as `SHOW TABLES`.
A denial fails the batch with a message that starts with `AuthorizationException`.
`TRY`/`CATCH` and LPSQL `EXCEPTION WHEN OTHERS` do not catch it. That includes a
procedure denial reached through dynamic SQL, and a table denial from child SQL.
The message is the same when the procedure does not exist, so a denial does not
reveal that.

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
| `owner` | Short user name recorded at create time |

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

## Known limits

A procedure's client result uses the column types of its final `SELECT`.
A `BINARY` column is returned to the client as `STRING`.
`NULL` concatenated with `+` or `||` is treated as an empty string.
`CALL` and `EXEC proc` need Ranger `select` on the `udf` resource. There is no
separate execute privilege and no procedure resource in the Hive service definition.

A `CALL` that Ranger allows looks like this access event:

```text
resourceType: @udf
accessType: select
resourcePath: default/ranger_p
requestData: TSQL EXEC ranger_p;
accessResult: 1
```

`accessResult` is `0` when Ranger denies the call. `CREATE` uses `create`,
`DROP` uses `drop`, and replacing another user's procedure uses `all`.
`SHOW PROCEDURES` stays `resourceType: @database` and `accessType: _ANY`.

Each `CALL` or `EXEC` writes one Ranger event, including calls inside a loop
and recursive calls, up to `--tsql_max_steps` events in one batch. `requestData`
is the client batch that started the call, including when the check is for a
nested procedure. Procedures are stored through Hive's stored-procedure API, so
a client that can call the metastore directly bypasses these checks.
`RangerProcedureAuditTest` needs Ranger admin on `localhost:6080` and is not
part of the default CI job.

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
