# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# End-to-end checks for procedure batches. Runs on the minicluster (several
# impalads, HDFS), which is where a removed single-node workaround would show up.
from __future__ import absolute_import, division, print_function

import json
import time

from tests.common.impala_cluster import ImpalaCluster
from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIfFS
from tests.util.cancel_util import assert_kill_ok


class TestTsql(ImpalaTestSuite):
  @classmethod
  def add_test_dimensions(cls):
    super(TestTsql, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(lambda v:
        v.get_value('table_format').file_format == 'text'
        and v.get_value('table_format').compression_codec == 'none')

  def _batch(self, sql):
    return self.execute_query_expect_success(self.client, "TSQL\n" + sql)

  def test_numbers_quotes_and_call_scope(self, vector):
    result = self._batch(
        "DECLARE @acct STRING = '00123';\n"
        "DECLARE @id BIGINT = 9007199254740993;\n"
        "DECLARE @name STRING = 'O''Brien';\n"
        "SELECT @acct AS acct, @id AS id, @name AS name;")
    row = result.data[0]
    assert '00123' in row
    assert '9007199254740993' in row
    assert "O'Brien" in row

    self._batch(
        "CREATE PROCEDURE add_one @x INT, @y INT OUTPUT AS BEGIN\n"
        "  SET @y = @x + 1;\n"
        "  RETURN 7;\n"
        "END")
    called = self._batch(
        "DECLARE @out INT;\nDECLARE @n INT = 1;\nDECLARE @rc INT;\n"
        "EXEC @rc = add_one @x = 3, @y = @out OUTPUT;\n"
        "SELECT @rc AS rc, @out AS out, @n AS n;")
    text = called.data[0]
    assert '7' in text and '4' in text and '1' in text

  @SkipIfFS.qualified_path
  def test_no_duplicate_rows_without_num_nodes(self, vector):
    """Shapes that doubled on the local-filesystem VM must not double on HDFS."""
    self.client.execute("DROP TABLE IF EXISTS tsql_nums")
    self.client.execute("CREATE TABLE tsql_nums (n INT)")
    self.client.execute("INSERT INTO tsql_nums VALUES (1), (2), (3), (4)")
    total = self._batch(
        "DECLARE @n INT;\nDECLARE @s INT = 0;\n"
        "DECLARE c CURSOR FOR SELECT n FROM tsql_nums WHERE n > 1 ORDER BY n;\n"
        "OPEN c;\nFETCH NEXT FROM c INTO @n;\n"
        "WHILE @@FETCH_STATUS = 0 BEGIN\n"
        "  SET @s = @s + @n;\n"
        "  FETCH NEXT FROM c INTO @n;\n"
        "END\nSELECT @s AS total;")
    assert '9' in total.data[0]

    self.client.execute("DROP TABLE IF EXISTS tsql_amounts")
    self.client.execute("CREATE TABLE tsql_amounts (v INT)")
    self.client.execute("INSERT INTO tsql_amounts VALUES (10), (20)")
    snap = self._batch(
        "DROP TABLE IF EXISTS tsql_amount_mv;\n"
        "CREATE TABLE tsql_amount_mv AS SELECT SUM(v) AS total FROM tsql_amounts;\n"
        "INSERT INTO tsql_amounts VALUES (5);\n"
        "SELECT m.total AS materialized_total,\n"
        "  (SELECT SUM(v) FROM tsql_amounts) AS live_total\n"
        "FROM tsql_amount_mv m;")
    assert '30' in snap.data[0]
    assert '35' in snap.data[0]

  def test_client_result_keeps_column_types(self, vector):
    self._batch(
        "CREATE OR ALTER PROCEDURE typed_out AS BEGIN\n"
        "  SELECT CAST(1 AS INT) AS i,\n"
        "    CAST(2 AS BIGINT) AS b,\n"
        "    CAST(1.50 AS DECIMAL(10, 2)) AS d,\n"
        "    CAST(1.5 AS DOUBLE) AS f,\n"
        "    true AS flag,\n"
        "    CAST('2021-05-10' AS DATE) AS dt,\n"
        "    CAST('2021-05-10 00:00:00' AS TIMESTAMP) AS ts,\n"
        "    CAST(NULL AS INT) AS n;\n"
        "END")
    result = self._batch("EXEC typed_out;")
    bases = [t.split('(')[0].strip() for t in result.column_types]
    assert bases == [
        'INT', 'BIGINT', 'DECIMAL', 'DOUBLE', 'BOOLEAN', 'DATE', 'TIMESTAMP', 'INT']
    cols = result.data[0].split('\t')
    assert cols[0] == '1'
    assert cols[1] == '2'
    assert cols[2] in ('1.50', '1.5')
    assert cols[3] in ('1.5', '1.50')
    assert cols[4].lower() == 'true'
    assert cols[5] == '2021-05-10'
    assert cols[6].startswith('2021-05-10')
    assert cols[7] == 'NULL'

  def test_owner_cannot_be_replaced(self, vector):
    self._batch("CREATE PROCEDURE secret_proc AS BEGIN SELECT 'owner' AS who; END")
    failure = self.execute_query_expect_failure(
        self.client, "TSQL\nCREATE OR ALTER PROCEDURE secret_proc AS BEGIN "
        "SELECT 'hijacked' AS who; END", user='impala_other')
    text = str(failure).lower()
    assert 'owned by' in text or 'privileges' in text

  def _is_running(self, client, handle):
    state = client.get_state(handle)
    states = getattr(client, 'QUERY_STATES', None)
    if states is not None and state == states.get('RUNNING'):
      return True
    return 'RUNNING' in str(state).upper()

  def _wait_until_running(self, client, handle, timeout_s=10):
    deadline = time.time() + timeout_s
    while time.time() < deadline:
      if self._is_running(client, handle):
        return
      state = str(client.get_state(handle)).upper()
      if 'EXCEPTION' in state or 'ERROR' in state:
        raise AssertionError("procedure failed before it could be cancelled")
      time.sleep(0.2)
    raise AssertionError("procedure did not start running")

  def test_kill_query_stops_slow_child(self, vector):
    """KILL QUERY stops a procedure that is waiting inside sleep()."""
    handle = self.execute_query_async("TSQL\nSELECT sleep(60000) AS s;")
    try:
      self._wait_until_running(self.client, handle)
      query_id = self.client.get_query_id(handle)
      killer = self.create_client_for_nth_impalad(0, vector.get_protocol())
      try:
        assert_kill_ok(killer, query_id)
      finally:
        killer.close()
      deadline = time.time() + 10
      err = None
      while time.time() < deadline:
        try:
          self.client.fetch("TSQL\nSELECT sleep(60000) AS s;", handle)
        except Exception as e:
          err = str(e)
          break
        time.sleep(0.2)
      assert err is not None, "cancelled procedure kept running"
      assert 'cancel' in err.lower() or 'invalid or unknown query handle' in err.lower()
    finally:
      try:
        self.client.close_query(handle)
      except Exception:
        pass

  def test_close_session_stops_slow_child(self, vector):
    """Closing the issuing session stops the procedure and its child statement."""
    client = self.create_client_for_nth_impalad(0, vector.get_protocol())
    handle = client.execute_async("TSQL\nSELECT sleep(60000) AS s;")
    self._wait_until_running(client, handle)
    service = ImpalaCluster.get_e2e_test_cluster().impalads[0].service
    sessions = json.loads(service.read_debug_webpage("sessions?json")).get("sessions") or []
    closed = 0
    for session in sessions:
      inflight = session.get("num_inflight_queries") or 0
      if inflight and session.get("session_id"):
        service.read_debug_webpage("close_session?session_id=%s" % session["session_id"])
        closed += 1
    assert closed >= 1, "no session with the sleeping procedure"
    deadline = time.time() + 10
    while time.time() < deadline:
      queries = json.loads(service.read_debug_webpage("queries?json"))
      running = queries.get("in_flight_queries") or []
      if not any("sleep" in (q.get("stmt") or "").lower() for q in running):
        try:
          client.close()
        except Exception:
          pass
        return
      time.sleep(0.2)
    raise AssertionError("procedure still running after session close")
