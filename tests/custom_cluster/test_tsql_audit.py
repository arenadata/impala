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

from __future__ import absolute_import, division, print_function

import json
import os
import time

import pytest

from tests.common.custom_cluster_test_suite import CustomClusterTestSuite

AUDIT_LOG_DIR = 'tsql_audit_log_dir'
AUDIT_KEYS = (
    'query_id', 'session_id', 'start_time', 'authorization_failure', 'status',
    'user', 'impersonator', 'statement_type', 'network_address', 'sql_statement',
    'catalog_objects')


class TestTsqlAudit(CustomClusterTestSuite):
  """Procedure operations land in the Impala audit event log."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      impalad_args="--audit_event_log_dir={" + AUDIT_LOG_DIR + "} "
                   "--abort_on_failed_audit_event=false",
      tmp_dir_placeholders=[AUDIT_LOG_DIR])
  def test_procedure_audit_records(self, unique_database):
    proc = unique_database + ".audit_p"
    wrapper = unique_database + ".audit_wrapper"
    create = "TSQL\nCREATE PROCEDURE %s AS BEGIN SELECT 1 AS n; END" % proc
    show = "SHOW PROCEDURES IN `%s`" % unique_database
    call = "LPSQL\nCALL %s();" % proc
    create_wrapper = "TSQL\nCREATE PROCEDURE %s AS BEGIN EXEC %s; END" % (wrapper, proc)
    call_wrapper = "TSQL\nEXEC %s;" % wrapper
    missing = "TSQL\nEXEC missing_audit_proc;"
    denied = ("TSQL\nBEGIN TRY DROP PROCEDURE %s; END TRY "
        "BEGIN CATCH END CATCH" % proc)
    marker = "SELECT 1 AS audit_marker"

    for sql in (create, show, call, create_wrapper, call_wrapper):
      self.execute_query_expect_success(self.client, sql)
    self.execute_query_expect_failure(self.client, missing)
    self.execute_query_expect_failure(self.client, denied, user='impala_other')
    self.execute_query_expect_failure(self.client, "TSQL\nTHIS IS NOT VALID;")
    self.execute_query_expect_success(self.client, marker)

    expected = (create, show, call, create_wrapper, call_wrapper, missing, denied,
        marker)
    records = self._wait_for_records(expected, timeout_secs=30)

    record = self._find(records, show)
    self._assert_schema(record)
    assert record['statement_type'] == 'SHOW_PROCEDURES'
    assert record['authorization_failure'] is False
    assert any(obj.get('object_type') == 'DATABASE' for obj in record['catalog_objects'])

    record = self._find(records, create)
    self._assert_schema(record)
    assert record['statement_type'] == 'TSQL'
    assert record['catalog_objects'] == [self._function(proc, 'CREATE')]

    record = self._find(records, call)
    self._assert_schema(record)
    assert record['statement_type'] == 'LPSQL'
    assert record['catalog_objects'] == [self._function(proc, 'SELECT')]

    record = self._find(records, create_wrapper)
    assert record['catalog_objects'] == [self._function(wrapper, 'CREATE')]

    record = self._find(records, call_wrapper)
    assert record['statement_type'] == 'TSQL'
    assert record['catalog_objects'] == [
        self._function(wrapper, 'SELECT'), self._function(proc, 'SELECT')]

    record = self._find(records, missing)
    self._assert_schema(record)
    assert record['statement_type'] == 'TSQL'
    assert record['status']
    assert record['authorization_failure'] is False

    record = self._find(records, denied)
    self._assert_schema(record)
    assert record['statement_type'] == 'TSQL'
    assert record['authorization_failure'] is True
    assert record['status'].startswith('AuthorizationException:')
    assert record['catalog_objects'] == [self._function(proc, 'DROP')]

    assert self._find(records, marker)['statement_type'] == 'QUERY'

    for record in records:
      sql = record.get('sql_statement', '')
      assert 'THIS IS NOT VALID' not in sql

    inner = [record for record in records
        if record['statement_type'] == 'QUERY'
        and 'SELECT 1 AS N' in record['sql_statement'].upper()]
    assert inner, "inner SELECT of the procedure was not audited as QUERY"
    self._assert_schema(inner[0])

  def _assert_schema(self, record):
    for key in AUDIT_KEYS:
      assert key in record, "missing audit key %s in %s" % (key, record)

  def _function(self, name, privilege):
    return {'name': name.lower(), 'object_type': 'FUNCTION', 'privilege': privilege}

  def _lookup(self, records, sql):
    # The audit writer replaces newlines with spaces.
    text = sql.replace('\n', ' ')
    for record in records:
      if record.get('sql_statement') == text:
        return record
    return None

  def _find(self, records, sql):
    record = self._lookup(records, sql)
    assert record is not None, "no audit record for %s" % sql
    return record

  def _wait_for_records(self, expected, timeout_secs):
    deadline = time.time() + timeout_secs
    records = []
    while time.time() < deadline:
      records = self._read_records()
      if all(self._lookup(records, sql) is not None for sql in expected):
        return records
      time.sleep(1)
    return records

  def _read_records(self):
    records = []
    audit_dir = self.get_tmp_dir(AUDIT_LOG_DIR)
    if not os.path.isdir(audit_dir):
      return records
    for name in os.listdir(audit_dir):
      path = os.path.join(audit_dir, name)
      if not os.path.isfile(path):
        continue
      with open(path) as audit_file:
        for line in audit_file:
          # A line without its newline is still being written.
          if not line.endswith('\n'):
            continue
          line = line.strip()
          if not line:
            continue
          payload = json.loads(line)
          if not payload:
            continue
          records.append(payload[min(payload)])
    return records
