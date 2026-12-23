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
    self.execute_query_expect_success(
        self.client,
        "TSQL\nCREATE PROCEDURE %s AS BEGIN SELECT 1 AS n; END" % proc)
    self.execute_query_expect_success(self.client, "SHOW PROCEDURES IN `%s`"
        % unique_database)
    self.execute_query_expect_success(
        self.client, "LPSQL\nCALL %s();" % proc)
    self.execute_query_expect_success(self.client, "SELECT 1")
    self.execute_query_expect_failure(
        self.client, "TSQL\nEXEC missing_audit_proc;")
    self.execute_query_expect_failure(self.client, "TSQL\nTHIS IS NOT VALID;")

    records = self._wait_for_records(timeout_secs=30)
    types = [record['statement_type'] for record in records]
    assert 'SHOW_PROCEDURES' in types
    assert 'TSQL' in types
    assert 'LPSQL' in types
    assert 'QUERY' in types

    show = self._find(records, 'SHOW_PROCEDURES')
    self._assert_schema(show)
    assert show['authorization_failure'] is False
    assert any(obj.get('object_type') == 'DATABASE' for obj in show['catalog_objects'])

    failed = None
    for record in records:
      if record['statement_type'] == 'TSQL' and record['status']:
        failed = record
        break
    assert failed is not None, "runtime failure of a TSQL batch was not audited"
    self._assert_schema(failed)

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

  def _find(self, records, statement_type):
    for record in records:
      if record['statement_type'] == statement_type:
        return record
    raise AssertionError("no audit record with statement_type %s" % statement_type)

  def _wait_for_records(self, timeout_secs):
    deadline = time.time() + timeout_secs
    records = []
    while time.time() < deadline:
      records = self._read_records()
      types = set(record['statement_type'] for record in records)
      if 'SHOW_PROCEDURES' in types and 'TSQL' in types and 'LPSQL' in types:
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
          line = line.strip()
          if not line:
            continue
          payload = json.loads(line)
          if not payload:
            continue
          records.append(payload[min(payload)])
    return records
