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
import glob
import os
import re
import subprocess
import tempfile
from time import sleep

import pytest
import requests
from six.moves.urllib.parse import urlsplit

from tests.common.custom_cluster_test_suite import CustomClusterTestSuite
from tests.common.environ import build_flavor_timeout
from tests.common.skip import SkipIfApacheHive
from tests.common.test_dimensions import create_exec_option_dimension
from tests.util.db2_fetch_probe import db2_fetch_probe
from tests.util.filesystem_utils import get_fs_path


class TestExtDataSources(CustomClusterTestSuite):
  """Impala query tests for external data sources."""

  @classmethod
  def get_workload(self):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestExtDataSources, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_dimension(create_exec_option_dimension(
        exec_single_node_option=[100]))

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      impalad_args="--use_local_catalog=true",
      catalogd_args="--catalog_topic_mode=minimal")
  def test_data_source_tables(self, vector, unique_database, unique_name):
    """Start Impala cluster in LocalCatalog Mode"""
    self.run_test_case('QueryTest/data-source-tables', vector, use_db=unique_database,
        test_file_vars={'$UNIQUE_DATASOURCE': unique_name})

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      impalad_args="--use_local_catalog=true",
      catalogd_args="--catalog_topic_mode=minimal")
  def test_jdbc_data_source(self, vector, unique_database):
    """Start Impala cluster in LocalCatalog Mode"""
    self.run_test_case('QueryTest/jdbc-data-source', vector, use_db=unique_database)

  def _create_postgres_table(self, database, table, schema, fetch_size):
    driver = get_fs_path('/test-warehouse/data-sources/jdbc-drivers/postgresql-jdbc.jar')
    self.execute_query("""
      CREATE EXTERNAL TABLE {database}.{table} ({schema}) STORED BY JDBC
      TBLPROPERTIES (
        'database.type'='POSTGRES',
        'jdbc.url'='jdbc:postgresql://{host}:5432/functional',
        'jdbc.properties'='ApplicationName=impala-{table}',
        'jdbc.driver'='org.postgresql.Driver',
        'driver.url'='{driver}',
        'dbcp.username'='hiveuser',
        'dbcp.password'='password',
        'jdbc.fetch.size'='{fetch_size}',
        'table'='{table}')""".format(database=database, table=table, schema=schema,
        host=os.environ['INTERNAL_LISTEN_HOST'], fetch_size=fetch_size, driver=driver))

  def _assert_postgres_scan_closed(self, database, table):
    query = "SELECT COUNT(*) FROM {0}.pg_stat_activity WHERE " \
        "application_name = 'impala-{1}'".format(database, table)
    self.assert_eventually(30, 1, lambda: int(self.execute_scalar(query)) == 0,
        lambda: 'PostgreSQL scan connection was left open for ' + table)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(jvm_args='-Xmx512m', cluster_size=1)
  def test_postgres_streaming_larger_than_heap(self, unique_database):
    self._create_postgres_table(unique_database, 'jdbc_streaming_rows',
        'id INT, payload STRING', 64)
    self._create_postgres_table(unique_database, 'pg_stat_activity',
        'application_name STRING', 16)
    # Read 768 MiB through one JDBC scan. Aggregating the payload keeps the output small.
    query = 'SELECT SUM(LENGTH(payload)) FROM {0}.jdbc_streaming_rows'.format(
        unique_database)
    for row_count in (49152, 98304):
      result = self.execute_scalar(query + ' WHERE id <= ' + str(row_count),
          query_options={'clean_dbcp_ds_cache': 'false'})
      assert int(result) == row_count * 8192
    self._assert_postgres_scan_closed(unique_database, 'jdbc_streaming_rows')

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args='--data_source_batch_size=16',
      cluster_size=1)
  def test_postgres_streaming_read_error(self, unique_database):
    self._create_postgres_table(unique_database, 'jdbc_streaming_error', 'value INT', 16)
    self._create_postgres_table(unique_database, 'pg_stat_activity',
        'application_name STRING', 16)
    query = 'SELECT SUM(value) FROM {0}.jdbc_streaming_error'.format(unique_database)
    error = self.execute_query_expect_failure(self.client, query,
        query_options={'clean_dbcp_ds_cache': 'false'})
    assert 'Error while retrieving next batch of rows' in str(error), str(error)
    assert 'division by zero' in str(error), str(error)
    self._assert_postgres_scan_closed(unique_database, 'jdbc_streaming_error')

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args='--data_source_batch_size=16',
      cluster_size=1)
  def test_postgres_streaming_cancel(self, unique_database):
    self._create_postgres_table(unique_database, 'jdbc_streaming_rows',
        'id INT, payload STRING', 16)
    self._create_postgres_table(unique_database, 'pg_stat_activity',
        'application_name STRING', 16)
    query = 'SELECT payload FROM {0}.jdbc_streaming_rows'.format(unique_database)
    handle = self.execute_query_async(query, query_options={
        'clean_dbcp_ds_cache': 'false', 'spool_query_results': 'false'})
    try:
      assert len(self.client.fetch(query, handle, max_rows=1).data) == 1
      active = self.execute_scalar("SELECT COUNT(*) FROM {0}.pg_stat_activity WHERE "
          "application_name = 'impala-jdbc_streaming_rows'".format(unique_database))
      assert int(active) == 1
      self.client.cancel(handle)
      self._assert_postgres_scan_closed(unique_database, 'jdbc_streaming_rows')
    finally:
      self.close_query(handle)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      impalad_args='--data_source_batch_size=2048')
  def test_data_source_big_batch_size(self, vector, unique_database, unique_name):
    """Run test with batch size greater than default size 1024"""
    self.run_test_case('QueryTest/data-source-tables', vector, use_db=unique_database,
        test_file_vars={'$UNIQUE_DATASOURCE': unique_name})

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      impalad_args='--data_source_batch_size=512')
  def test_data_source_small_batch_size(self, vector, unique_database, unique_name):
    """Run test with batch size less than default size 1024"""
    self.run_test_case('QueryTest/data-source-tables', vector, use_db=unique_database,
        test_file_vars={'$UNIQUE_DATASOURCE': unique_name})

  @SkipIfApacheHive.data_connector_not_supported
  @pytest.mark.execute_serially
  def test_restart_catalogd(self, vector, unique_database):
    """Restart Catalog server after creating a data source. Verify that the data source
    object is persistent across restarting of Catalog server."""
    DROP_DATA_SOURCE_QUERY = "DROP DATA SOURCE IF EXISTS test_restart_persistent"
    CREATE_DATA_SOURCE_QUERY = "CREATE DATA SOURCE test_restart_persistent " \
        "LOCATION '/test-warehouse/data-sources/jdbc-data-source.jar' " \
        "CLASS 'org.apache.impala.extdatasource.jdbc.PersistentJdbcDataSource' " \
        "API_VERSION 'V1'"
    SHOW_DATA_SOURCE_QUERY = "SHOW DATA SOURCES LIKE 'test_restart_*'"

    # Create a data source and verify that the object is created successfully.
    self.execute_query_expect_success(self.client, DROP_DATA_SOURCE_QUERY)
    self.execute_query_expect_success(self.client, CREATE_DATA_SOURCE_QUERY)
    result = self.execute_query(SHOW_DATA_SOURCE_QUERY)
    assert result.success, str(result)
    assert "PersistentJdbcDataSource" in result.get_data()

    # Restart Catalog server.
    self.cluster.catalogd.restart()
    wait_time_s = build_flavor_timeout(90, slow_build_timeout=180)
    self.cluster.statestored.service.wait_for_metric_value('statestore.live-backends',
        expected_value=4, timeout=wait_time_s)

    # Verify that the data source object is still available after restarting Catalog
    # server.
    result = self.execute_query(SHOW_DATA_SOURCE_QUERY)
    assert result.success, str(result)
    assert "PersistentJdbcDataSource" in result.get_data()
    # Remove the data source
    self.execute_query_expect_success(self.client, DROP_DATA_SOURCE_QUERY)
    result = self.execute_query(SHOW_DATA_SOURCE_QUERY)
    assert result.success, str(result)
    assert "PersistentJdbcDataSource" not in result.get_data()

  @SkipIfApacheHive.data_connector_not_supported
  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
    statestored_args="--use_subscriber_id_as_catalogd_priority=true "
                     "--statestore_heartbeat_frequency_ms=1000",
    catalogd_args="--catalogd_ha_reset_metadata_on_failover=false",
    start_args="--enable_catalogd_ha")
  def test_catalogd_ha_failover(self):
    """The test case for cluster started with catalogd HA enabled."""
    DROP_DATA_SOURCE_QUERY = "DROP DATA SOURCE IF EXISTS test_failover_persistent"
    CREATE_DATA_SOURCE_QUERY = "CREATE DATA SOURCE test_failover_persistent " \
        "LOCATION '/test-warehouse/data-sources/jdbc-data-source.jar' " \
        "CLASS 'org.apache.impala.extdatasource.jdbc.FailoverInSyncJdbcDataSource' " \
        "API_VERSION 'V1'"
    SHOW_DATA_SOURCE_QUERY = "SHOW DATA SOURCES LIKE 'test_failover_*'"
    # Verify two catalogd instances are created with one as active.
    catalogds = self.cluster.catalogds()
    assert(len(catalogds) == 2)
    catalogd_service_1 = catalogds[0].service
    catalogd_service_2 = catalogds[1].service
    assert(catalogd_service_1.get_metric_value("catalog-server.active-status"))
    assert(not catalogd_service_2.get_metric_value("catalog-server.active-status"))

    # Create a data source and verify that the object is created successfully.
    self.execute_query_expect_success(self.client, DROP_DATA_SOURCE_QUERY)
    self.execute_query_expect_success(self.client, CREATE_DATA_SOURCE_QUERY)
    result = self.execute_query(SHOW_DATA_SOURCE_QUERY)
    assert result.success, str(result)
    assert "FailoverInSyncJdbcDataSource" in result.get_data()

    # Kill active catalogd
    catalogds[0].kill()
    # Wait for long enough for the statestore to detect the failure of active catalogd
    # and assign active role to standby catalogd.
    catalogd_service_2.wait_for_metric_value(
        "catalog-server.active-status", expected_value=True, timeout=30)
    assert(catalogd_service_2.get_metric_value("catalog-server.active-status"))

    # Wait until coordinator receive failover notification.
    coordinator_service = self.cluster.impalads[0].service
    expected_catalog_service_port = catalogd_service_2.get_catalog_service_port()
    received_failover_notification = False
    retry_count = 30
    while (retry_count > 0):
      active_catalogd_address = \
          coordinator_service.get_metric_value("catalog.active-catalogd-address")
      _, catalog_service_port = active_catalogd_address.split(":")
      if (int(catalog_service_port) == expected_catalog_service_port):
        received_failover_notification = True
        break
      retry_count -= 1
      sleep(1)
    assert received_failover_notification, \
        "Coordinator did not receive notification of Catalog service failover."

    # Verify that the data source object is available in the catalogd of HA pair.
    result = self.execute_query(SHOW_DATA_SOURCE_QUERY)
    assert result.success, str(result)
    assert "FailoverInSyncJdbcDataSource" in result.get_data()
    # Remove the data source
    self.execute_query_expect_success(self.client, DROP_DATA_SOURCE_QUERY)
    result = self.execute_query(SHOW_DATA_SOURCE_QUERY)
    assert result.success, str(result)
    assert "FailoverInSyncJdbcDataSource" not in result.get_data()


class TestMySqlExtJdbcTables(CustomClusterTestSuite):
  """Impala query tests for external jdbc tables on MySQL server."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def _setup_mysql_test_env(cls):
    # Download MySQL docker image and jdbc driver, start MySQL server, create database
    # and tables, create user account, load testing data, copy jdbc driver to HDFS, etc.
    script = os.path.join(os.environ['IMPALA_HOME'], 'testdata/bin/setup-mysql-env.sh')
    run_cmd = [script]
    try:
      subprocess.check_call(run_cmd, close_fds=True)
    except subprocess.CalledProcessError as e:
      if e.returncode == 10:
        pytest.skip("These tests requireadd the docker to be added to sudoer's group")
      elif e.returncode == 20:
        pytest.skip("Can't connect to local MySQL server")
      elif e.returncode == 30:
        pytest.skip("File /var/run/mysqld/mysqld.sock not found")
      else:
        # The mysql docker container creation and mysqld can fail due to multiple
        # reasons. This could be an Intermittent issue and need to re-run the test.
        pytest.xfail(reason="Failed to setup MySQL testing environment")

  @classmethod
  def _remove_mysql_test_env(cls):
    # Tear down MySQL server, remove its docker image, etc.
    script = os.path.join(os.environ['IMPALA_HOME'], 'testdata/bin/clean-mysql-env.sh')
    run_cmd = [script]
    subprocess.check_call(run_cmd, close_fds=True)

  @classmethod
  def setup_class(cls):
    if cls.exploration_strategy() != 'exhaustive':
      pytest.skip('These tests only run in exhaustive')
    cls._setup_mysql_test_env()
    super(TestMySqlExtJdbcTables, cls).setup_class()

  @classmethod
  def teardown_class(cls):
    cls._remove_mysql_test_env()
    super(TestMySqlExtJdbcTables, cls).teardown_class()

  @pytest.mark.execute_serially
  def test_mysql_ext_jdbc_tables(self, vector, unique_database):
    """Run tests for external jdbc tables on MySQL"""
    self.run_test_case('QueryTest/mysql-ext-jdbc-tables', vector, use_db=unique_database)

  @staticmethod
  def _mysql_cursor_fetches():
    output = subprocess.check_output(['docker', 'exec', 'mysql', 'mysql', '-uroot',
        '-psecret', '-NBe', "SHOW GLOBAL STATUS LIKE 'Com_stmt_fetch'"])
    return int(output.split()[1])

  def _create_mysql_table(self, database, table, schema):
    driver = get_fs_path('/test-warehouse/data-sources/jdbc-drivers/mysql-jdbc.jar')
    self.execute_query("""
      CREATE EXTERNAL TABLE {database}.{table} ({schema}) STORED BY JDBC
      TBLPROPERTIES (
        'database.type'='MYSQL',
        'jdbc.url'='jdbc:mysql://localhost:3306/functional',
        'jdbc.driver'='com.mysql.cj.jdbc.Driver',
        'driver.url'='{driver}',
        'dbcp.username'='hiveuser',
        'dbcp.password'='password',
        'jdbc.fetch.size'='50',
        'table'='{table}')""".format(database=database, table=table, schema=schema,
        driver=driver))

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(jvm_args='-Xmx128m', cluster_size=1)
  def test_mysql_streaming_larger_than_heap(self, unique_database):
    self._create_mysql_table(unique_database, 'jdbc_streaming_rows',
        'id INT, payload STRING')
    table = unique_database + '.jdbc_streaming_rows'
    query = 'SELECT SUM(LENGTH(payload)) FROM {} WHERE id <= {}'
    before = self._mysql_cursor_fetches()
    assert int(self.execute_scalar(query.format(table, 123))) == 123 * 8192
    assert self._mysql_cursor_fetches() - before == 3
    assert int(self.execute_scalar(query.format(table, 32768))) == 32768 * 8192

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args='--data_source_batch_size=16',
      cluster_size=1)
  def test_mysql_streaming_read_error(self, unique_database):
    self._create_mysql_table(unique_database, 'jdbc_streaming_error',
        'id INT, bad_value INT')
    query = 'SELECT SUM(bad_value) FROM {}.jdbc_streaming_error'.format(unique_database)
    assert int(self.execute_scalar(query + ' WHERE id <= 123')) == 123
    error = self.execute_query_expect_failure(self.client, query,
        query_options={'clean_dbcp_ds_cache': 'false'})
    assert 'Error while reading JDBC column bad_value' in str(error), str(error)
    assert "Cannot determine value type from string 'invalid'" in str(error), str(error)


def _jdbc_test_connection_properties(engine, driver):
  prefix = 'IMPALA_TEST_{}_JDBC_'.format(engine)
  options = {'URL': 'jdbc.url', 'DRIVER_URL': 'driver.url', 'USER': 'dbcp.username',
      'PASSWORD': 'dbcp.password'}
  missing = [prefix + option for option in options
             if not os.environ.get(prefix + option)]
  if missing:
    pytest.skip('Set {} to run the {} JDBC tests'.format(', '.join(missing), engine))
  properties = {prop: os.environ[prefix + option] for option, prop in options.items()}
  properties.update({'database.type': engine, 'jdbc.driver': driver})
  return properties


def _create_inline_jdbc_test_table(suite, table, schema, source, connection,
    fetch_size=50):
  properties = dict(connection)
  properties.update({'table': source, 'jdbc.fetch.size': str(fetch_size)})
  for key, value in properties.items():
    properties[key] = value.replace('\\', '\\\\').replace("'", "\\'")
  entries = ["'{}'='{}'".format(key, value) for key, value in properties.items()]
  suite.execute_query('CREATE EXTERNAL TABLE {} ({}) STORED BY JDBC TBLPROPERTIES ({})'
      .format(table, schema, ', '.join(entries)))


class TestJethroExtJdbcTables(CustomClusterTestSuite):
  """Uses a test Jethro instance and a Jethro JDBC JAR readable by Impala."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def setup_class(cls):
    cls.connection = _jdbc_test_connection_properties(
        'JETHRO_DATA', 'com.jethrodata.JethroDriver')
    super(TestJethroExtJdbcTables, cls).setup_class()

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(jvm_args='-Xmx128m',
      impalad_args='--data_source_batch_size=16', cluster_size=1)
  def test_jethro_streaming_larger_than_heap(self, unique_database):
    """Requires IDs 1 through 65536 and payloads of at least 128 ASCII bytes."""
    source_table = os.environ.get('IMPALA_TEST_JETHRO_DATA_JDBC_STREAMING_TABLE')
    if not source_table:
      pytest.skip('Set IMPALA_TEST_JETHRO_DATA_JDBC_STREAMING_TABLE to a Jethro table '
                  'with id INT and payload STRING columns')
    # Use narrow rows to limit the memory needed for each message from the driver.
    for groups in (18, 24):
      table = '{}.jdbc_streaming_rows_{}'.format(unique_database, groups)
      source = ('(SELECT SUBSTRING(s.payload, 1, 128) payload FROM {0} s CROSS JOIN '
                '(SELECT id FROM {0} WHERE id <= {1}) t) samples'
                .format(source_table, groups))
      _create_inline_jdbc_test_table(self, table, 'payload STRING', source,
          self.connection)
      result = self.execute_scalar('SELECT SUM(LENGTH(payload)) FROM ' + table,
          query_options={'clean_dbcp_ds_cache': 'false'})
      assert int(result) == groups * 65536 * 128

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args='--data_source_batch_size=16',
      cluster_size=1)
  def test_jethro_streaming_read_error(self, unique_database):
    table = unique_database + '.jdbc_streaming_error'
    source = "(SELECT 'invalid' AS bad_value) samples"
    _create_inline_jdbc_test_table(self, table, 'bad_value INT', source, self.connection)
    error = self.execute_query_expect_failure(self.client,
        'SELECT SUM(bad_value) FROM ' + table,
        query_options={'clean_dbcp_ds_cache': 'false'})
    assert 'Error while reading JDBC column bad_value' in str(error), str(error)
    assert 'Illegal value' in str(error), str(error)


class TestOracleExtJdbcTables(CustomClusterTestSuite):
  """Uses a test Oracle database and an ojdbc11 JAR readable by Impala."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def setup_class(cls):
    cls.connection = _jdbc_test_connection_properties(
        'ORACLE', 'oracle.jdbc.OracleDriver')
    super(TestOracleExtJdbcTables, cls).setup_class()

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(jvm_args='-Xmx128m', cluster_size=1)
  def test_oracle_streaming_larger_than_heap(self, unique_database):
    table = unique_database + '.jdbc_streaming_rows'
    source = ('(SELECT LEVEL id, RPAD(CHR(120), 4000, CHR(120)) payload '
              'FROM dual CONNECT BY LEVEL <= 65536)')
    _create_inline_jdbc_test_table(self, table, 'id INT, payload STRING', source,
        self.connection)
    query = 'SELECT SUM(LENGTH(payload)) FROM {} WHERE id <= {}'
    for row_count in (40960, 65536):
      assert int(self.execute_scalar(query.format(table, row_count))) == row_count * 4000

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args='--data_source_batch_size=16',
      cluster_size=1)
  def test_oracle_streaming_read_error(self, unique_database):
    table = unique_database + '.jdbc_streaming_error'
    source = ('(SELECT LEVEL id, CASE WHEN LEVEL = 124 THEN CHR(120) ELSE CHR(49) END '
              'bad_value FROM dual CONNECT BY LEVEL <= 200)')
    _create_inline_jdbc_test_table(self, table, 'id INT, bad_value INT', source,
        self.connection)
    query = 'SELECT SUM(bad_value) FROM ' + table
    assert int(self.execute_scalar(query + ' WHERE id <= 123')) == 123
    error = self.execute_query_expect_failure(self.client, query,
        query_options={'clean_dbcp_ds_cache': 'false'})
    assert 'Error while reading JDBC column bad_value' in str(error), str(error)
    assert 'ORA-17059' in str(error), str(error)


class TestMsSqlExtJdbcTables(CustomClusterTestSuite):
  """Uses SQL Server 2022+ at compatibility level 160 or higher.

  The cursor test queries sys.dm_exec_cursors using VIEW SERVER PERFORMANCE STATE.
  """

  STREAMING_ROWS = ('(SELECT value AS id, REPLICATE(CHAR(120), 8000) AS payload '
                    'FROM GENERATE_SERIES(1, 32768)) AS series')

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def setup_class(cls):
    cls.connection = _jdbc_test_connection_properties('MSSQL',
        'com.microsoft.sqlserver.jdbc.SQLServerDriver')
    super(TestMsSqlExtJdbcTables, cls).setup_class()

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(jvm_args='-Xmx128m', cluster_size=1)
  def test_mssql_streaming_larger_than_heap(self, unique_database):
    table = unique_database + '.jdbc_streaming_rows'
    _create_inline_jdbc_test_table(self, table, 'id INT, payload STRING',
        self.STREAMING_ROWS, self.connection)
    query = 'SELECT SUM(LENGTH(payload)) FROM {} WHERE id <= {}'
    for row_count in (20480, 32768):
      assert int(self.execute_scalar(query.format(table, row_count))) == row_count * 8000

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args='--data_source_batch_size=16',
      cluster_size=1)
  def test_mssql_streaming_read_error(self, unique_database):
    table = unique_database + '.jdbc_streaming_error'
    source = ('(SELECT value AS id, CASE WHEN value = 124 THEN CHAR(120) '
              'ELSE CHAR(49) END AS bad_value FROM GENERATE_SERIES(1, 200)) AS series')
    _create_inline_jdbc_test_table(self, table, 'id INT, bad_value INT', source,
        self.connection)
    query = 'SELECT SUM(bad_value) FROM ' + table
    assert int(self.execute_scalar(query + ' WHERE id <= 123')) == 123
    error = self.execute_query_expect_failure(self.client, query,
        query_options={'clean_dbcp_ds_cache': 'false'})
    assert 'Error while reading JDBC column bad_value' in str(error), str(error)
    assert 'converting the char value to JDBC data type INTEGER' in str(error), str(error)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args='--data_source_batch_size=16',
      cluster_size=1)
  def test_mssql_cursor_fetch_size(self, unique_database):
    if re.search(r';\s*selectMethod\s*=', self.connection['jdbc.url'], re.IGNORECASE):
      pytest.skip('The SQL Server cursor test needs a JDBC URL without selectMethod')
    application = 'impala-jdbc-' + unique_database
    monitor_table = unique_database + '.jdbc_cursor_buffers'
    monitor_source = """(SELECT COALESCE(c.fetch_buffer_size, 0) AS fetch_buffer_size
        FROM sys.dm_exec_sessions s LEFT JOIN sys.dm_exec_cursors(0) c
        ON c.session_id = s.session_id AND c.is_open = 1
        WHERE s.program_name = '{}') AS buffers""".format(application)
    _create_inline_jdbc_test_table(self, monitor_table, 'fetch_buffer_size INT',
        monitor_source, self.connection)
    monitor_query = 'SELECT COALESCE(SUM(fetch_buffer_size), -1) FROM ' + monitor_table
    for fetch_size, select_method, expected in ((50, '', 50), (10, '', 10),
        (50, ';selectMethod=direct', 0), (0, '', 0)):
      table = '{}.jdbc_streaming_rows_{}_{}'.format(
          unique_database, fetch_size, 'direct' if select_method else 'default')
      connection = dict(self.connection)
      connection['jdbc.url'] += ';applicationName=' + application + select_method
      _create_inline_jdbc_test_table(self, table, 'id INT, payload STRING',
          self.STREAMING_ROWS, connection, fetch_size)
      query = 'SELECT payload FROM ' + table
      handle = self.execute_query_async(query, query_options={
          'clean_dbcp_ds_cache': 'false', 'spool_query_results': 'false'})
      try:
        assert len(self.client.fetch(query, handle, max_rows=1).data) == 1
        actual = int(self.execute_scalar(monitor_query))
        assert actual == expected, 'Expected cursor buffer {}, got {}'.format(expected,
            actual)
        self.client.cancel(handle)
        self.assert_eventually(30, 1,
            lambda: int(self.execute_scalar(monitor_query)) == -1,
            lambda: 'SQL Server connection was left open for ' + table)
      finally:
        self.close_query(handle)


class TestDb2ExtJdbcTables(CustomClusterTestSuite):
  """Uses Db2 LUW with the IBM JCC driver and access to MON_GET_CONNECTION."""

  DIGITS = '(VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9))'
  NUMBERS = ('(SELECT 1+a.n+10*b.n+100*c.n+1000*d.n+10000*e.n AS id '
             'FROM {digits} AS a(n) CROSS JOIN {digits} AS b(n) '
             'CROSS JOIN {digits} AS c(n) CROSS JOIN {digits} AS d(n) '
             'CROSS JOIN {digits} AS e(n)) AS numbers').format(digits=DIGITS)

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def setup_class(cls):
    cls.connection = _jdbc_test_connection_properties('DB2', 'com.ibm.db2.jcc.DB2Driver')
    super(TestDb2ExtJdbcTables, cls).setup_class()

  def _db2_connection_with_properties(self, properties):
    connection = dict(self.connection)
    url = connection['jdbc.url']
    if ':' not in url.rsplit('/', 1)[-1]:
      url += ':'
    elif not url.endswith((':', ';')):
      url += ';'
    connection['jdbc.url'] = url + properties + ';'
    return connection

  def _db2_scan_monitor(self, database):
    application = 'impala-jdbc-' + database
    connection = self._db2_connection_with_properties(
        'clientApplicationInformation=' + application)
    table = database + '.jdbc_db2_connections'
    source = ("(SELECT APPLICATION_HANDLE FROM TABLE(MON_GET_CONNECTION(NULL, -2)) AS c "
              "WHERE CLIENT_APPLNAME = '{}') AS connections".format(application))
    _create_inline_jdbc_test_table(self, table, 'application_handle BIGINT', source,
        self.connection)
    return connection, 'SELECT COUNT(*) FROM ' + table

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(jvm_args='-Xmx128m', cluster_size=1,
      impalad_args='--data_source_batch_size=16')
  def test_db2_streaming_larger_than_heap(self, unique_database):
    connection, monitor = self._db2_scan_monitor(unique_database)
    table = unique_database + '.jdbc_streaming_rows'
    source = ("(SELECT id, RPAD(CAST(id AS VARCHAR(12)), 8192, 'x') AS payload "
              "FROM {} WHERE id <= 32768) AS samples".format(self.NUMBERS))
    _create_inline_jdbc_test_table(self, table, 'id INT, payload STRING', source,
        connection)
    query = 'SELECT SUM(LENGTH(payload)) FROM {} WHERE id <= {}'
    for row_count in (20480, 32768):
      result = self.execute_scalar(query.format(table, row_count),
          query_options={'clean_dbcp_ds_cache': 'false'})
      assert int(result) == row_count * 8192
      self.assert_eventually(30, 1, lambda: int(self.execute_scalar(monitor)) == 0)

    query = 'SELECT payload FROM ' + table
    handle = self.execute_query_async(query, query_options={
        'clean_dbcp_ds_cache': 'false', 'spool_query_results': 'false'})
    try:
      assert len(self.client.fetch(query, handle, max_rows=1).data) == 1
      assert int(self.execute_scalar(monitor)) == 1
      self.client.cancel(handle)
      self.assert_eventually(30, 1, lambda: int(self.execute_scalar(monitor)) == 0,
          lambda: 'Db2 scan connection was left open after cancellation')
    finally:
      self.close_query(handle)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args='--data_source_batch_size=16',
      cluster_size=1)
  def test_db2_streaming_read_error(self, unique_database):
    connection, monitor = self._db2_scan_monitor(unique_database)
    table = unique_database + '.jdbc_streaming_error'
    source = ("(SELECT id, CASE WHEN id = 124 THEN 'invalid' ELSE '1' END AS bad_value "
              "FROM {} WHERE id <= 200 ORDER BY id FETCH FIRST 200 ROWS ONLY) AS samples"
              .format(self.NUMBERS))
    _create_inline_jdbc_test_table(self, table, 'id INT, bad_value INT', source,
        connection)
    query = 'SELECT SUM(bad_value) FROM ' + table
    assert int(self.execute_scalar(query + ' WHERE id <= 123')) == 123
    error = self.execute_query_expect_failure(self.client, query,
        query_options={'clean_dbcp_ds_cache': 'false'})
    assert 'Error while reading JDBC column bad_value' in str(error), str(error)
    assert 'Invalid data conversion' in str(error), str(error)
    self.assert_eventually(30, 1, lambda: int(self.execute_scalar(monitor)) == 0,
        lambda: 'Db2 scan connection was left open after a read error')

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(cluster_size=1)
  def test_db2_fetch_size(self, unique_database):
    target = urlsplit(self.connection['jdbc.url'][len('jdbc:'):])
    if target.scheme != 'db2' or not target.hostname or \
        'sslconnection=true' in target.path.lower():
      pytest.skip('The Db2 fetch size test requires a plain TCP connection')
    source = '(SELECT id AS probe_id FROM {} WHERE id <= 123) AS samples'.format(
        self.NUMBERS)
    for fetch_size, expected in ((50, [50, 50, 23]), (10, [10] * 12 + [3])):
      table = '{}.jdbc_fetch_probe_{}'.format(unique_database, fetch_size)
      with db2_fetch_probe(target.hostname, target.port or 50000) as probe:
        connection = dict(self.connection)
        connection['jdbc.url'] = 'jdbc:db2://127.0.0.1:{}{}'.format(
            probe.server_address[1], target.path)
        _create_inline_jdbc_test_table(self, table, 'probe_id INT', source, connection,
            fetch_size)
        assert int(self.execute_scalar('SELECT SUM(probe_id) FROM ' + table)) == 7626
        assert probe.requested == [fetch_size] * len(expected), probe.requested
        assert probe.received == expected, probe.received


class TestH2ExtJdbcTables(CustomClusterTestSuite):
  """Uses an H2 2.x database with a TCP JDBC URL and a readable driver JAR.

  The fetch size test uses H2 trace files, which require an administrator on the test DB.
  """

  TRACE_DIR = os.path.join(
      tempfile.gettempdir(), 'impala-h2-jdbc-{}'.format(os.getpid()))
  STREAMING_ROWS = ('(SELECT X AS id, RPAD(CAST(X AS VARCHAR), 8192, CHR(120)) '
                    'AS payload FROM SYSTEM_RANGE(1, 32768)) AS samples')

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def setup_class(cls):
    cls.connection = _jdbc_test_connection_properties('H2', 'org.h2.Driver')
    super(TestH2ExtJdbcTables, cls).setup_class()

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(jvm_args='-Xmx128m', cluster_size=1)
  def test_h2_streaming_larger_than_heap(self, unique_database):
    table = unique_database + '.jdbc_streaming_rows'
    _create_inline_jdbc_test_table(self, table, 'id INT, payload STRING',
        self.STREAMING_ROWS, self.connection)
    query = 'SELECT SUM(LENGTH(payload)) FROM {} WHERE id <= {}'
    for row_count in (20480, 32768):
      assert int(self.execute_scalar(query.format(table, row_count))) == row_count * 8192

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args='--data_source_batch_size=16',
      cluster_size=1)
  def test_h2_streaming_read_error(self, unique_database):
    table = unique_database + '.jdbc_streaming_error'
    connection = dict(self.connection)
    # Evaluate the failing expression when the TCP client fetches its third batch.
    connection['jdbc.url'] += ';LAZY_QUERY_EXECUTION=1'
    source = ('(SELECT X AS id, CASE WHEN X = 124 THEN 1 / (X - X) ELSE 1 END '
              'AS bad_value FROM SYSTEM_RANGE(1, 200)) AS samples')
    _create_inline_jdbc_test_table(self, table, 'id INT, bad_value INT', source,
        connection)
    query = 'SELECT SUM(bad_value) FROM ' + table
    assert int(self.execute_scalar(query + ' WHERE id <= 123')) == 123
    error = self.execute_query_expect_failure(self.client, query,
        query_options={'clean_dbcp_ds_cache': 'false'})
    assert 'Error while retrieving next batch of rows' in str(error), str(error)
    assert 'Division by zero' in str(error), str(error)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      jvm_args='-Dh2.clientTraceDirectory=' + TRACE_DIR, cluster_size=1)
  def test_h2_tcp_fetch_size(self, unique_database):
    connection = dict(self.connection)
    connection['jdbc.url'] += ';TRACE_LEVEL_FILE=3'
    trace_glob = os.path.join(self.TRACE_DIR, '*.trace.db')
    query = 'SELECT SUM(id) FROM {}'
    source = '(SELECT X AS id FROM SYSTEM_RANGE(1, 123)) AS h2_fetch_probe'
    for fetch_size, expected_batches in ((50, [50, 50, 23]), (10, [10] * 12 + [3])):
      table = '{}.jdbc_probe_{}'.format(unique_database, fetch_size)
      existing_traces = set(glob.glob(trace_glob))
      try:
        _create_inline_jdbc_test_table(self, table, 'id INT', source, connection,
            fetch_size)
        assert int(self.execute_scalar(query.format(table))) == 123 * 124 // 2

        # The pool can open a separate connection to validate its configuration.
        def completed_scan_traces():
          scan_traces = []
          for path in set(glob.glob(trace_glob)) - existing_traces:
            with open(path) as trace_file:
              trace = trace_file.read()
            if 'h2_fetch_probe' in trace and 'SESSION_CLOSE' in trace:
              scan_traces.append(trace)
          return scan_traces

        self.assert_eventually(30, 1, lambda: bool(completed_scan_traces()),
            lambda: 'No completed H2 scan trace for ' + table)
        scan_traces = completed_scan_traces()
        assert len(scan_traces) == 1, 'Expected one completed H2 scan trace'
        # The initial query response contains the first batch, then H2 fetches more rows.
        batches = [part.count('.getInt(1);')
                   for part in scan_traces[0].split('RESULT_FETCH_ROWS')]
        assert batches == expected_batches, batches
      finally:
        for path in set(glob.glob(trace_glob)) - existing_traces:
          os.unlink(path)


class TestImpalaExtJdbcTables(CustomClusterTestSuite):
  """Impala query tests for external jdbc tables in Impala cluster."""

  @classmethod
  def get_workload(cls):
    return 'functional-query'

  @classmethod
  def add_test_dimensions(cls):
    super(TestImpalaExtJdbcTables, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_dimension(create_exec_option_dimension(
        exec_single_node_option=[100]))

  @classmethod
  def _download_impala_jdbc_driver(cls):
    # Download Impala jdbc driver and copy jdbc driver to HDFS.
    script = os.path.join(
        os.environ['IMPALA_HOME'], 'testdata/bin/download-impala-jdbc-driver.sh')
    run_cmd = [script]
    try:
      subprocess.check_call(run_cmd, close_fds=True)
    except subprocess.CalledProcessError:
      assert False, "Failed to download Impala JDBC driver"

  @classmethod
  def setup_class(cls):
    cls._download_impala_jdbc_driver()
    super(TestImpalaExtJdbcTables, cls).setup_class()

  @classmethod
  def teardown_class(cls):
    super(TestImpalaExtJdbcTables, cls).teardown_class()

  @pytest.mark.execute_serially
  def test_impala_ext_jdbc_tables(self, vector, unique_database):
    """Run tests for external jdbc tables in Impala cluster"""
    self.run_test_case(
        'QueryTest/impala-ext-jdbc-tables', vector, use_db=unique_database)
    # Verify the settings of query options with Queries Web page on Impala coordinator
    response = requests.get("http://localhost:25000/queries?json")
    response_json = response.text
    assert "SET MAX_ERRORS=10000" in response_json, \
        "No matching option MAX_ERRORS found in the queries site."
    assert "SET MEM_LIMIT=1000000000" in response_json, \
        "No matching option MEM_LIMIT found in the queries site."
    assert "SET ENABLED_RUNTIME_FILTER_TYPES=\\\"BLOOM,MIN_MAX\\\"" in response_json or \
        "SET ENABLED_RUNTIME_FILTER_TYPES='BLOOM,MIN_MAX'" in response_json, \
        "No matching option ENABLED_RUNTIME_FILTER_TYPES found in the queries site."
    assert "SET QUERY_TIMEOUT_S=600" in response_json, \
        "No matching option QUERY_TIMEOUT_S found in the queries site."
    assert "SET REQUEST_POOL=\\\"default-pool\\\"" in response_json, \
        "No matching option REQUEST_POOL found in the queries site."
    assert "SET DEBUG_ACTION" not in response_json, \
        "Matching option DEBUG_ACTION found in the queries site."

  @pytest.mark.execute_serially
  def test_impala_ext_jdbc_tables_predicates(self, vector, unique_database):
    """Run tests for external jdbc tables in Impala cluster for new predicates"""
    self.run_test_case(
        'QueryTest/impala-ext-jdbc-tables-predicates', vector, use_db=unique_database)

  @staticmethod
  def _impala_jdbc_connection(database):
    return {
        'database.type': 'IMPALA',
        'jdbc.driver': 'com.cloudera.impala.jdbc.Driver',
        'jdbc.url': 'jdbc:impala://{}:21050/{};AuthMech=0;UseNativeQuery=1'.format(
            os.environ['INTERNAL_LISTEN_HOST'], database),
        'driver.url': get_fs_path('/test-warehouse/data-sources/jdbc-drivers/'
                                  'ImpalaJDBC42.jar'),
        'dbcp.username': 'impala',
        'dbcp.password': '',
    }

  def _create_impala_jdbc_numbers(self, view):
    digits = ' UNION ALL '.join('SELECT {} AS n'.format(n) for n in range(10))
    self.execute_query("""
        CREATE VIEW {view} AS WITH digits AS ({digits})
        SELECT 1 + a.n + 10*b.n + 100*c.n + 1000*d.n + 10000*e.n AS id
        FROM digits a CROSS JOIN digits b CROSS JOIN digits c
        CROSS JOIN digits d CROSS JOIN digits e""".format(view=view, digits=digits))

  @staticmethod
  def _impala_jdbc_query_ids(query, state):
    response = requests.get('http://localhost:25000/queries?json', timeout=10)
    response.raise_for_status()
    return [record['query_id'] for record in response.json()[state]
            if record['stmt'].strip().lower() == query.lower()]

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(jvm_args='-Xmx128m', cluster_size=1,
      impalad_args='--data_source_batch_size=16')
  def test_impala_jdbc_streaming_larger_than_heap(self, unique_database):
    numbers = unique_database + '.jdbc_numbers'
    source = unique_database + '.jdbc_streaming_source'
    table = unique_database + '.jdbc_streaming_rows'
    self._create_impala_jdbc_numbers(numbers)
    self.execute_query("""
        CREATE VIEW {source} AS SELECT id, RPAD(CAST(id AS STRING), 8192, 'x') AS payload
        FROM {numbers} WHERE id <= 32768""".format(source=source, numbers=numbers))
    _create_inline_jdbc_test_table(self, table, 'id INT, payload STRING', source,
        self._impala_jdbc_connection(unique_database))
    query = 'SELECT SUM(LENGTH(payload)) FROM {} WHERE id <= {}'
    for row_count in (20480, 32768):
      assert int(self.execute_scalar(query.format(table, row_count))) == row_count * 8192

    query = 'SELECT payload FROM ' + table
    remote_query = 'SELECT payload FROM ' + source
    handle = self.execute_query_async(query, query_options={
        'clean_dbcp_ds_cache': 'false', 'spool_query_results': 'false'})
    try:
      assert len(self.client.fetch(query, handle, max_rows=1).data) == 1
      assert len(self._impala_jdbc_query_ids(remote_query, 'in_flight_queries')) == 1
      self.client.cancel(handle)
      self.assert_eventually(30, 1,
          lambda: not self._impala_jdbc_query_ids(remote_query, 'in_flight_queries'),
          lambda: 'Remote Impala JDBC query was left open after cancellation')
    finally:
      self.close_query(handle)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args='--data_source_batch_size=16',
      cluster_size=1)
  def test_impala_jdbc_streaming_read_error(self, unique_database):
    numbers = unique_database + '.jdbc_numbers'
    source = unique_database + '.jdbc_bad_values'
    table = unique_database + '.jdbc_streaming_error'
    self._create_impala_jdbc_numbers(numbers)
    self.execute_query("""
        CREATE VIEW {source} AS SELECT id,
        CASE WHEN id = 124 THEN 'invalid' ELSE '1' END AS bad_value
        FROM {numbers} WHERE id <= 200 ORDER BY id LIMIT 200
        """.format(source=source, numbers=numbers))
    _create_inline_jdbc_test_table(self, table, 'id INT, bad_value INT', source,
        self._impala_jdbc_connection(unique_database))
    query = 'SELECT SUM(bad_value) FROM ' + table
    assert int(self.execute_scalar(query + ' WHERE id <= 123')) == 123
    error = self.execute_query_expect_failure(self.client, query,
        query_options={'clean_dbcp_ds_cache': 'false'})
    assert 'Error while reading JDBC column bad_value' in str(error), str(error)
    assert '(10140) Error converting value to int' in str(error), str(error)
    remote_query = 'SELECT bad_value FROM ' + source
    self.assert_eventually(30, 1,
        lambda: not self._impala_jdbc_query_ids(remote_query, 'in_flight_queries'),
        lambda: 'Remote Impala JDBC query was left open after a read error')

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args='--vmodule=impala-hs2-server=3',
      cluster_size=1, disable_log_buffering=True)
  def test_impala_jdbc_fetch_size(self, unique_database):
    numbers = unique_database + '.jdbc_numbers'
    self._create_impala_jdbc_numbers(numbers)
    connection = self._impala_jdbc_connection(unique_database)
    row_count = 123
    for fetch_size in (50, 10):
      source = '{}.jdbc_fetch_source_{}'.format(unique_database, fetch_size)
      table = '{}.jdbc_fetch_probe_{}'.format(unique_database, fetch_size)
      self.execute_query('CREATE VIEW {} AS SELECT id FROM {} WHERE id <= {}'.format(
          source, numbers, row_count))
      _create_inline_jdbc_test_table(self, table, 'id INT', source, connection,
          fetch_size)
      assert int(self.execute_scalar('SELECT SUM(id) FROM ' + table)) == 123 * 124 // 2

      remote_query = 'SELECT id FROM ' + source
      self.assert_eventually(30, 1,
          lambda: bool(self._impala_jdbc_query_ids(remote_query, 'completed_queries')))
      query_ids = self._impala_jdbc_query_ids(remote_query, 'completed_queries')
      assert len(query_ids) == 1, query_ids
      log_prefix = r'FetchResults\(\): query_id={}'.format(query_ids[0])
      full_batches, last_batch = divmod(row_count, fetch_size)
      self.assert_impalad_log_contains('INFO', log_prefix + r' fetch_size=\d+$',
          expected_count=full_batches + 1)
      self.assert_impalad_log_contains('INFO', log_prefix + r' fetch_size={}$'.format(
          fetch_size), expected_count=full_batches + 1)
      self.assert_impalad_log_contains('INFO', log_prefix + ' #results={} has_more=true$'
          .format(fetch_size), expected_count=full_batches)
      self.assert_impalad_log_contains('INFO', log_prefix + ' #results={} has_more=false$'
          .format(last_batch))
