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

package org.apache.impala.catalog.metastore;

import java.util.Collections;
import java.util.List;

import org.apache.hadoop.hive.common.ValidTxnList;
import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.CreateTableRequest;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.DeleteColumnStatisticsRequest;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.GetOpenTxnsResponse;
import org.apache.hadoop.hive.metastore.api.GetValidWriteIdsRequest;
import org.apache.hadoop.hive.metastore.api.GetValidWriteIdsResponse;
import org.apache.hadoop.hive.metastore.api.InvalidOperationException;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore.Iface;
import org.apache.hadoop.hive.metastore.txn.TxnCommonUtils;
import org.apache.thrift.TException;

/**
 * Serves the requests of Hive 4 metastore clients through the thrift methods that exist
 * before Hive 4. Every call takes the raw metastore thrift client and the arguments of
 * the legacy thrift method. A valid write ids request without a transaction list gets
 * one, Hive 3.1.3 rejects the request without it.
 */
public final class LegacyHmsCalls {
  private LegacyHmsCalls() {}

  public static void createDatabase(Iface hms, Database db) throws TException {
    // The database of a metastore before Hive 4 has no managed location: the call would
    // succeed without it.
    if (db.isSetManagedLocationUri()) {
      throw notBeforeHive4("CREATE DATABASE with MANAGEDLOCATION");
    }
    hms.create_database(db);
  }

  public static Database getDatabase(Iface hms, String dbName) throws TException {
    return hms.get_database(dbName);
  }

  public static void alterDatabase(Iface hms, String dbName, Database newDb)
      throws TException {
    hms.alter_database(dbName, newDb);
  }

  public static void dropDatabase(Iface hms, String dbName, boolean deleteData,
      boolean cascade) throws TException {
    hms.drop_database(dbName, deleteData, cascade);
  }

  public static void createTable(Iface hms, CreateTableRequest req) throws TException {
    Table tbl = req.getTable();
    boolean hasConstraints = req.isSetPrimaryKeys() || req.isSetForeignKeys()
        || req.isSetUniqueConstraints() || req.isSetNotNullConstraints()
        || req.isSetDefaultConstraints() || req.isSetCheckConstraints();
    if (hasConstraints) {
      hms.create_table_with_constraints(tbl, orEmpty(req.getPrimaryKeys()),
          orEmpty(req.getForeignKeys()), orEmpty(req.getUniqueConstraints()),
          orEmpty(req.getNotNullConstraints()), orEmpty(req.getDefaultConstraints()),
          orEmpty(req.getCheckConstraints()));
    } else if (req.isSetEnvContext()) {
      hms.create_table_with_environment_context(tbl, req.getEnvContext());
    } else {
      hms.create_table(tbl);
    }
  }

  public static void dropTable(Iface hms, String dbName, String tableName,
      boolean deleteData, EnvironmentContext envContext) throws TException {
    if (envContext != null) {
      // The purge of a table travels in the environment context.
      hms.drop_table_with_environment_context(dbName, tableName, deleteData, envContext);
    } else {
      hms.drop_table(dbName, tableName, deleteData);
    }
  }

  public static void truncateTable(Iface hms, String dbName, String tableName,
      List<String> partNames, boolean deleteData) throws TException {
    // Hive 3.1.3 always deletes the data of a managed table.
    if (!deleteData) throw notBeforeHive4("Truncating a table and keeping its data");
    // A null truncates every partition, an empty list none of them.
    hms.truncate_table(dbName, tableName, partNames);
  }

  public static void alterTable(Iface hms, String dbName, String tableName, Table table,
      EnvironmentContext envContext) throws TException {
    hms.alter_table_with_environment_context(dbName, tableName, table,
        contextOf(envContext));
  }

  public static void alterPartitions(Iface hms, String dbName, String tableName,
      List<Partition> partitions, EnvironmentContext envContext) throws TException {
    hms.alter_partitions_with_environment_context(dbName, tableName, partitions,
        contextOf(envContext));
  }

  public static boolean dropPartition(Iface hms, String dbName, String tableName,
      List<String> partVals, boolean deleteData, EnvironmentContext envContext)
      throws TException {
    if (envContext == null) {
      return hms.drop_partition(dbName, tableName, partVals, deleteData);
    }
    return hms.drop_partition_with_environment_context(dbName, tableName, partVals,
        deleteData, envContext);
  }

  public static boolean dropPartitionByName(Iface hms, String dbName, String tableName,
      String partName, boolean deleteData, EnvironmentContext envContext)
      throws TException {
    if (envContext == null) {
      return hms.drop_partition_by_name(dbName, tableName, partName, deleteData);
    }
    return hms.drop_partition_by_name_with_environment_context(dbName, tableName,
        partName, deleteData, envContext);
  }

  public static Partition getPartition(Iface hms, String dbName, String tableName,
      List<String> partVals) throws TException {
    return hms.get_partition(dbName, tableName, partVals);
  }

  public static List<Partition> getPartitions(Iface hms, String dbName, String tableName,
      short maxParts) throws TException {
    return hms.get_partitions(dbName, tableName, maxParts);
  }

  public static List<Partition> getPartitionsByNames(Iface hms, String dbName,
      String tableName, List<String> names) throws TException {
    return hms.get_partitions_by_names(dbName, tableName, names);
  }

  public static List<String> fetchPartitionNames(Iface hms, String dbName,
      String tableName, short maxParts) throws TException {
    return hms.get_partition_names(dbName, tableName, maxParts);
  }

  /** The disjunction of the results of the statistics of the request. */
  public static boolean updateTableColumnStatistics(Iface hms,
      List<ColumnStatistics> stats) throws TException {
    boolean result = false;
    for (ColumnStatistics columnStatistics : stats) {
      result |= hms.update_table_column_statistics(columnStatistics);
    }
    return result;
  }

  public static boolean deleteColumnStatistics(Iface hms, String dbName,
      DeleteColumnStatisticsRequest req) throws TException {
    // A null column name deletes the statistics of every column.
    List<String> columns = req.getCol_namesSize() > 0 ? req.getCol_names()
        : Collections.singletonList(null);
    String engine = req.isSetEngine() ? req.getEngine() : null;
    boolean result = false;
    if (req.isSetTableLevel() && req.isTableLevel()) {
      for (String column : columns) {
        result |= hms.delete_table_column_statistics(dbName, req.getTbl_name(), column,
            engine);
      }
    } else {
      for (String partName : req.getPart_names()) {
        for (String column : columns) {
          result |= hms.delete_partition_column_statistics(dbName, req.getTbl_name(),
              partName, column, engine);
        }
      }
    }
    return result;
  }

  public static GetOpenTxnsResponse getOpenTxns(Iface hms) throws TException {
    return hms.get_open_txns();
  }

  public static GetValidWriteIdsResponse getValidWriteIds(Iface hms,
      GetValidWriteIdsRequest req) throws TException {
    if (!req.isSetValidTxnList()) {
      ValidTxnList openTxns =
          TxnCommonUtils.createValidReadTxnList(hms.get_open_txns(), -1L);
      req.setValidTxnList(openTxns.writeToString());
    }
    return hms.get_valid_write_ids(req);
  }

  /**
   * The error for what a metastore before Hive 4 cannot do. It is a TException, so its
   * text reaches the client of catalogd.
   */
  static InvalidOperationException notBeforeHive4(String what) {
    return new InvalidOperationException(
        what + ": not available, the Hive Metastore predates Hive 4");
  }

  private static EnvironmentContext contextOf(EnvironmentContext ctx) {
    return ctx != null ? ctx : new EnvironmentContext();
  }

  private static <T> List<T> orEmpty(List<T> elements) {
    return elements != null ? elements : Collections.emptyList();
  }
}
