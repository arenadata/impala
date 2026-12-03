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

import com.google.common.annotations.VisibleForTesting;
import java.lang.reflect.Constructor;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.common.ValidTxnList;
import org.apache.hadoop.hive.common.ValidWriteIdList;
import org.apache.hadoop.hive.metastore.DefaultMetaStoreFilterHookImpl;
import org.apache.hadoop.hive.metastore.MetaStoreFilterHook;
import org.apache.hadoop.hive.metastore.PartitionDropOptions;
import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.CompactionInfoStruct;
import org.apache.hadoop.hive.metastore.api.CreateTableRequest;
import org.apache.hadoop.hive.metastore.api.DataConnector;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.DeleteColumnStatisticsRequest;
import org.apache.hadoop.hive.metastore.api.DropDatabaseRequest;
import org.apache.hadoop.hive.metastore.api.EnvironmentContext;
import org.apache.hadoop.hive.metastore.api.GetAllWriteEventInfoRequest;
import org.apache.hadoop.hive.metastore.api.GetLatestCommittedCompactionInfoRequest;
import org.apache.hadoop.hive.metastore.api.GetLatestCommittedCompactionInfoResponse;
import org.apache.hadoop.hive.metastore.api.GetOpenTxnsRequest;
import org.apache.hadoop.hive.metastore.api.GetPartitionsByNamesRequest;
import org.apache.hadoop.hive.metastore.api.GetPartitionsByNamesResult;
import org.apache.hadoop.hive.metastore.api.GetValidWriteIdsRequest;
import org.apache.hadoop.hive.metastore.api.MetaException;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PartitionsRequest;
import org.apache.hadoop.hive.metastore.api.PartitionsResponse;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore.Iface;
import org.apache.hadoop.hive.metastore.api.TxnType;
import org.apache.hadoop.hive.metastore.api.WriteEventInfo;
import org.apache.hadoop.hive.metastore.api.WriteNotificationLogRequest;
import org.apache.hadoop.hive.metastore.client.ThriftHiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.client.utils.HiveMetaStoreClientUtils;
import org.apache.hadoop.hive.metastore.conf.MetastoreConf;
import org.apache.hadoop.hive.metastore.txn.TxnCommonUtils;
import org.apache.hadoop.hive.metastore.utils.FilterUtils;
import org.apache.hadoop.hive.metastore.utils.MetaStoreUtils;
import org.apache.thrift.TApplicationException;
import org.apache.thrift.TException;
import org.apache.thrift.transport.TTransportException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Metastore client for a Hive 4 metastore and for one older than Hive 4. When it
 * connects it asks the metastore for get_open_txns_req, a method of Hive 4. A metastore
 * that answers UNKNOWN_METHOD predates Hive 4 and is served through
 * {@link LegacyHmsCalls}; a Hive 4 metastore is served as before.
 */
public class ImpalaThriftHiveMetaStoreClient extends ThriftHiveMetaStoreClient {
  private static final Logger LOG =
      LoggerFactory.getLogger(ImpalaThriftHiveMetaStoreClient.class);

  private static final AtomicBoolean ANNOUNCED_LEGACY = new AtomicBoolean();
  private static final AtomicBoolean WARNED_ABOUT_COMPACTIONS = new AtomicBoolean();
  private static final AtomicBoolean WARNED_ABOUT_DATA_SOURCES = new AtomicBoolean();
  private static final AtomicBoolean WARNED_ABOUT_WRITE_EVENTS = new AtomicBoolean();

  // The hook the client of Hive 4 applies to what it reads.
  private final MetaStoreFilterHook filterHook_;
  private final boolean filterEnabled_;

  private volatile boolean legacy_;

  public ImpalaThriftHiveMetaStoreClient(Configuration conf, boolean allowEmbedded)
      throws MetaException {
    super(conf, allowEmbedded);
    filterEnabled_ = MetastoreConf.getBoolVar(conf,
        MetastoreConf.ConfVars.METASTORE_CLIENT_FILTER_ENABLED);
    try {
      filterHook_ = loadFilterHook(conf);
      detectLegacy();
    } catch (MetaException e) {
      throw connectionClosed(e);
    }
  }

  private static MetaStoreFilterHook loadFilterHook(Configuration conf)
      throws MetaException {
    Class<? extends MetaStoreFilterHook> hookClass = MetastoreConf.getClass(conf,
        MetastoreConf.ConfVars.FILTER_HOOK, DefaultMetaStoreFilterHookImpl.class,
        MetaStoreFilterHook.class);
    try {
      Constructor<? extends MetaStoreFilterHook> constructor =
          hookClass.getConstructor(Configuration.class);
      return constructor.newInstance(conf);
    } catch (ReflectiveOperationException e) {
      throw new MetaException("Cannot create the metastore filter hook "
          + hookClass.getName() + ": " + e.getMessage());
    }
  }

  /** True when the metastore predates Hive 4. */
  public boolean isLegacyMetastore() {
    return legacy_;
  }

  @Override
  public void reconnect() throws MetaException {
    try {
      super.reconnect();
      detectLegacy();
    } catch (MetaException e) {
      throw connectionClosed(e);
    }
  }

  /** Closes the connection of a client that failed to be created or reconnected. */
  private MetaException connectionClosed(MetaException failure) {
    close();
    return failure;
  }

  @VisibleForTesting
  void detectLegacy() throws MetaException {
    if (HmsLegacyMode.getMode() == HmsLegacyMode.Mode.ON) {
      setLegacy(true);
      return;
    }
    // The embedded metastore is the Hive of these jars, and with the fallback switched
    // off nobody asks.
    if (isLocalMetaStore() || HmsLegacyMode.getMode() == HmsLegacyMode.Mode.OFF) {
      legacy_ = false;
      return;
    }
    boolean legacy;
    try {
      getClient().get_open_txns_req(new GetOpenTxnsRequest());
      legacy = false;
    } catch (TTransportException e) {
      // The metastore did not answer: like a client that cannot connect, this one is
      // created again by the pool.
      MetaException failure = new MetaException("Cannot tell the version of the Hive "
          + "Metastore, it did not answer: " + e.getMessage());
      failure.initCause(e);
      throw failure;
    } catch (TException e) {
      if (!isUnknownMethod(e)) {
        // An error of the metastore says nothing about its version: the client goes
        // with what the process found out, the calls of Hive 3 reach Hive 4 too.
        LOG.warn("Cannot tell the version of the Hive Metastore: it failed the probe", e);
        legacy = HmsLegacyMode.isLegacy();
      } else {
        once(ANNOUNCED_LEGACY, LOG::info, "The Hive Metastore has no get_open_txns_req "
            + "and predates Hive 4, its calls go through the thrift methods of Hive 3");
        legacy = true;
      }
    }
    setLegacy(legacy);
  }

  private void setLegacy(boolean legacy) {
    legacy_ = legacy;
    // The mark of the process follows the client that asked the metastore last: once
    // the metastore is upgraded, the clients find it out as they reconnect.
    if (legacy) {
      HmsLegacyMode.markLegacy();
    } else {
      HmsLegacyMode.clearLegacy();
    }
  }

  private static boolean isUnknownMethod(TException e) {
    if (!(e instanceof TApplicationException)) return false;
    int type = ((TApplicationException) e).getType();
    return type == TApplicationException.UNKNOWN_METHOD
        || type == TApplicationException.WRONG_METHOD_NAME;
  }

  private Iface raw() {
    return getClient();
  }

  /**
   * The name of a database for a metastore before Hive 4, which knows the catalog of a
   * database only from the name: a plain name is a database of the default catalog.
   */
  private String inCatalog(String catName, String dbName) {
    if (catName == null || catName.isEmpty()
        || catName.equalsIgnoreCase(MetaStoreUtils.getDefaultCatalog(conf))) {
      return dbName;
    }
    return MetaStoreUtils.CATALOG_DB_THRIFT_NAME_MARKER + catName
        + MetaStoreUtils.CATALOG_DB_SEPARATOR + dbName;
  }

  private static short maxParts(PartitionsRequest req) {
    return req.isSetMaxParts() ? req.getMaxParts() : (short) -1;
  }

  @Override
  public void createDatabase(Database db) throws TException {
    if (!legacy_) {
      super.createDatabase(db);
      return;
    }
    LegacyHmsCalls.createDatabase(raw(), db);
  }

  @Override
  public Database getDatabase(String catalogName, String databaseName)
      throws TException {
    if (!legacy_) return super.getDatabase(catalogName, databaseName);
    return FilterUtils.filterDbIfEnabled(filterEnabled_, filterHook_,
        LegacyHmsCalls.getDatabase(raw(), inCatalog(catalogName, databaseName)));
  }

  @Override
  public void alterDatabase(String catName, String dbName, Database newDb)
      throws TException {
    if (!legacy_) {
      super.alterDatabase(catName, dbName, newDb);
      return;
    }
    LegacyHmsCalls.alterDatabase(raw(), inCatalog(catName, dbName), newDb);
  }

  @Override
  public void dropDatabase(DropDatabaseRequest req) throws TException {
    if (!legacy_) {
      super.dropDatabase(req);
      return;
    }
    // Like the client of Hive 3: its metastore fails on the drop of a database that
    // is not there, the database is asked for first.
    try {
      getDatabase(req.getCatalogName(), req.getName());
    } catch (NoSuchObjectException e) {
      if (!req.isIgnoreUnknownDb()) throw e;
      return;
    }
    try {
      LegacyHmsCalls.dropDatabase(raw(), inCatalog(req.getCatalogName(), req.getName()),
          req.isDeleteData(), req.isCascade());
    } catch (NoSuchObjectException e) {
      if (!req.isIgnoreUnknownDb()) throw e;
    }
  }

  @Override
  public void createTable(CreateTableRequest request) throws TException {
    if (!legacy_) {
      super.createTable(request);
      return;
    }
    LegacyHmsCalls.createTable(raw(), request);
  }

  @Override
  public void dropTable(String catName, String dbname, String name, boolean deleteData,
      boolean ignoreUnknownTab, EnvironmentContext envContext) throws TException {
    if (!legacy_) {
      super.dropTable(catName, dbname, name, deleteData, ignoreUnknownTab, envContext);
      return;
    }
    try {
      LegacyHmsCalls.dropTable(raw(), inCatalog(catName, dbname), name, deleteData,
          envContext);
    } catch (NoSuchObjectException e) {
      if (!ignoreUnknownTab) throw e;
    }
  }

  @Override
  public void truncateTable(String catName, String dbName, String tableName, String ref,
      List<String> partNames, String validWriteIds, long writeId, boolean deleteData,
      EnvironmentContext context) throws TException {
    if (!legacy_) {
      super.truncateTable(catName, dbName, tableName, ref, partNames, validWriteIds,
          writeId, deleteData, context);
      return;
    }
    LegacyHmsCalls.truncateTable(raw(), inCatalog(catName, dbName), tableName, partNames,
        deleteData);
  }

  @Override
  public void alter_table(String catName, String dbName, String tbl_name, Table new_tbl,
      EnvironmentContext envContext, String validWriteIds) throws TException {
    if (!legacy_) {
      super.alter_table(catName, dbName, tbl_name, new_tbl, envContext, validWriteIds);
      return;
    }
    LegacyHmsCalls.alterTable(raw(), inCatalog(catName, dbName), tbl_name, new_tbl,
        envContext);
  }

  @Override
  public void alter_partition(String catName, String dbName, String tblName,
      Partition newPart, EnvironmentContext environmentContext, String writeIdList)
      throws TException {
    if (!legacy_) {
      super.alter_partition(catName, dbName, tblName, newPart, environmentContext,
          writeIdList);
      return;
    }
    LegacyHmsCalls.alterPartitions(raw(), inCatalog(catName, dbName), tblName,
        Collections.singletonList(newPart), environmentContext);
  }

  @Override
  public void alter_partitions(String catName, String dbName, String tblName,
      List<Partition> newParts, EnvironmentContext environmentContext,
      String writeIdList, long writeId) throws TException {
    if (!legacy_) {
      super.alter_partitions(catName, dbName, tblName, newParts, environmentContext,
          writeIdList, writeId);
      return;
    }
    LegacyHmsCalls.alterPartitions(raw(), inCatalog(catName, dbName), tblName, newParts,
        environmentContext);
  }

  @Override
  public boolean dropPartition(String catName, String db_name, String tbl_name,
      String name, boolean deleteData) throws TException {
    if (!legacy_) {
      return super.dropPartition(catName, db_name, tbl_name, name, deleteData);
    }
    return LegacyHmsCalls.dropPartitionByName(raw(), inCatalog(catName, db_name),
        tbl_name, name, deleteData, null);
  }

  @Override
  public boolean dropPartition(String db_name, String tbl_name, List<String> part_vals,
      EnvironmentContext env_context) throws TException {
    if (!legacy_) {
      return super.dropPartition(db_name, tbl_name, part_vals, env_context);
    }
    return LegacyHmsCalls.dropPartition(raw(), db_name, tbl_name, part_vals, true,
        env_context);
  }

  @Override
  public boolean dropPartition(String dbName, String tableName, String partName,
      boolean dropData, EnvironmentContext ec) throws TException {
    if (!legacy_) {
      return super.dropPartition(dbName, tableName, partName, dropData, ec);
    }
    return LegacyHmsCalls.dropPartitionByName(raw(), dbName, tableName, partName,
        dropData, ec);
  }

  @Override
  public boolean dropPartition(String dbName, String tableName, List<String> partVals)
      throws TException {
    if (!legacy_) return super.dropPartition(dbName, tableName, partVals);
    return LegacyHmsCalls.dropPartition(raw(), dbName, tableName, partVals, true, null);
  }

  @Override
  public boolean dropPartition(String catName, String db_name, String tbl_name,
      List<String> part_vals, PartitionDropOptions options) throws TException {
    if (!legacy_) {
      return super.dropPartition(catName, db_name, tbl_name, part_vals, options);
    }
    PartitionDropOptions opts =
        options != null ? options : PartitionDropOptions.instance();
    return LegacyHmsCalls.dropPartition(raw(), inCatalog(catName, db_name), tbl_name,
        part_vals, opts.deleteData, opts.purgeData ? purgeContext() : null);
  }

  private static EnvironmentContext purgeContext() {
    return new EnvironmentContext(Collections.singletonMap("ifPurge", "TRUE"));
  }

  @Override
  public Partition getPartition(String catName, String dbName, String tblName,
      List<String> partVals) throws TException {
    if (!legacy_) return super.getPartition(catName, dbName, tblName, partVals);
    return FilterUtils.filterPartitionIfEnabled(filterEnabled_, filterHook_,
        LegacyHmsCalls.getPartition(raw(), inCatalog(catName, dbName), tblName,
            partVals));
  }

  @Override
  public PartitionsResponse getPartitionsRequest(PartitionsRequest req)
      throws TException {
    if (!legacy_) return super.getPartitionsRequest(req);
    return new PartitionsResponse(FilterUtils.filterPartitionsIfEnabled(filterEnabled_,
        filterHook_, LegacyHmsCalls.getPartitions(raw(),
            inCatalog(req.getCatName(), req.getDbName()), req.getTblName(),
            maxParts(req))));
  }

  @Override
  public GetPartitionsByNamesResult getPartitionsByNames(
      GetPartitionsByNamesRequest req) throws TException {
    if (!legacy_) return super.getPartitionsByNames(req);
    return new GetPartitionsByNamesResult(FilterUtils.filterPartitionsIfEnabled(
        filterEnabled_, filterHook_, LegacyHmsCalls.getPartitionsByNames(raw(),
            req.getDb_name(), req.getTbl_name(), req.getNames())));
  }

  @Override
  public List<String> listPartitionNames(String catName, String dbName, String tableName,
      int maxParts) throws TException {
    if (!legacy_) return super.listPartitionNames(catName, dbName, tableName, maxParts);
    return FilterUtils.filterPartitionNamesIfEnabled(filterEnabled_, filterHook_,
        catName, dbName, tableName, LegacyHmsCalls.fetchPartitionNames(raw(),
            inCatalog(catName, dbName), tableName,
            HiveMetaStoreClientUtils.shrinkMaxtoShort(maxParts)));
  }

  @Override
  public boolean updateTableColumnStatistics(ColumnStatistics statsObj)
      throws TException {
    if (!legacy_) return super.updateTableColumnStatistics(statsObj);
    return LegacyHmsCalls.updateTableColumnStatistics(raw(),
        Collections.singletonList(statsObj));
  }

  @Override
  public boolean deleteColumnStatistics(DeleteColumnStatisticsRequest req)
      throws TException {
    if (!legacy_) return super.deleteColumnStatistics(req);
    return LegacyHmsCalls.deleteColumnStatistics(raw(),
        inCatalog(req.getCat_name(), req.getDb_name()), req);
  }

  @Override
  public ValidTxnList getValidTxns(long currentTxn, List<TxnType> excludeTxnTypes)
      throws TException {
    if (!legacy_) return super.getValidTxns(currentTxn, excludeTxnTypes);
    return TxnCommonUtils.createValidReadTxnList(LegacyHmsCalls.getOpenTxns(raw()),
        currentTxn);
  }

  @Override
  public ValidWriteIdList getValidWriteIds(String fullTableName) throws TException {
    if (!legacy_) return super.getValidWriteIds(fullTableName);
    return validWriteIdsOf(Collections.singletonList(fullTableName));
  }

  @Override
  public ValidWriteIdList getValidWriteIds(String fullTableName, Long writeId)
      throws TException {
    if (!legacy_) return super.getValidWriteIds(fullTableName, writeId);
    // The metastore does not know the write id: it would answer with the list of now
    // instead of the list of the transaction of the write id.
    if (writeId != null) {
      throw LegacyHmsCalls.notBeforeHive4("The write ids of a write id");
    }
    return validWriteIdsOf(Collections.singletonList(fullTableName));
  }

  private ValidWriteIdList validWriteIdsOf(List<String> tables) throws TException {
    return TxnCommonUtils.createValidReaderWriteIdList(
        LegacyHmsCalls.getValidWriteIds(raw(), new GetValidWriteIdsRequest(tables))
            .getTblValidWriteIds().get(0));
  }

  @Override
  public List<String> getAllDataConnectorNames() throws TException {
    if (!legacy_) return super.getAllDataConnectorNames();
    warnOnce(WARNED_ABOUT_DATA_SOURCES,
        "Hive data connectors need a Hive 4 metastore, there are no data sources");
    return Collections.emptyList();
  }

  @Override
  public DataConnector getDataConnector(String name) throws TException {
    if (!legacy_) return super.getDataConnector(name);
    throw LegacyHmsCalls.notBeforeHive4("Hive data connectors");
  }

  @Override
  public void createDataConnector(DataConnector connector) throws TException {
    if (!legacy_) {
      super.createDataConnector(connector);
      return;
    }
    throw LegacyHmsCalls.notBeforeHive4("Hive data connectors");
  }

  @Override
  public void dropDataConnector(String name, boolean ifNotExists, boolean checkReferences)
      throws TException {
    if (!legacy_) {
      super.dropDataConnector(name, ifNotExists, checkReferences);
      return;
    }
    throw LegacyHmsCalls.notBeforeHive4("Hive data connectors");
  }

  @Override
  public GetLatestCommittedCompactionInfoResponse getLatestCommittedCompactionInfo(
      GetLatestCommittedCompactionInfoRequest request) throws TException {
    if (!legacy_) return super.getLatestCommittedCompactionInfo(request);
    // Nothing can ask for the compactions: a compacted partition keeps its cached
    // files until the table is refreshed.
    warnOnce(WARNED_ABOUT_COMPACTIONS, "The metastore has no committed compactions "
        + "before Hive 4: file metadata of a compacted partition is not refreshed, "
        + "run REFRESH on the table after a compaction");
    GetLatestCommittedCompactionInfoResponse response =
        new GetLatestCommittedCompactionInfoResponse();
    response.setCompactions(Collections.emptyList());
    return response;
  }

  @Override
  public List<WriteEventInfo> getAllWriteEventInfo(GetAllWriteEventInfoRequest request)
      throws TException {
    if (!legacy_) return super.getAllWriteEventInfo(request);
    // Without a write event log there are no write events.
    warnOnce(WARNED_ABOUT_WRITE_EVENTS, "The metastore has no write event log before "
        + "Hive 4: commit events of transactional tables carry no write events and "
        + "insert events of transactional tables are not written to it");
    return Collections.emptyList();
  }

  @Override
  public void markCompacted(CompactionInfoStruct cr) throws TException {
    if (!legacy_) {
      super.markCompacted(cr);
      return;
    }
    throw LegacyHmsCalls.notBeforeHive4("Compactions started through the metastore");
  }

  @Override
  public void addWriteNotificationLog(WriteNotificationLogRequest rqst)
      throws TException {
    if (!legacy_) {
      super.addWriteNotificationLog(rqst);
      return;
    }
    // The metastore has no write event log before Hive 4.
    warnOnce(WARNED_ABOUT_WRITE_EVENTS, "The metastore has no write event log before "
        + "Hive 4: insert events of transactional tables are not written to it");
  }

  private static void warnOnce(AtomicBoolean warned, String message) {
    once(warned, LOG::warn, message);
  }

  private static void once(AtomicBoolean logged, Consumer<String> log, String message) {
    if (logged.compareAndSet(false, true)) log.accept(message);
  }
}
