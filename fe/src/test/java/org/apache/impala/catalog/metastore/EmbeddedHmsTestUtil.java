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

import com.google.common.collect.Lists;
import com.google.common.primitives.Longs;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import org.apache.hadoop.fs.FileUtil;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.api.ColumnStatistics;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsData;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsDesc;
import org.apache.hadoop.hive.metastore.api.ColumnStatisticsObj;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.GetOpenTxnsResponse;
import org.apache.hadoop.hive.metastore.api.LongColumnStatsData;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.PrincipalType;
import org.apache.hadoop.hive.metastore.api.SQLForeignKey;
import org.apache.hadoop.hive.metastore.api.SQLPrimaryKey;
import org.apache.hadoop.hive.metastore.api.SerDeInfo;
import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.apache.hadoop.hive.metastore.api.hive_metastoreConstants;
import org.apache.hadoop.hive.metastore.client.ThriftHiveMetaStoreClient;

/**
 * An embedded Hive metastore backed by Derby, and builders for the metadata objects
 * used by the metastore client tests.
 */
public final class EmbeddedHmsTestUtil {
  private EmbeddedHmsTestUtil() {}

  public static final class EmbeddedHms implements AutoCloseable {
    public final Path root;
    public final HiveConf conf;
    public final ThriftHiveMetastore.Iface hms;
    private final ThriftHiveMetaStoreClient client_;

    private EmbeddedHms(Path root, HiveConf conf, ThriftHiveMetaStoreClient client) {
      this.root = root;
      this.conf = conf;
      client_ = client;
      hms = client.getClient();
    }

    @Override
    public void close() {
      // The metastore keeps its database open until its client is closed.
      client_.close();
      deleteRoot(root);
    }
  }

  public static EmbeddedHms start() throws Exception {
    Path root = Files.createTempDirectory("impala-embedded-hms");
    try {
      HiveConf conf = embeddedConf(root.resolve("metastore_db"));
      ThriftHiveMetaStoreClient client = new ThriftHiveMetaStoreClient(conf, true);
      return new EmbeddedHms(root, conf, client);
    } catch (Exception | Error e) {
      deleteRoot(root);
      throw e;
    }
  }

  /** Closes them all, also when one of them fails; the first failure is thrown. */
  public static void closeAll(AutoCloseable... resources) throws Exception {
    Exception failure = null;
    for (AutoCloseable resource : resources) {
      if (resource == null) continue;
      try {
        resource.close();
      } catch (Exception e) {
        if (failure == null) failure = e;
        else failure.addSuppressed(e);
      }
    }
    if (failure != null) throw failure;
  }

  // The metastore keeps writing to its database after the last call: delete
  // quietly and give it a moment.
  private static void deleteRoot(Path root) {
    for (int attempt = 0; attempt < 5 && !FileUtil.fullyDelete(root.toFile());
        attempt++) {
      try {
        Thread.sleep(200);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        break;
      }
    }
  }

  /**
   * The configuration of an embedded metastore. derbyDir is the directory of its
   * database, it must not exist yet; the warehouse is created next to it.
   */
  public static HiveConf embeddedConf(Path derbyDir) {
    HiveConf conf = new HiveConf(EmbeddedHmsTestUtil.class);
    conf.set("hive.metastore.uris", "");
    conf.set(HiveConf.ConfVars.METASTORE_CONNECTION_DRIVER.varname,
        "org.apache.derby.jdbc.EmbeddedDriver");
    conf.setBoolean(HiveConf.ConfVars.METASTORE_SCHEMA_VERIFICATION.varname, false);
    conf.setBoolean(HiveConf.ConfVars.METASTORE_AUTO_CREATE_ALL.varname, true);
    conf.set("javax.jdo.option.ConnectionURL",
        "jdbc:derby:;databaseName=" + derbyDir + ";create=true");
    // The real expression proxy lives in hive-exec, which is not on the test classpath.
    conf.set(HiveConf.ConfVars.METASTORE_EXPRESSION_PROXY_CLASS.varname,
        "org.apache.hadoop.hive.metastore.DefaultPartitionExpressionProxy");
    conf.set("metastore.task.threads.always",
        "org.apache.hadoop.hive.metastore.events.EventCleanerTask");
    conf.set(HiveConf.ConfVars.METASTORE_TRANSACTIONAL_EVENT_LISTENERS.varname, "");
    conf.set("hive.metastore.warehouse.dir",
        "file://" + derbyDir.getParent().resolve("warehouse"));
    return conf;
  }

  /**
   * The configuration of a client of a metastore endpoint, with everything else as for
   * the embedded metastore.
   */
  public static HiveConf remoteConf(HiveConf embeddedConf, String uri) {
    HiveConf conf = new HiveConf(embeddedConf, EmbeddedHmsTestUtil.class);
    conf.set(HiveConf.ConfVars.METASTOREURIS.varname, uri);
    return conf;
  }

  /**
   * The metastore with its get_open_txns_req answered like a Hive 4 one does. The
   * embedded metastore has no transaction store and fails the probe.
   */
  public static ThriftHiveMetastore.Iface answeringTheProbe(
      ThriftHiveMetastore.Iface hms) {
    return (ThriftHiveMetastore.Iface) Proxy.newProxyInstance(
        ThriftHiveMetastore.Iface.class.getClassLoader(),
        new Class<?>[] {ThriftHiveMetastore.Iface.class},
        (proxy, method, args) -> {
          if (method.getName().equals("get_open_txns_req")) {
            return openTxns(0);
          }
          try {
            return method.invoke(hms, args);
          } catch (InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }

  public static Database newDatabase(String name) {
    Database db = new Database(name, "test database", null, new HashMap<>());
    db.setOwnerName("impala-test");
    db.setOwnerType(PrincipalType.USER);
    return db;
  }

  public static Table newTable(String db, String name, boolean partitioned, boolean acid,
      boolean orc) {
    Table t = new Table();
    t.setCatName("hive");
    t.setDbName(db);
    t.setTableName(name);
    t.setOwner("impala-test");
    t.setOwnerType(PrincipalType.USER);
    t.setTableType("MANAGED_TABLE");
    List<FieldSchema> cols = new ArrayList<>();
    cols.add(new FieldSchema("id", "int", null));
    cols.add(new FieldSchema("name", "string", null));
    List<FieldSchema> partKeys = new ArrayList<>();
    if (partitioned) partKeys.add(new FieldSchema("p", "string", null));
    StorageDescriptor sd = new StorageDescriptor();
    sd.setCols(cols);
    if (orc) {
      sd.setInputFormat("org.apache.hadoop.hive.ql.io.orc.OrcInputFormat");
      sd.setOutputFormat("org.apache.hadoop.hive.ql.io.orc.OrcOutputFormat");
      sd.setSerdeInfo(new SerDeInfo(null, "org.apache.hadoop.hive.ql.io.orc.OrcSerde",
          new HashMap<>()));
    } else {
      sd.setInputFormat("org.apache.hadoop.mapred.TextInputFormat");
      sd.setOutputFormat("org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat");
      sd.setSerdeInfo(new SerDeInfo(null, "LazySimpleSerDe", new HashMap<>()));
    }
    t.setSd(sd);
    t.setPartitionKeys(partKeys);
    t.putToParameters(hive_metastoreConstants.DDL_TIME, "1");
    if (acid) t.putToParameters(hive_metastoreConstants.TABLE_IS_TRANSACTIONAL, "true");
    return t;
  }

  public static Partition newPartition(Table tbl, String value) {
    Partition p = new Partition();
    p.setCatName(tbl.getCatName());
    p.setDbName(tbl.getDbName());
    p.setTableName(tbl.getTableName());
    p.setValues(Lists.newArrayList(value));
    p.setSd(new StorageDescriptor(tbl.getSd()));
    p.getSd().setLocation(tbl.getSd().getLocation() + "/p=" + value);
    p.putToParameters(hive_metastoreConstants.DDL_TIME, "1");
    return p;
  }

  public static GetOpenTxnsResponse openTxns(long highWatermark, long... openTxns) {
    GetOpenTxnsResponse response = new GetOpenTxnsResponse();
    response.setTxn_high_water_mark(highWatermark);
    response.setOpen_txns(Longs.asList(openTxns));
    response.setAbortedBits(new byte[0]);
    return response;
  }

  public static ColumnStatistics newColStats(Table tbl, String partName) {
    ColumnStatisticsDesc desc =
        new ColumnStatisticsDesc(partName == null, tbl.getDbName(), tbl.getTableName());
    desc.setCatName(tbl.getCatName());
    if (partName != null) desc.setPartName(partName);
    LongColumnStatsData longStats = new LongColumnStatsData();
    longStats.setNumNulls(0);
    longStats.setNumDVs(50);
    ColumnStatisticsObj obj =
        new ColumnStatisticsObj("id", "int", new ColumnStatisticsData());
    obj.getStatsData().setLongStats(longStats);
    return new ColumnStatistics(desc, Lists.newArrayList(obj));
  }

  public static SQLForeignKey foreignKey(String db, String parentTbl, String childTbl,
      String col, String fkName, String pkName) {
    SQLForeignKey fk = new SQLForeignKey();
    fk.setCatName("hive");
    fk.setPktable_db(db);
    fk.setPktable_name(parentTbl);
    fk.setPkcolumn_name(col);
    fk.setFktable_db(db);
    fk.setFktable_name(childTbl);
    fk.setFkcolumn_name(col);
    fk.setKey_seq(1);
    fk.setUpdate_rule(1);
    fk.setDelete_rule(1);
    fk.setFk_name(fkName);
    fk.setPk_name(pkName);
    fk.setEnable_cstr(true);
    fk.setValidate_cstr(false);
    fk.setRely_cstr(true);
    return fk;
  }

  public static SQLPrimaryKey primaryKey(String db, String tbl, String col,
      String name) {
    SQLPrimaryKey pk = new SQLPrimaryKey();
    pk.setCatName("hive");
    pk.setTable_db(db);
    pk.setTable_name(tbl);
    pk.setColumn_name(col);
    pk.setKey_seq(1);
    pk.setPk_name(name);
    pk.setEnable_cstr(true);
    pk.setValidate_cstr(false);
    pk.setRely_cstr(true);
    return pk;
  }
}
