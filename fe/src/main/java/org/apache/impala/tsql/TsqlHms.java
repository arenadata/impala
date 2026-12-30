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
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.function.Predicate;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.ListStoredProcedureRequest;
import org.apache.hadoop.hive.metastore.api.NoSuchObjectException;
import org.apache.hadoop.hive.metastore.api.StoredProcedure;
import org.apache.hadoop.hive.metastore.api.StoredProcedureRequest;
import org.apache.impala.catalog.MetaStoreClientPool;
import org.apache.impala.catalog.MetaStoreClientPool.MetaStoreClient;
import org.apache.thrift.TException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads and writes procedure source through the coordinator HMS pool.
 * Hive 4 {@code create_stored_procedure} is create-or-update. The stored text is
 * the client batch, which starts with {@code TSQL} or {@code LPSQL}.
 * Calls go through {@link IMetaStoreClient}, which is the retrying proxy.
 */
public final class TsqlHms implements TsqlProcedureStore {
  private static final Logger LOG = LoggerFactory.getLogger(TsqlHms.class);
  private static final String CATALOG = "hive";

  private final MetaStoreClientPool pool;

  public TsqlHms(MetaStoreClientPool pool) {
    this.pool = pool;
  }

  @Override
  public void upsert(String database, String name, String owner, String source) {
    if (pool == null) return;
    StoredProcedure proc = new StoredProcedure();
    proc.setCatName(CATALOG);
    proc.setDbName(database);
    proc.setName(name.toLowerCase(Locale.ROOT));
    proc.setOwnerName(owner == null ? "" : owner);
    proc.setSource(source == null ? "" : source);
    try (MetaStoreClient client = pool.getClient()) {
      client.getHiveClient().createStoredProcedure(proc);
    } catch (NoSuchObjectException e) {
      throw new TsqlParser.ParseException(
          "Database '" + database + "' does not exist");
    } catch (TException e) {
      throw failure("Could not store procedure " + name, e);
    }
  }

  @Override
  public List<String> list(String database) {
    List<String> names = new ArrayList<String>();
    for (Entry entry : describe(database)) names.add(entry.name);
    return names;
  }

  @Override
  public List<Entry> describe(String database, Predicate<String> nameFilter) {
    if (pool == null || database == null) return Collections.emptyList();
    ListStoredProcedureRequest request = new ListStoredProcedureRequest(CATALOG);
    request.setDbName(database);
    try (MetaStoreClient client = pool.getClient()) {
      IMetaStoreClient hive = client.getHiveClient();
      List<String> names = hive.getAllStoredProcedures(request);
      List<Entry> out = new ArrayList<Entry>();
      if (names == null) return out;
      for (String name : names) {
        if (name == null) continue;
        String listed = name.toLowerCase(Locale.ROOT);
        if (nameFilter != null && !nameFilter.test(listed)) continue;
        StoredProcedure proc;
        try {
          proc = hive.getStoredProcedure(
              new StoredProcedureRequest(CATALOG, database, listed));
        } catch (NoSuchObjectException gone) {
          continue;
        }
        if (proc == null) continue;
        String dialect = dialectOf(proc.getSource());
        if (dialect.isEmpty()) continue;
        String owner = proc.getOwnerName() == null ? "" : proc.getOwnerName();
        out.add(new Entry(listed, dialect, owner));
      }
      Collections.sort(out, new Comparator<Entry>() {
        @Override
        public int compare(Entry left, Entry right) {
          return left.name.compareTo(right.name);
        }
      });
      return out;
    } catch (TException e) {
      throw failure("Could not list procedures in " + database, e);
    }
  }

  @Override
  public Procedure getProcedure(String database, String name) {
    StoredProcedure proc = fetch(database, name);
    if (proc == null) return null;
    String owner = proc.getOwnerName() == null ? "" : proc.getOwnerName();
    return new Procedure(owner, proc.getSource());
  }

  @Override
  public String getSource(String database, String name) {
    Procedure proc = getProcedure(database, name);
    return proc == null ? null : proc.source;
  }

  @Override
  public String getOwner(String database, String name) {
    Procedure proc = getProcedure(database, name);
    return proc == null ? null : proc.owner;
  }

  private StoredProcedure fetch(String database, String name) {
    if (pool == null) return null;
    StoredProcedureRequest request =
        new StoredProcedureRequest(CATALOG, database, name.toLowerCase(Locale.ROOT));
    try (MetaStoreClient client = pool.getClient()) {
      return client.getHiveClient().getStoredProcedure(request);
    } catch (NoSuchObjectException e) {
      return null;
    } catch (TException e) {
      throw failure("Could not read procedure " + name, e);
    }
  }

  @Override
  public void drop(String database, String name) {
    if (pool == null) return;
    StoredProcedureRequest request =
        new StoredProcedureRequest(CATALOG, database, name.toLowerCase(Locale.ROOT));
    try (MetaStoreClient client = pool.getClient()) {
      client.getHiveClient().dropStoredProcedure(request);
    } catch (NoSuchObjectException e) {
      return;
    } catch (TException e) {
      throw failure("Could not drop procedure " + name, e);
    }
  }

  static String dialectOf(String source) {
    if (DialectCheck.leadingIs(source, "LPSQL")) return "LPSQL";
    if (DialectCheck.leadingIs(source, "TSQL")) return "TSQL";
    return "";
  }

  private static TsqlStoreException failure(String message, TException cause) {
    LOG.error(message, cause);
    String detail = cause.getMessage();
    String text = detail == null || detail.isEmpty() ? message : message + ": " + detail;
    return new TsqlStoreException(text, cause);
  }
}
