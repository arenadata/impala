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

package org.apache.impala.service;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.Set;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.impala.catalog.Catalog;
import org.apache.impala.catalog.MetaStoreClientPool;

/**
 * Passes every HMS call of the clients of 'catalog' through intercept() until close().
 * The clients come from a pool of their own whose Hive client is replaced through
 * reflection, since MetaStoreClient cannot be built outside its pool. Iceberg catalogs
 * have client pools of their own, so their commits bypass the interception.
 */
abstract class HmsClientProxy implements AutoCloseable {
  private final Catalog catalog_;
  private final MetaStoreClientPool original_;
  private final MetaStoreClientPool proxied_;
  // RetryingMetaStoreClient is a Proxy itself, so wrapped clients are tracked here.
  private final Set<MetaStoreClientPool.MetaStoreClient> wrapped_ =
      Collections.synchronizedSet(Collections.newSetFromMap(new IdentityHashMap<>()));

  protected HmsClientProxy(Catalog catalog) {
    catalog_ = catalog;
    original_ = catalog.getMetaStoreClientPool();
    proxied_ = new MetaStoreClientPool(0, 0) {
      @Override
      public MetaStoreClient getClient() {
        MetaStoreClient client = super.getClient();
        wrap(client);
        return client;
      }
    };
  }

  /** Called by the factories of subclasses once the instance is complete. */
  protected final void install() { catalog_.setMetaStoreClientPool(proxied_); }

  /** Handles the call 'method' that the catalog makes on the Hive client 'hive'. */
  protected abstract Object intercept(IMetaStoreClient hive, Method method,
      Object[] args) throws Throwable;

  protected static Object delegate(IMetaStoreClient hive, Method method, Object[] args)
      throws Throwable {
    try {
      return method.invoke(hive, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  @Override
  public void close() {
    catalog_.setMetaStoreClientPool(original_);
    proxied_.close();
  }

  private void wrap(MetaStoreClientPool.MetaStoreClient client) {
    if (!wrapped_.add(client)) return;
    try {
      Field field = MetaStoreClientPool.MetaStoreClient.class
          .getDeclaredField("hiveClient_");
      field.setAccessible(true);
      IMetaStoreClient hive = (IMetaStoreClient) field.get(client);
      field.set(client, Proxy.newProxyInstance(IMetaStoreClient.class.getClassLoader(),
          new Class<?>[] {IMetaStoreClient.class},
          (proxy, method, args) -> intercept(hive, method, args)));
    } catch (ReflectiveOperationException e) {
      throw new IllegalStateException(e);
    }
  }
}
