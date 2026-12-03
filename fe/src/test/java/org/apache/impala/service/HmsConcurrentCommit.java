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

import java.lang.reflect.Method;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.impala.catalog.Catalog;

/**
 * Counts the table writes (alter_table*) that the HMS clients of 'catalog' make until
 * close() and can run a commit of another engine just before a write reaches HMS, that
 * is after the catalog read the table for it.
 */
final class HmsConcurrentCommit extends HmsClientProxy {
  private static final int EVERY_WRITE = -1;

  /** 1-based number of the write that the commit precedes, or EVERY_WRITE. */
  private final int commitBefore_;
  private final Runnable commit_;
  private final AtomicInteger writes_ = new AtomicInteger();

  private HmsConcurrentCommit(Catalog catalog, int commitBefore, Runnable commit) {
    super(catalog);
    commitBefore_ = commitBefore;
    commit_ = commit;
  }

  static HmsConcurrentCommit count(Catalog catalog) {
    return install(new HmsConcurrentCommit(catalog, 0, null));
  }

  /** Runs 'commit' before the write number 'write', counting from 1. */
  static HmsConcurrentCommit before(Catalog catalog, int write, Runnable commit) {
    return install(new HmsConcurrentCommit(catalog, write, commit));
  }

  static HmsConcurrentCommit beforeEach(Catalog catalog, Runnable commit) {
    return install(new HmsConcurrentCommit(catalog, EVERY_WRITE, commit));
  }

  private static HmsConcurrentCommit install(HmsConcurrentCommit res) {
    res.install();
    return res;
  }

  int writes() { return writes_.get(); }

  @Override
  protected Object intercept(IMetaStoreClient hive, Method method, Object[] args)
      throws Throwable {
    if (method.getName().startsWith("alter_table")) {
      int write = writes_.incrementAndGet();
      if (commit_ != null && (commitBefore_ == EVERY_WRITE || commitBefore_ == write)) {
        commit_.run();
      }
    }
    return delegate(hive, method, args);
  }
}
