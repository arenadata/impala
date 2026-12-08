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

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.StatementBase;
import org.apache.impala.authorization.Privilege;
import org.apache.impala.catalog.FeDb;
import org.apache.impala.common.AnalysisException;

/**
 * Registers the same database privilege as {@code SHOW FUNCTIONS}. The privilege
 * is recorded before a missing database is reported, so authorization wins.
 */
public final class ShowDbAccessStmt extends StatementBase {
  private final String database_;
  private String resolved_;

  public ShowDbAccessStmt(String database) {
    database_ = database;
  }

  /** Catalog name after a successful {@link #analyze}. */
  String resolvedName() {
    return resolved_;
  }

  @Override
  public void analyze(Analyzer analyzer) throws AnalysisException {
    super.analyze(analyzer);
    FeDb db = analyzer.getDb(database_, Privilege.ANY);
    resolved_ = db.getName();
  }
}
