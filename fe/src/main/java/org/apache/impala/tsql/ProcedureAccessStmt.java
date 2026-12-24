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

import java.util.Locale;

import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.StatementBase;
import org.apache.impala.authorization.Privilege;
import org.apache.impala.common.AnalysisException;

/**
 * Registers one privilege on the Hive {@code udf} resource
 * {@code database=<db>, udf=<procedure>}. The procedure is not a catalog
 * function, so the name is the procedure name in lowercase with no signature.
 * The privilege is registered before a missing database is reported, so a
 * denial wins over "database not found". {@code IF EXISTS} still registers
 * the privilege, and a missing database does not fail analysis.
 */
public final class ProcedureAccessStmt extends StatementBase {
  private final String database_;
  private final String procedure_;
  private final String owner_;
  private final Privilege privilege_;
  private final boolean ifExists_;

  public ProcedureAccessStmt(String database, String procedure, String owner,
      Privilege privilege) {
    this(database, procedure, owner, privilege, false);
  }

  public ProcedureAccessStmt(String database, String procedure, String owner,
      Privilege privilege, boolean ifExists) {
    database_ = database;
    procedure_ = procedure;
    owner_ = owner;
    privilege_ = privilege;
    ifExists_ = ifExists;
  }

  @Override
  public void analyze(Analyzer analyzer) throws AnalysisException {
    super.analyze(analyzer);
    final String database = database_.toLowerCase(Locale.ROOT);
    final String procedure = procedure_.toLowerCase(Locale.ROOT);
    final String owner = owner_;
    analyzer.registerPrivReq(builder ->
        builder.onFunction(database, procedure, owner).allOf(privilege_).build());
    // IF EXISTS on a missing database is a no-op once the drop is allowed.
    analyzer.getDb(database, !ifExists_);
  }
}
