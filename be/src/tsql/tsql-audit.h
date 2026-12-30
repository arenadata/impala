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

// ADH-TSQL
#pragma once

#include <string>
#include <vector>

#include "gen-cpp/Frontend_types.h"
#include "gen-cpp/Tsql_types.h"

namespace impala {

// Classify a client statement when the exec request is missing, which is what
// happens on an authorization failure. Returns SHOW_PROCEDURES, LPSQL, TSQL, or
// an empty string. Matches DialectCheck and ShowProcedures in the frontend.
std::string ClassifyProcedureSql(const std::string& sql);

// Audit statement_type of a procedure operation, or an empty string for other SQL.
std::string ProcedureAuditStatementType(const TExecRequest& request,
    const std::string& sql);

// 'planned' followed by each runtime event that is not already listed.
std::vector<TAccessEvent> MergeProcedureAccessEvents(
    const std::vector<TAccessEvent>& planned,
    const std::vector<TSqlAccessEvent>& runtime);

} // namespace impala
