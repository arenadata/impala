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
#include "tsql/tsql-audit.h"

#include <string>
#include <vector>

#include "testutil/gtest-util.h"

#include "common/names.h"

namespace impala {

TEST(TsqlAuditTest, PlainInput) {
  EXPECT_EQ("TSQL", ClassifyProcedureSql("TSQL\nEXEC p;"));
  EXPECT_EQ("LPSQL", ClassifyProcedureSql("lpsql CALL p();"));
  EXPECT_EQ("SHOW_PROCEDURES", ClassifyProcedureSql("show procedures in db"));
  EXPECT_EQ("", ClassifyProcedureSql("SHOW TABLES"));
  EXPECT_EQ("", ClassifyProcedureSql("SELECT 1"));
  EXPECT_EQ("", ClassifyProcedureSql("TSQLX EXEC p;"));
  EXPECT_EQ("", ClassifyProcedureSql(""));
}

TEST(TsqlAuditTest, CommentsAndBom) {
  EXPECT_EQ("TSQL", ClassifyProcedureSql("-- note\n  /* more */ TSQL EXEC p;"));
  EXPECT_EQ("SHOW_PROCEDURES", ClassifyProcedureSql("SHOW /* c */ PROCEDURES"));
  EXPECT_EQ("LPSQL", ClassifyProcedureSql("\xEF\xBB\xBFLPSQL CALL p();"));
  EXPECT_EQ("", ClassifyProcedureSql("/* TSQL"));
  EXPECT_EQ("", ClassifyProcedureSql("-- TSQL"));
}

TEST(TsqlAuditTest, JavaWhitespace) {
  const vector<string> spaces = {" ", "\t", "\n", "\v", "\f", "\r", "\x1C", "\x1F",
      "\xE1\x9A\x80", "\xE2\x80\x80", "\xE2\x80\x86", "\xE2\x80\x88", "\xE2\x80\x8A",
      "\xE2\x80\xA8", "\xE2\x80\xA9", "\xE2\x81\x9F", "\xE3\x80\x80"};
  for (const string& space : spaces) {
    EXPECT_EQ("TSQL", ClassifyProcedureSql(space + "TSQL EXEC p;"));
    EXPECT_EQ("SHOW_PROCEDURES", ClassifyProcedureSql("SHOW" + space + "PROCEDURES"));
  }
  // No-break spaces are not whitespace to Java.
  EXPECT_EQ("", ClassifyProcedureSql("\xC2\xA0TSQL EXEC p;"));
  EXPECT_EQ("", ClassifyProcedureSql("\xE2\x80\x87TSQL EXEC p;"));
  EXPECT_EQ("", ClassifyProcedureSql("\xE2\x80\xAFTSQL EXEC p;"));
  EXPECT_EQ("", ClassifyProcedureSql("\xE3\x80"));
}

TEST(TsqlAuditTest, StatementType) {
  TExecRequest request;
  request.__set_stmt_type(TStmtType::UNKNOWN);
  EXPECT_EQ("LPSQL", ProcedureAuditStatementType(request, "LPSQL CALL p();"));

  request.__set_stmt_type(TStmtType::QUERY);
  EXPECT_EQ("", ProcedureAuditStatementType(request, "LPSQL CALL p();"));

  request.__set_stmt_type(TStmtType::TSQL);
  EXPECT_EQ("TSQL", ProcedureAuditStatementType(request, "TSQL EXEC p;"));
  TSqlRequest tsql;
  tsql.__set_audit_statement_type("SHOW_PROCEDURES");
  request.__set_tsql_request(tsql);
  EXPECT_EQ("SHOW_PROCEDURES", ProcedureAuditStatementType(request, "ignored"));
}

static TAccessEvent Planned(const string& name, const string& privilege) {
  TAccessEvent event;
  event.__set_name(name);
  event.__set_object_type(TCatalogObjectType::FUNCTION);
  event.__set_privilege(privilege);
  return event;
}

static TSqlAccessEvent Runtime(const string& name, const string& privilege) {
  TSqlAccessEvent event;
  event.__set_name(name);
  event.__set_privilege(privilege);
  return event;
}

static void ExpectEvents(const vector<TAccessEvent>& expected,
    const vector<TAccessEvent>& actual) {
  ASSERT_EQ(expected.size(), actual.size());
  for (size_t i = 0; i < expected.size(); ++i) {
    EXPECT_EQ(expected[i].name, actual[i].name);
    EXPECT_EQ(expected[i].object_type, actual[i].object_type);
    EXPECT_EQ(expected[i].privilege, actual[i].privilege);
  }
}

TEST(TsqlAuditTest, MergeAccessEvents) {
  vector<TAccessEvent> planned = {Planned("db.wrapper", "SELECT")};
  vector<TSqlAccessEvent> runtime = {Runtime("db.wrapper", "SELECT"),
      Runtime("db.inner", "SELECT"), Runtime("db.inner", "DROP"),
      Runtime("db.inner", "SELECT")};
  vector<TAccessEvent> expected = {Planned("db.wrapper", "SELECT"),
      Planned("db.inner", "SELECT"), Planned("db.inner", "DROP")};
  ExpectEvents(expected, MergeProcedureAccessEvents(planned, runtime));
  ExpectEvents(planned, MergeProcedureAccessEvents(planned, {}));
}

} // namespace impala
