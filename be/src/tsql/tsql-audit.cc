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

#include <algorithm>
#include <cctype>
#include <cstdint>

#include "common/names.h"

namespace impala {

namespace {

// Bytes taken by a whitespace character at 'i', or 0. The set is the one
// java.lang.Character.isWhitespace accepts, which DialectCheck.skipIgnored uses.
int JavaWhitespaceLength(const string& sql, int i) {
  const int n = static_cast<int>(sql.size());
  unsigned char c = static_cast<unsigned char>(sql[i]);
  if (c < 0x80) {
    return (c == ' ' || (c >= 0x09 && c <= 0x0D) || (c >= 0x1C && c <= 0x1F)) ? 1 : 0;
  }
  // Every non-ASCII character in that set is three bytes in UTF-8.
  if ((c & 0xF0) != 0xE0 || i + 2 >= n) return 0;
  unsigned char c1 = static_cast<unsigned char>(sql[i + 1]);
  unsigned char c2 = static_cast<unsigned char>(sql[i + 2]);
  if ((c1 & 0xC0) != 0x80 || (c2 & 0xC0) != 0x80) return 0;
  uint32_t cp = ((c & 0x0F) << 12) | ((c1 & 0x3F) << 6) | (c2 & 0x3F);
  bool space = cp == 0x1680
      || (cp >= 0x2000 && cp <= 0x2006)
      || (cp >= 0x2008 && cp <= 0x200A)
      || cp == 0x2028 || cp == 0x2029 || cp == 0x205F || cp == 0x3000;
  return space ? 3 : 0;
}

// Skip whitespace and comments the same way the procedure parsers do.
int SkipSqlIgnored(const string& sql, int i) {
  const int n = static_cast<int>(sql.size());
  while (i < n) {
    unsigned char c = static_cast<unsigned char>(sql[i]);
    if (c == 0xEF && i + 2 < n
        && static_cast<unsigned char>(sql[i + 1]) == 0xBB
        && static_cast<unsigned char>(sql[i + 2]) == 0xBF) {
      i += 3;
      continue;
    }
    int space = JavaWhitespaceLength(sql, i);
    if (space > 0) {
      i += space;
      continue;
    }
    if (sql[i] == '-' && i + 1 < n && sql[i + 1] == '-') {
      while (i < n && sql[i] != '\n') ++i;
      continue;
    }
    if (sql[i] == '/' && i + 1 < n && sql[i + 1] == '*') {
      i += 2;
      while (i + 1 < n && !(sql[i] == '*' && sql[i + 1] == '/')) ++i;
      i = std::min(n, i + 2);
      continue;
    }
    break;
  }
  return i;
}

bool SqlNameChar(char c) {
  unsigned char u = static_cast<unsigned char>(c);
  return std::isalnum(u) || c == '_';
}

bool SqlStartsWithKeyword(const string& sql, int i, const char* keyword) {
  const int n = static_cast<int>(sql.size());
  int k = 0;
  while (keyword[k] != '\0') {
    if (i + k >= n) return false;
    if (std::tolower(static_cast<unsigned char>(sql[i + k]))
        != std::tolower(static_cast<unsigned char>(keyword[k]))) {
      return false;
    }
    ++k;
  }
  int end = i + k;
  return end >= n || !SqlNameChar(sql[end]);
}

} // namespace

string ClassifyProcedureSql(const string& sql) {
  int i = SkipSqlIgnored(sql, 0);
  if (SqlStartsWithKeyword(sql, i, "SHOW")) {
    i = SkipSqlIgnored(sql, i + 4);
    if (SqlStartsWithKeyword(sql, i, "PROCEDURES")) return "SHOW_PROCEDURES";
    return "";
  }
  if (SqlStartsWithKeyword(sql, i, "LPSQL")) return "LPSQL";
  if (SqlStartsWithKeyword(sql, i, "TSQL")) return "TSQL";
  return "";
}

string ProcedureAuditStatementType(const TExecRequest& request, const string& sql) {
  if (request.stmt_type == TStmtType::TSQL && request.__isset.tsql_request
      && request.tsql_request.__isset.audit_statement_type
      && !request.tsql_request.audit_statement_type.empty()) {
    return request.tsql_request.audit_statement_type;
  }
  if (request.stmt_type == TStmtType::UNKNOWN || request.stmt_type == TStmtType::TSQL) {
    return ClassifyProcedureSql(sql);
  }
  return "";
}

vector<TAccessEvent> MergeProcedureAccessEvents(const vector<TAccessEvent>& planned,
    const vector<TSqlAccessEvent>& runtime) {
  vector<TAccessEvent> merged = planned;
  for (const TSqlAccessEvent& seen : runtime) {
    bool listed = std::any_of(merged.begin(), merged.end(),
        [&seen](const TAccessEvent& e) {
          return e.object_type == TCatalogObjectType::FUNCTION && e.name == seen.name
              && e.privilege == seen.privilege;
        });
    if (listed) continue;
    TAccessEvent event;
    event.__set_name(seen.name);
    event.__set_object_type(TCatalogObjectType::FUNCTION);
    event.__set_privilege(seen.privilege);
    merged.push_back(event);
  }
  return merged;
}

} // namespace impala
