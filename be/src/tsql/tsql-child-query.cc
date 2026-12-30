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
#include "tsql/tsql-child-query.h"

#include <cstdint>
#include <cstring>
#include <iomanip>
#include <locale>
#include <sstream>
#include <utility>

#include "gen-cpp/TCLIService_types.h"
#include "service/client-request-state.h"
#include "service/frontend.h"
#include "service/impala-server.h"
#include "util/debug-util.h"

#include "common/names.h"

using namespace apache::hive::service::cli::thrift;

namespace impala {

// std::to_string(double) is snprintf %f and drops digits; 17 significant digits
// round-trip. snprintf() and std::to_string() also use the decimal separator of the
// process C locale (LC_NUMERIC), which follows the environment once the embedded JVM
// has started, e.g. "0,5" under ru_RU.UTF-8. The FE parses this text as a number, so
// format with the classic locale. The output is the same as "%.17g" in the C locale.
string TsqlDoubleText(double v) {
  std::ostringstream out;
  out.imbue(std::locale::classic());
  out << std::setprecision(17) << v;
  return out.str();
}

namespace {

// Same 16-byte guid/secret layout ImpalaServer::THandleIdentifierToTUniqueId reads.
void SessionHandle(const TUniqueId& id, const TUniqueId& secret, THandleIdentifier* handle) {
  char bytes[16];
  memcpy(bytes, &id.hi, 8);
  memcpy(bytes + 8, &id.lo, 8);
  handle->guid.assign(bytes, 16);
  memcpy(bytes, &secret.hi, 8);
  memcpy(bytes + 8, &secret.lo, 8);
  handle->secret.assign(bytes, 16);
}

// HS2 wraps a failed statement as ImpalaServer::QUERY_ERROR_FORMAT:
// "Query <id> failed:\n<detail>\n". The child handle is already unregistered
// when ExecuteStatement returns a planning failure, so the wrapped text is
// the only status left to inspect.
string UnwrapHs2Error(const string& detail) {
  const string marker = " failed:\n";
  if (detail.compare(0, 6, "Query ") != 0) return detail;
  size_t pos = detail.find(marker);
  if (pos == string::npos) return detail;
  string inner = detail.substr(pos + marker.size());
  if (!inner.empty() && inner[inner.size() - 1] == '\n') {
    inner.resize(inner.size() - 1);
  }
  return inner;
}

TSqlValueKind::type ValueKindOf(const TTypeDesc& desc) {
  if (desc.types.empty() || !desc.types[0].__isset.primitiveEntry) {
    return TSqlValueKind::TEXT;
  }
  switch (desc.types[0].primitiveEntry.type) {
    case TTypeId::TINYINT_TYPE:
    case TTypeId::SMALLINT_TYPE:
    case TTypeId::INT_TYPE:
    case TTypeId::BIGINT_TYPE:
    case TTypeId::FLOAT_TYPE:
    case TTypeId::DOUBLE_TYPE:
    case TTypeId::DECIMAL_TYPE:
      return TSqlValueKind::NUMBER;
    case TTypeId::BOOLEAN_TYPE:
      return TSqlValueKind::BOOLEAN;
    default:
      return TSqlValueKind::TEXT;
  }
}

bool NullBit(const string& nulls, uint32_t row_idx) {
  if (nulls.size() <= row_idx / 8) return false;
  return (nulls[row_idx / 8] & (1 << (row_idx % 8))) != 0;
}

using HiveColumn = ::apache::hive::service::cli::thrift::TColumn;
using HiveCell = ::apache::hive::service::cli::thrift::TColumnValue;
using HiveTypeEntry = ::apache::hive::service::cli::thrift::TPrimitiveTypeEntry;
using HiveTypeId = ::apache::hive::service::cli::thrift::TTypeId;

// One HS2 cell, before it is stored as text or as a typed TColumnValue.
struct FetchedCell {
  bool is_null = true;
  bool has_bool = false;
  bool bool_val = false;
  bool has_i64 = false;
  int64_t i64_val = 0;
  bool has_double = false;
  double double_val = 0;
  bool has_text = false;
  string text;
};

int QualifierI32(const HiveTypeEntry& entry, const char* key, int fallback) {
  if (!entry.__isset.typeQualifiers) return fallback;
  const auto& quals = entry.typeQualifiers.qualifiers;
  auto it = quals.find(key);
  if (it == quals.end() || !it->second.__isset.i32Value) return fallback;
  return it->second.i32Value;
}

// HS2 TTypeDesc -> Impala TColumnType. DATE, TIMESTAMP, DECIMAL, CHAR and
// VARCHAR stay those types. The client writer reads string_val for all of them.
// BINARY is published as STRING: the columnar writer reads binaryVal for a
// BINARY column, but TColumnValue only carries the bytes in string_val.
// Anything else unmapped, including complex types, becomes STRING.
TColumnType ColumnTypeFromHs2(
    const ::apache::hive::service::cli::thrift::TTypeDesc& desc) {
  TColumnType column;
  TTypeNode node;
  node.type = TTypeNodeType::SCALAR;
  TScalarType scalar;
  scalar.type = TPrimitiveType::STRING;
  if (!desc.types.empty() && desc.types[0].__isset.primitiveEntry) {
    const HiveTypeEntry& entry = desc.types[0].primitiveEntry;
    switch (entry.type) {
      case HiveTypeId::BOOLEAN_TYPE:
      case HiveTypeId::NULL_TYPE:
        scalar.type = TPrimitiveType::BOOLEAN;
        break;
      case HiveTypeId::TINYINT_TYPE:
        scalar.type = TPrimitiveType::TINYINT;
        break;
      case HiveTypeId::SMALLINT_TYPE:
        scalar.type = TPrimitiveType::SMALLINT;
        break;
      case HiveTypeId::INT_TYPE:
        scalar.type = TPrimitiveType::INT;
        break;
      case HiveTypeId::BIGINT_TYPE:
        scalar.type = TPrimitiveType::BIGINT;
        break;
      case HiveTypeId::FLOAT_TYPE:
        scalar.type = TPrimitiveType::FLOAT;
        break;
      case HiveTypeId::DOUBLE_TYPE:
        scalar.type = TPrimitiveType::DOUBLE;
        break;
      case HiveTypeId::DATE_TYPE:
        scalar.type = TPrimitiveType::DATE;
        break;
      case HiveTypeId::TIMESTAMP_TYPE:
        scalar.type = TPrimitiveType::TIMESTAMP;
        break;
      case HiveTypeId::DECIMAL_TYPE:
        scalar.type = TPrimitiveType::DECIMAL;
        scalar.__set_precision(QualifierI32(entry, "precision", 38));
        scalar.__set_scale(QualifierI32(entry, "scale", 0));
        break;
      case HiveTypeId::CHAR_TYPE:
      case HiveTypeId::VARCHAR_TYPE: {
        int len = QualifierI32(entry, "characterMaximumLength", -1);
        if (len < 0) {
          scalar.type = TPrimitiveType::STRING;
        } else {
          scalar.type = entry.type == HiveTypeId::CHAR_TYPE
              ? TPrimitiveType::CHAR : TPrimitiveType::VARCHAR;
          scalar.__set_len(len);
        }
        break;
      }
      default:
        scalar.type = TPrimitiveType::STRING;
        break;
    }
  }
  node.__set_scalar_type(scalar);
  column.types.push_back(node);
  return column;
}

string CellText(const FetchedCell& cell) {
  if (cell.is_null) return "";
  if (cell.has_text) return cell.text;
  if (cell.has_bool) return cell.bool_val ? "true" : "false";
  if (cell.has_i64) return std::to_string(cell.i64_val);
  if (cell.has_double) return TsqlDoubleText(cell.double_val);
  return "";
}

// Numbers and booleans use the typed TColumnValue field the HS2 writer reads.
// DATE, TIMESTAMP, DECIMAL, CHAR, VARCHAR and STRING use string_val.
// BINARY is mapped to STRING before this switch, for the same reason.
TColumnValue TypedCell(const FetchedCell& cell, TPrimitiveType::type type) {
  TColumnValue out;
  if (cell.is_null) return out;
  switch (type) {
    case TPrimitiveType::BOOLEAN:
      if (cell.has_bool) out.__set_bool_val(cell.bool_val);
      else if (cell.has_i64) out.__set_bool_val(cell.i64_val != 0);
      break;
    case TPrimitiveType::TINYINT:
      if (cell.has_i64) out.__set_byte_val(static_cast<int8_t>(cell.i64_val));
      break;
    case TPrimitiveType::SMALLINT:
      if (cell.has_i64) out.__set_short_val(static_cast<int16_t>(cell.i64_val));
      break;
    case TPrimitiveType::INT:
      if (cell.has_i64) out.__set_int_val(static_cast<int32_t>(cell.i64_val));
      break;
    case TPrimitiveType::BIGINT:
      if (cell.has_i64) out.__set_long_val(cell.i64_val);
      break;
    case TPrimitiveType::FLOAT:
    case TPrimitiveType::DOUBLE:
      if (cell.has_double) out.__set_double_val(cell.double_val);
      else if (cell.has_i64) out.__set_double_val(static_cast<double>(cell.i64_val));
      break;
    default: {
      string text = CellText(cell);
      if (!cell.is_null) out.__set_string_val(text);
      break;
    }
  }
  return out;
}

FetchedCell ReadColumnar(const HiveColumn& col, size_t r) {
  FetchedCell cell;
  if (col.__isset.stringVal) {
    cell.is_null = NullBit(col.stringVal.nulls, r);
    if (!cell.is_null && r < col.stringVal.values.size()) {
      cell.has_text = true;
      cell.text = col.stringVal.values[r];
    }
  } else if (col.__isset.i32Val) {
    cell.is_null = NullBit(col.i32Val.nulls, r);
    if (!cell.is_null && r < col.i32Val.values.size()) {
      cell.has_i64 = true;
      cell.i64_val = col.i32Val.values[r];
    }
  } else if (col.__isset.i64Val) {
    cell.is_null = NullBit(col.i64Val.nulls, r);
    if (!cell.is_null && r < col.i64Val.values.size()) {
      cell.has_i64 = true;
      cell.i64_val = col.i64Val.values[r];
    }
  } else if (col.__isset.i16Val) {
    cell.is_null = NullBit(col.i16Val.nulls, r);
    if (!cell.is_null && r < col.i16Val.values.size()) {
      cell.has_i64 = true;
      cell.i64_val = col.i16Val.values[r];
    }
  } else if (col.__isset.byteVal) {
    cell.is_null = NullBit(col.byteVal.nulls, r);
    if (!cell.is_null && r < col.byteVal.values.size()) {
      cell.has_i64 = true;
      cell.i64_val = col.byteVal.values[r];
    }
  } else if (col.__isset.doubleVal) {
    cell.is_null = NullBit(col.doubleVal.nulls, r);
    if (!cell.is_null && r < col.doubleVal.values.size()) {
      cell.has_double = true;
      cell.double_val = col.doubleVal.values[r];
    }
  } else if (col.__isset.boolVal) {
    cell.is_null = NullBit(col.boolVal.nulls, r);
    if (!cell.is_null && r < col.boolVal.values.size()) {
      cell.has_bool = true;
      cell.bool_val = col.boolVal.values[r];
    }
  } else if (col.__isset.binaryVal) {
    cell.is_null = NullBit(col.binaryVal.nulls, r);
    if (!cell.is_null && r < col.binaryVal.values.size()) {
      cell.has_text = true;
      cell.text = col.binaryVal.values[r];
    }
  }
  return cell;
}

FetchedCell ReadRowCell(const HiveCell& cell) {
  FetchedCell out;
  if (cell.__isset.stringVal && cell.stringVal.__isset.value) {
    out.is_null = false;
    out.has_text = true;
    out.text = cell.stringVal.value;
  } else if (cell.__isset.i64Val && cell.i64Val.__isset.value) {
    out.is_null = false;
    out.has_i64 = true;
    out.i64_val = cell.i64Val.value;
  } else if (cell.__isset.i32Val && cell.i32Val.__isset.value) {
    out.is_null = false;
    out.has_i64 = true;
    out.i64_val = cell.i32Val.value;
  } else if (cell.__isset.i16Val && cell.i16Val.__isset.value) {
    out.is_null = false;
    out.has_i64 = true;
    out.i64_val = cell.i16Val.value;
  } else if (cell.__isset.byteVal && cell.byteVal.__isset.value) {
    out.is_null = false;
    out.has_i64 = true;
    out.i64_val = cell.byteVal.value;
  } else if (cell.__isset.doubleVal && cell.doubleVal.__isset.value) {
    out.is_null = false;
    out.has_double = true;
    out.double_val = cell.doubleVal.value;
  } else if (cell.__isset.boolVal && cell.boolVal.__isset.value) {
    out.is_null = false;
    out.has_bool = true;
    out.bool_val = cell.boolVal.value;
  }
  return out;
}

TPrimitiveType::type ScalarType(const TColumnType& type) {
  if (type.types.empty() || !type.types[0].__isset.scalar_type) return TPrimitiveType::STRING;
  return type.types[0].scalar_type.type;
}

// Impala's normal HS2 session returns results column-wise. Row-wise results are
// only used when the query has a parent id, which this child query does not set.
void AppendColumnar(
    const vector<HiveColumn>& cols, const vector<TColumnType>& types, bool keep_types,
    int max_rows, int* fetched, bool* hit_cap, vector<vector<string>>* values,
    vector<vector<bool>>* nulls, vector<vector<TColumnValue>>* typed) {
  if (cols.empty()) return;
  size_t nrows = 0;
  if (cols[0].__isset.stringVal) nrows = cols[0].stringVal.values.size();
  else if (cols[0].__isset.i32Val) nrows = cols[0].i32Val.values.size();
  else if (cols[0].__isset.i64Val) nrows = cols[0].i64Val.values.size();
  else if (cols[0].__isset.i16Val) nrows = cols[0].i16Val.values.size();
  else if (cols[0].__isset.boolVal) nrows = cols[0].boolVal.values.size();
  else if (cols[0].__isset.byteVal) nrows = cols[0].byteVal.values.size();
  else if (cols[0].__isset.doubleVal) nrows = cols[0].doubleVal.values.size();
  else if (cols[0].__isset.binaryVal) nrows = cols[0].binaryVal.values.size();
  for (size_t r = 0; r < nrows; ++r) {
    if (*fetched >= max_rows) {
      *hit_cap = true;
      return;
    }
    vector<string> vals;
    vector<bool> nils;
    vector<TColumnValue> typed_row;
    for (size_t c = 0; c < cols.size(); ++c) {
      FetchedCell cell = ReadColumnar(cols[c], r);
      if (keep_types) {
        TPrimitiveType::type kind = c < types.size()
            ? ScalarType(types[c]) : TPrimitiveType::STRING;
        typed_row.push_back(TypedCell(cell, kind));
      } else {
        nils.push_back(cell.is_null);
        vals.push_back(CellText(cell));
      }
    }
    if (keep_types) typed->push_back(std::move(typed_row));
    else {
      values->push_back(vals);
      nulls->push_back(nils);
    }
    ++(*fetched);
  }
}

} // namespace

TsqlChildQuery::TsqlChildQuery(ClientRequestState* parent, ImpalaServer* server,
    const std::string& sql)
  : parent_(parent), server_(server), sql_(sql) {}

Status TsqlChildQuery::Fetch(int max_rows, bool* hit_cap) {
  DCHECK(hit_cap != nullptr);
  *hit_cap = false;
  authorization_failure_ = false;
  authorization_detail_.clear();
  Status status = FetchInternal(max_rows, hit_cap);
  if (running_) Close();
  if (!status.ok() && !status.IsCancelled()) {
    authorization_detail_ = UnwrapHs2Error(status.GetDetail());
    authorization_failure_ =
        Frontend::IsAuthorizationError(Status(authorization_detail_));
  }
  return status;
}

void TsqlChildQuery::Close() {
  TCloseOperationReq close_req;
  close_req.operationHandle = handle_;
  TCloseOperationResp close_resp;
  server_->CloseOperation(close_resp, close_req);
  lock_guard<mutex> l(lock_);
  running_ = false;
}

Status TsqlChildQuery::FetchInternal(int max_rows, bool* hit_cap) {
  const TUniqueId& session_id = parent_->session_id();
  TExecuteStatementReq req;
  SessionHandle(session_id, parent_->session()->secret, &req.sessionHandle.sessionId);
  req.__set_statement(sql_);
  // Procedure options only. Session NUM_NODES and SYNC_DDL are left alone.
  req.__set_confOverlay(options_);

  TExecuteStatementResp exec_resp;
  {
    lock_guard<mutex> l(lock_);
    if (cancelled_) return Status::CANCELLED;
  }
  server_->ExecuteStatement(exec_resp, req);
  RETURN_IF_ERROR(Status(exec_resp.status));
  handle_ = exec_resp.operationHandle;
  {
    lock_guard<mutex> l(lock_);
    running_ = true;
  }

  TGetResultSetMetadataReq meta_req;
  meta_req.operationHandle = handle_;
  TGetResultSetMetadataResp meta_resp;
  server_->GetResultSetMetadata(meta_resp, meta_req);
  RETURN_IF_ERROR(Status(meta_resp.status));
  for (const TColumnDesc& col : meta_resp.schema.columns) {
    columns_.push_back(col.columnName);
    column_types_.push_back(ColumnTypeFromHs2(col.typeDesc));
    column_kinds_.push_back(ValueKindOf(col.typeDesc));
  }

  TFetchResultsReq fetch_req;
  fetch_req.operationHandle = handle_;
  fetch_req.maxRows = 1024;
  int fetched = 0;
  while (true) {
    {
      lock_guard<mutex> l(lock_);
      if (cancelled_) return Status::CANCELLED;
    }
    TFetchResultsResp fetch_resp;
    server_->FetchResults(fetch_resp, fetch_req);
    RETURN_IF_ERROR(Status(fetch_resp.status));
    for (const TRow& row : fetch_resp.results.rows) {
      if (fetched >= max_rows) {
        *hit_cap = true;
        break;
      }
      vector<string> vals;
      vector<bool> nils;
      vector<TColumnValue> typed_row;
      size_t c = 0;
      for (const HiveCell& cell : row.colVals) {
        FetchedCell fetched_cell = ReadRowCell(cell);
        if (keep_types_) {
          TPrimitiveType::type kind = c < column_types_.size()
              ? ScalarType(column_types_[c]) : TPrimitiveType::STRING;
          typed_row.push_back(TypedCell(fetched_cell, kind));
        } else {
          nils.push_back(fetched_cell.is_null);
          vals.push_back(CellText(fetched_cell));
        }
        ++c;
      }
      if (keep_types_) typed_rows_.push_back(std::move(typed_row));
      else {
        values_.push_back(vals);
        nulls_.push_back(nils);
      }
      ++fetched;
    }
    if (fetch_resp.results.rows.empty() && fetch_resp.results.__isset.columns) {
      AppendColumnar(fetch_resp.results.columns, column_types_, keep_types_, max_rows,
          &fetched, hit_cap, &values_, &nulls_, &typed_rows_);
    }
    if (*hit_cap || !fetch_resp.hasMoreRows) break;
  }

  if (*hit_cap) {
    return Status(strings::Substitute(
        "T-SQL result exceeded $0 rows", max_rows));
  }
  return Status::OK();
}

void TsqlChildQuery::Cancel() {
  lock_guard<mutex> l(lock_);
  cancelled_ = true;
  if (!running_) return;
  TCancelOperationReq req;
  req.operationHandle = handle_;
  TCancelOperationResp resp;
  server_->CancelOperation(resp, req);
}

} // namespace impala
