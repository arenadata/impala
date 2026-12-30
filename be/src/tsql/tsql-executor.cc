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
#include "tsql/tsql-executor.h"

#include "tsql/tsql-child-query.h"
#include "tsql/tsql-flags.h"

#include <algorithm>
#include <atomic>
#include <cctype>
#include <exception>
#include <mutex>
#include <utility>

#include "gen-cpp/Tsql_types.h"
#include "rpc/thrift-util.h"
#include "runtime/exec-env.h"
#include "runtime/types.h"
#include "service/client-request-state.h"
#include "service/impala-server.h"
#include "service/query-options.h"
#include "util/debug-util.h"
#include "util/jni-util.h"
#include "util/string-util.h"

#include "common/names.h"

namespace impala {

static jclass bridge_class = nullptr;
static jmethodID start_method = nullptr;
static jmethodID next_method = nullptr;
static jmethodID close_method = nullptr;
static std::once_flag bridge_once;
static Status bridge_status;
static std::atomic<int> batches_running{0};

static void InitBridgeOnce() {
  JNIEnv* env = JniUtil::GetJNIEnv();
  if (env == nullptr) {
    bridge_status = Status("No JNIEnv for T-SQL");
    return;
  }
  jclass local = nullptr;
  bridge_status = JniUtil::GetGlobalClassRef(
      env, "org/apache/impala/tsql/TsqlBridge", &local);
  if (!bridge_status.ok()) return;
  jmethodID start = nullptr;
  jmethodID next = nullptr;
  jmethodID close = nullptr;
  JniMethodDescriptor start_desc = {"start", "([B)[B", &start};
  JniMethodDescriptor next_desc = {"next", "([B)[B", &next};
  JniMethodDescriptor close_desc = {"close", "(J)V", &close};
  bridge_status = JniUtil::LoadStaticJniMethod(env, local, &start_desc);
  if (!bridge_status.ok()) return;
  bridge_status = JniUtil::LoadStaticJniMethod(env, local, &next_desc);
  if (!bridge_status.ok()) return;
  bridge_status = JniUtil::LoadStaticJniMethod(env, local, &close_desc);
  if (!bridge_status.ok()) return;
  start_method = start;
  next_method = next;
  close_method = close;
  bridge_class = local;
}

static Status InitBridge() {
  std::call_once(bridge_once, InitBridgeOnce);
  return bridge_status;
}

static Status CallBytes(jmethodID method, const uint8_t* data, uint32_t len,
    string* response) {
  JNIEnv* env = JniUtil::GetJNIEnv();
  JniLocalFrame frame;
  RETURN_IF_ERROR(frame.push(env));
  jbyteArray arg = env->NewByteArray(len);
  RETURN_ERROR_IF_EXC(env);
  env->SetByteArrayRegion(arg, 0, len, reinterpret_cast<const jbyte*>(data));
  RETURN_ERROR_IF_EXC(env);
  jobject result = env->CallStaticObjectMethod(bridge_class, method, arg);
  RETURN_ERROR_IF_EXC(env);
  if (result == nullptr) return Status("T-SQL JNI returned null");
  jbyteArray bytes = static_cast<jbyteArray>(result);
  jsize n = env->GetArrayLength(bytes);
  response->resize(n);
  env->GetByteArrayRegion(bytes, 0, n, reinterpret_cast<jbyte*>(&(*response)[0]));
  RETURN_ERROR_IF_EXC(env);
  return Status::OK();
}

TsqlExecutor::TsqlExecutor(ClientRequestState* parent, ImpalaServer* server)
  : parent_(parent), server_(server) {}

TsqlExecutor::~TsqlExecutor() {
  Release();
  if (handle_ != 0 && close_method != nullptr) {
    JNIEnv* env = JniUtil::GetJNIEnv();
    if (env != nullptr) {
      env->CallStaticVoidMethod(bridge_class, close_method, static_cast<jlong>(handle_));
    }
  }
}

Status TsqlExecutor::Admit() {
  // ADH-TSQL. SHOW PROCEDURES is one metadata read, not a procedure batch.
  const TExecRequest& exec = parent_->exec_request();
  if (exec.__isset.tsql_request && exec.tsql_request.__isset.result_rows) {
    return Status::OK();
  }
  int limit = FLAGS_tsql_max_concurrent_batches;
  if (limit <= 0) {
    admitted_ = true;
    return Status::OK();
  }
  int current = batches_running.load();
  while (current < limit) {
    if (batches_running.compare_exchange_weak(current, current + 1)) {
      admitted_ = true;
      return Status::OK();
    }
  }
  return Status(Substitute(
      "T-SQL batch limit of $0 is reached (--tsql_max_concurrent_batches)", limit));
}

void TsqlExecutor::Release() {
  if (!admitted_) return;
  admitted_ = false;
  if (FLAGS_tsql_max_concurrent_batches > 0) batches_running.fetch_sub(1);
}

void TsqlExecutor::Cancel() {
  lock_guard<mutex> l(lock_);
  cancelled_ = true;
  if (active_ != nullptr) active_->Cancel();
}

void TsqlExecutor::Run() {
  Status status;
  try {
    status = RunInternal();
  } catch (const std::exception& e) {
    const char* what = e.what();
    status = Status(what == nullptr ? "T-SQL execution failed" : what);
  }
  Release();
  if (!status.ok()) {
    LOG(INFO) << "T-SQL batch failed, query_id=" << PrintId(parent_->query_id())
              << ": " << status.GetDetail();
    lock_guard<mutex> guard(*parent_->lock());
    discard_result(parent_->UpdateQueryStatus(status));
  }
}

static TColumn StringResultColumn(const string& name) {
  TColumn col;
  col.__set_columnName(name);
  col.__set_columnType(ColumnType(TYPE_STRING).ToThrift());
  return col;
}

void TsqlExecutor::PublishClientResult(const TsqlChildQuery& child) {
  vector<string> names = child.columns();
  const vector<TColumnType>& types = child.column_types();
  TResultSetMetadata meta;
  if (names.empty()) {
    names.push_back("result");
    meta.columns.push_back(StringResultColumn("result"));
  } else {
    for (size_t c = 0; c < names.size(); ++c) {
      TColumn col;
      col.__set_columnName(names[c]);
      if (c < types.size() && !types[c].types.empty()) col.__set_columnType(types[c]);
      else col.__set_columnType(ColumnType(TYPE_STRING).ToThrift());
      meta.columns.push_back(std::move(col));
    }
  }

  const vector<vector<TColumnValue>>& typed = child.typed_rows();
  vector<TResultRow> rows;
  rows.reserve(typed.size());
  for (size_t r = 0; r < typed.size(); ++r) {
    TResultRow row;
    row.__isset.colVals = true;
    row.colVals.resize(names.size());
    for (size_t c = 0; c < names.size() && c < typed[r].size(); ++c) {
      row.colVals[c] = typed[r][c];
    }
    rows.push_back(std::move(row));
  }
  {
    lock_guard<mutex> guard(*parent_->lock());
    parent_->SetResultSet(meta, std::move(rows));
  }
}

Status TsqlExecutor::PublishPreparedRows(const TSqlRequest& request) {
  const TResultSetMetadata& meta = parent_->exec_request().result_set_metadata;
  vector<TResultRow> rows;
  rows.reserve(request.result_rows.size());
  int ncols = meta.columns.size();
  for (const vector<string>& src : request.result_rows) {
    TResultRow row;
    row.__isset.colVals = true;
    int width = ncols > 0 ? ncols : static_cast<int>(src.size());
    row.colVals.resize(width);
    for (int c = 0; c < width && c < static_cast<int>(src.size()); ++c) {
      row.colVals[c].__set_string_val(src[c]);
    }
    rows.push_back(std::move(row));
  }
  {
    lock_guard<mutex> guard(*parent_->lock());
    parent_->SetResultSet(meta, std::move(rows));
  }
  return Status::OK();
}

Status TsqlExecutor::RunInternal() {
  // ADH-TSQL. Rows were filled in by the frontend. Do not start the runtime.
  if (parent_->exec_request().__isset.tsql_request
      && parent_->exec_request().tsql_request.__isset.result_rows) {
    return PublishPreparedRows(parent_->exec_request().tsql_request);
  }
  RETURN_IF_ERROR(InitBridge());
  TSqlRequest request = parent_->exec_request().tsql_request;
  if (FLAGS_tsql_max_steps > 0) request.__set_max_steps(FLAGS_tsql_max_steps);
  request.__set_max_nesting(FLAGS_tsql_max_nesting);
  // ADH-TSQL. Ranger audit needs the session and the original batch text.
  request.__set_query_ctx(parent_->query_ctx());
  ThriftSerializer serializer(false);
  vector<uint8_t> bytes;
  RETURN_IF_ERROR(serializer.SerializeToVector(&request, &bytes));
  string raw;
  RETURN_IF_ERROR(CallBytes(start_method, bytes.data(), bytes.size(), &raw));
  uint32_t len = raw.size();
  TSqlStartResponse started;
  RETURN_IF_ERROR(DeserializeThriftMsg(reinterpret_cast<const uint8_t*>(raw.data()),
      &len, false, &started));
  if (started.__isset.error_message && !started.error_message.empty()) {
    return Status(started.error_message);
  }
  handle_ = started.handle;

  TSqlFeed feed;
  while (true) {
    {
      lock_guard<mutex> l(lock_);
      if (cancelled_) return Status::CANCELLED;
    }
    TSqlNextRequest next_req;
    next_req.__set_handle(handle_);
    next_req.__set_feed(feed);
    vector<uint8_t> next_bytes;
    RETURN_IF_ERROR(serializer.SerializeToVector(&next_req, &next_bytes));
    string step_raw;
    RETURN_IF_ERROR(CallBytes(next_method, next_bytes.data(), next_bytes.size(), &step_raw));
    uint32_t step_len = step_raw.size();
    TSqlStep step;
    RETURN_IF_ERROR(DeserializeThriftMsg(reinterpret_cast<const uint8_t*>(step_raw.data()),
        &step_len, false, &step));
    if (step.kind == TSqlStepKind::YIELD) {
      feed = TSqlFeed();
      continue;
    }
    if (step.kind == TSqlStepKind::FAILED) {
      return Status(step.error_message);
    }
    if (step.kind == TSqlStepKind::FINISHED && !step.__isset.sql) {
      vector<string> summary;
      if (step.__isset.summary_rows && !step.summary_rows.empty()
          && !step.summary_rows[0].empty()) {
        summary.push_back(step.summary_rows[0][0]);
      } else {
        summary.push_back("OK");
      }
      {
        lock_guard<mutex> guard(*parent_->lock());
        parent_->SetResultSet(summary);
      }
      return Status::OK();
    }
    if (step.kind == TSqlStepKind::SQL || step.kind == TSqlStepKind::CLIENT_RESULT
        || step.kind == TSqlStepKind::FINISHED) {
      int cap = step.kind == TSqlStepKind::SQL
          ? FLAGS_tsql_max_cursor_rows : FLAGS_tsql_max_result_rows;
      std::unique_ptr<TsqlChildQuery> child(new TsqlChildQuery(
          parent_, server_, step.sql));
      map<string, string> overlay;
      TQueryOptionsToMap(parent_->exec_request().query_options, &overlay);
      overlay.erase("DEBUG_ACTION");
      if (parent_->exec_request().request_pool_set_by_frontend) overlay.erase("REQUEST_POOL");
      if (step.__isset.procedure_options) {
        for (const auto& kv : step.procedure_options) {
          string key = kv.first;
          std::transform(key.begin(), key.end(), key.begin(), ::toupper);
          overlay[key] = kv.second;
        }
      }
      child->set_procedure_options(overlay);
      if (step.kind != TSqlStepKind::SQL) child->set_keep_types(true);
      {
        lock_guard<mutex> l(lock_);
        if (cancelled_) return Status::CANCELLED;
        active_ = child.get();
      }
      bool hit_cap = false;
      Status child_status = child->Fetch(cap, &hit_cap);
      bool cancelled;
      {
        lock_guard<mutex> l(lock_);
        active_ = nullptr;
        cancelled = cancelled_;
      }
      // HS2 reports a cancelled child as a general error, so the flag decides.
      // TRY/CATCH must not swallow a cancellation.
      if (cancelled || child_status.IsCancelled()) return Status::CANCELLED;
      if (!child_status.ok()) {
        feed = TSqlFeed();
        feed.__set_sqlcode(-1);
        string detail = child_status.GetDetail();
        if (detail.empty()) detail = "SQL failed";
        // Pass the unwrapped text so the outer batch status starts with
        // AuthorizationException and the coordinator audit log records it.
        if (child->authorization_failure()) {
          feed.__set_authorization_failure(true);
          if (!child->authorization_detail().empty()) {
            detail = child->authorization_detail();
          }
        }
        feed.__set_error_message(detail);
        continue;
      }
      if (step.kind != TSqlStepKind::SQL) {
        PublishClientResult(*child);
        return Status::OK();
      }
      feed = TSqlFeed();
      feed.__set_sqlcode(0);
      feed.__set_column_names(child->columns());
      feed.__set_column_kinds(child->column_kinds());
      vector<vector<TSqlCell>> rows;
      for (size_t r = 0; r < child->values().size(); ++r) {
        vector<TSqlCell> cells;
        for (size_t c = 0; c < child->values()[r].size(); ++c) {
          TSqlCell cell;
          bool is_null = r < child->nulls().size() && c < child->nulls()[r].size()
              && child->nulls()[r][c];
          cell.__set_is_null(is_null);
          if (!is_null) cell.__set_value(child->values()[r][c]);
          cells.push_back(cell);
        }
        rows.push_back(cells);
      }
      feed.__set_rows(rows);
    }
  }
}

} // namespace impala
