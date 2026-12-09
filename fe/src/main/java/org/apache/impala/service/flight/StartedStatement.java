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

package org.apache.impala.service.flight;

import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.hive.service.rpc.thrift.TOperationHandle;

/**
 * A statement started on a loopback session: its result is ready to be fetched.
 * Statements without a result set (DDL, DML) have already finished: no session, no
 * operation, empty schema, and the rows they modified.
 */
final class StartedStatement {
  final LoopbackSession session;
  final TOperationHandle operation;
  final Schema schema;
  /** Rows modified by a finished statement (-1: unknown or DDL). */
  final long updateCount;

  StartedStatement(LoopbackSession session, TOperationHandle operation, Schema schema) {
    this(session, operation, schema, -1);
  }

  private StartedStatement(LoopbackSession session, TOperationHandle operation,
      Schema schema, long updateCount) {
    this.session = session;
    this.operation = operation;
    this.schema = schema;
    this.updateCount = updateCount;
  }

  /** A statement without a result set that already ran. */
  static StartedStatement finished(Schema emptySchema, long updateCount) {
    return new StartedStatement(null, null, emptySchema, updateCount);
  }

  /** True if the statement already ran to completion (no result to fetch). */
  boolean isFinished() { return operation == null; }
}
