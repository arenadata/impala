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

import java.util.List;
import java.util.function.Predicate;

/**
 * In-memory or HMS-backed procedure catalog. Names are case-insensitive.
 */
public interface TsqlProcedureStore {
  /** One listed procedure. {@code dialect} is {@code TSQL} or {@code LPSQL}. */
  final class Entry {
    public final String name;
    public final String dialect;
    public final String owner;

    public Entry(String name, String dialect, String owner) {
      this.name = name;
      this.dialect = dialect;
      this.owner = owner;
    }
  }

  /**
   * Owner and source from one catalog read. {@code CALL} authorizes the owner
   * and then runs this source, so both fields come from the same row.
   */
  final class Procedure {
    public final String owner;
    public final String source;

    public Procedure(String owner, String source) {
      this.owner = owner;
      this.source = source;
    }
  }

  void upsert(String database, String name, String owner, String source);

  /** Procedure names in one database, lowercase and sorted. Empty when there are none. */
  List<String> list(String database);

  /**
   * Procedures whose source starts with {@code TSQL} or {@code LPSQL}, lowercase
   * and sorted. One fetch supplies dialect and owner. A name rejected by
   * {@code nameFilter} is not fetched. A null filter keeps every name. A
   * procedure that disappears between the list and the fetch is skipped.
   * Empty when there are none.
   */
  List<Entry> describe(String database, Predicate<String> nameFilter);

  /** Same as {@link #describe(String, Predicate)} with no name filter. */
  default List<Entry> describe(String database) {
    return describe(database, null);
  }

  /**
   * Owner and source of one procedure, or null when it is absent. One read.
   * A present procedure whose owner name is missing reports owner {@code ""}.
   */
  Procedure getProcedure(String database, String name);

  /** The stored batch, starting with TSQL or LPSQL, or null when absent. */
  String getSource(String database, String name);

  /** Owner of a stored procedure, or null when the procedure is absent. */
  String getOwner(String database, String name);

  /** Removes a procedure. Does nothing when it is already absent. */
  void drop(String database, String name);
}
