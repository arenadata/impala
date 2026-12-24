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

import org.apache.impala.authorization.User;
import org.apache.impala.common.InternalException;

/**
 * Privilege checks for one procedure. Child SQL is authorized on its own.
 * Names are the database and the procedure, not a catalog signature.
 * {@code owner} is the stored owner, or null when the procedure is absent.
 * A new {@code CREATE} passes null and the checker uses the database owner.
 * {@link #canCreate} is the runtime re-check and does not write a Ranger
 * event. The audited create check is {@code TsqlImpalaAccess.auditCreate}.
 */
public interface TsqlAccess {
  boolean canCreate(String database, String procedure, String owner, String user);

  /** True when the user may replace a procedure another user owns. */
  boolean canReplaceAny(String database, String procedure, String owner, String user);

  /** SELECT on the procedure. Default allows, matching tests with no catalog. */
  default boolean canExecute(String database, String procedure, String owner, String user) {
    return true;
  }

  /** DROP on the procedure. Default allows, matching tests with no catalog. */
  default boolean canDrop(String database, String procedure, String owner, String user) {
    return true;
  }

  /**
   * DROP, including {@code IF EXISTS}. The default ignores {@code ifExists} and
   * calls {@link #canDrop(String, String, String, String)}.
   */
  default boolean canDrop(String database, String procedure, String owner, String user,
      boolean ifExists) {
    return canDrop(database, procedure, owner, user);
  }

  /**
   * Short name of 'user' after the auth_to_local rules, as Impala names table and
   * database owners: 'alice@REALM' (Kerberos) and 'alice' (LDAP) are the same user.
   * A name the rules do not map is returned unchanged.
   */
  static String shortName(String user) {
    if (user == null || user.isEmpty()) return user;
    try {
      return new User(user).getShortName();
    } catch (InternalException | RuntimeException e) {
      return user;
    }
  }

  /**
   * True when 'owner' (as stored with a procedure) and 'user' are the same user. Owners
   * stored before short names were used may be a full Kerberos principal.
   */
  static boolean isOwner(String owner, String user) {
    if (owner == null || user == null) return false;
    return owner.equals(user) || shortName(owner).equals(shortName(user));
  }

  /**
   * Short name used for owner comparisons and for the owner stored at create.
   * The default returns {@code name} unchanged so tests with no catalog keep
   * the names they pass in.
   */
  default String shortUser(String name) {
    return name;
  }

  /** Anyone may create, execute, and drop. Only the stored owner may replace. */
  TsqlAccess OWNER_ONLY = new TsqlAccess() {
    @Override
    public boolean canCreate(String database, String procedure, String owner, String user) {
      return true;
    }

    @Override
    public boolean canReplaceAny(String database, String procedure, String owner,
        String user) {
      return false;
    }
  };
}
