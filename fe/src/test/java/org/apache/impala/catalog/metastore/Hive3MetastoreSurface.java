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

package org.apache.impala.catalog.metastore;

import com.facebook.fb303.FacebookService;
import com.google.common.collect.ImmutableSet;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.hadoop.hive.metastore.api.ThriftHiveMetastore;
import org.apache.thrift.TApplicationException;

/**
 * Wraps a real metastore handler so that it answers like a Hive 3.1.3 server to the
 * thrift methods Hive 4 added: with TApplicationException(UNKNOWN_METHOD). Every
 * rejected call is recorded in {@link #rejectedCalls()}.
 */
public final class Hive3MetastoreSurface {
  private static final String METHOD_LIST_RESOURCE =
      "hive_metastore_thrift_methods-3.1.3.txt";

  private static final Set<String> HIVE3_METHODS = loadMethodNames();
  private static final Set<String> FB303_METHODS =
      methodNames(FacebookService.Iface.class);
  private static final Set<String> HIVE4_METHODS =
      methodNames(ThriftHiveMetastore.Iface.class);
  private static final Set<String> REJECTED_CALLS = ConcurrentHashMap.newKeySet();

  private Hive3MetastoreSurface() {}

  public static boolean isHive4Only(String methodName) {
    return HIVE4_METHODS.contains(methodName) && !HIVE3_METHODS.contains(methodName)
        && !FB303_METHODS.contains(methodName);
  }

  public static ThriftHiveMetastore.Iface wrap(ThriftHiveMetastore.Iface real) {
    return (ThriftHiveMetastore.Iface) Proxy.newProxyInstance(
        ThriftHiveMetastore.Iface.class.getClassLoader(),
        new Class<?>[] {ThriftHiveMetastore.Iface.class}, (proxy, method, args) -> {
          if (method.getDeclaringClass() == Object.class) {
            return method.invoke(real, args);
          }
          String name = method.getName();
          if (isHive4Only(name)) {
            REJECTED_CALLS.add(name);
            throw new TApplicationException(TApplicationException.UNKNOWN_METHOD,
                "Invalid method name: '" + name + "'");
          }
          try {
            return method.invoke(real, args);
          } catch (InvocationTargetException e) {
            throw e.getCause();
          }
        });
  }

  public static Set<String> rejectedCalls() {
    return ImmutableSet.copyOf(REJECTED_CALLS);
  }

  public static void clearRejectedCalls() {
    REJECTED_CALLS.clear();
  }

  private static Set<String> methodNames(Class<?> iface) {
    Set<String> names = new HashSet<>();
    for (Method m : iface.getMethods()) {
      if (Modifier.isAbstract(m.getModifiers())) names.add(m.getName());
    }
    return names;
  }

  private static Set<String> loadMethodNames() {
    Set<String> names = new HashSet<>();
    try (InputStream in =
            Hive3MetastoreSurface.class.getResourceAsStream("/" + METHOD_LIST_RESOURCE);
        BufferedReader reader =
            new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8))) {
      String line;
      while ((line = reader.readLine()) != null) {
        line = line.trim();
        if (!line.isEmpty() && !line.startsWith("#")) names.add(line);
      }
    } catch (IOException e) {
      throw new RuntimeException("Cannot read " + METHOD_LIST_RESOURCE, e);
    }
    return names;
  }
}
