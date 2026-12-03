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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableSet;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.iceberg.hive.HiveCatalog;
import org.junit.Test;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.Handle;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

/**
 * Every method of the Hive metastore client that Impala calls, directly or through
 * another method of the client, and that ends in a thrift method Hive 4 added must be
 * overridden by ImpalaThriftHiveMetaStoreClient; the Hive catalog of Iceberg, which
 * talks to the metastore through the same client, included. A metastore older than
 * Hive 4 answers such a call with "Invalid method name". The calls are followed through
 * the wrapper the pool hands out, through the final methods of BaseMetaStoreClient and
 * through lambdas, with the lookup order of the Java Virtual Machine; a method
 * overridden by Impala is not entered.
 */
public class ImpalaThriftHiveMetaStoreClientCoverageTest {
  private static final String IFACE = "org/apache/hadoop/hive/metastore/IMetaStoreClient";
  private static final String BASE =
      "org/apache/hadoop/hive/metastore/client/BaseMetaStoreClient";
  private static final String CLIENT =
      "org/apache/hadoop/hive/metastore/client/ThriftHiveMetaStoreClient";
  private static final String WRAPPER =
      "org/apache/hadoop/hive/metastore/client/MetaStoreClientWrapper";
  private static final String HIVE_CLIENT =
      "org/apache/hadoop/hive/metastore/HiveMetaStoreClient";
  private static final String THRIFT_IFACE =
      "org/apache/hadoop/hive/metastore/api/ThriftHiveMetastore$Iface";

  /** The classes of the Hive metastore client and of the wrapper of the pool. */
  private static final List<String> CLIENT_CLASSES =
      List.of(IFACE, BASE, CLIENT, WRAPPER, HIVE_CLIENT);
  /** Lookup order in the hierarchy of the client the pool hands out. */
  private static final List<String> POOL_CLIENT_CHAIN =
      List.of(HIVE_CLIENT, WRAPPER, BASE, IFACE);
  /** Lookup order in the hierarchy of ImpalaThriftHiveMetaStoreClient. */
  private static final List<String> FALLBACK_CHAIN = List.of(CLIENT, BASE, IFACE);

  private static final String IMPALA_PACKAGE = "org/apache/impala/";
  private static final String BACKEND_CONFIG = "org/apache/impala/service/BackendConfig";
  private static final Set<String> FALLBACK_CLASSES = ImmutableSet.of(
      IMPALA_PACKAGE + "catalog/metastore/ImpalaThriftHiveMetaStoreClient",
      "org/apache/impala/catalog/metastore/LegacyHmsCalls",
      "org/apache/impala/catalog/metastore/HmsLegacyMode");

  /** A method of one of the client classes. */
  private record ClientMethod(String owner, String name, String desc) {
    String key() {
      return name + desc;
    }

    @Override
    public String toString() {
      return owner.substring(owner.lastIndexOf('/') + 1) + "." + name + desc;
    }
  }

  /**
   * A call instruction. The body of a lambda is a synthetic method of its class and is
   * looked up like a static call.
   */
  private record Call(int opcode, String owner, String name, String desc) {
    boolean isFixed() {
      return opcode == Opcodes.INVOKESTATIC || opcode == Opcodes.INVOKESPECIAL;
    }
  }

  /** What a method calls, and whether it asks the metastore for a method of Hive 4. */
  private static final class Body {
    final List<Call> calls = new ArrayList<>();
    boolean asksHive4OnlyMethod;
  }

  private final Map<String, Map<String, Body>> bodies_ = new HashMap<>();
  private final Set<String> overrides_ = overriddenMethods();

  @Test
  public void testEveryCallToAThriftMethodOfHive4IsOverridden() throws Exception {
    for (String owner : CLIENT_CLASSES) {
      readClientClass(owner);
    }
    Set<Call> callSites = impalaCallSites();
    assertFalse("no call to the metastore client found in the Impala classes",
        callSites.isEmpty());

    List<String> missing = reach(callSites, false).stream()
        .filter(this::asksHive4OnlyMethod)
        .map(ClientMethod::toString)
        .sorted()
        .collect(Collectors.toList());
    assertEquals("Calls of Impala reach a thrift method Hive 4 added without an "
        + "override in ImpalaThriftHiveMetaStoreClient: " + String.join(", ", missing),
        List.of(), missing);

    // Proves that the analysis follows the calls of Impala through the client classes
    // up to the thrift methods of Hive 4.
    Set<ClientMethod> unprotected = reach(callSites, true);
    assertTrue("the analysis misses createDatabase", unprotected.contains(
        new ClientMethod(CLIENT, "createDatabase",
            "(Lorg/apache/hadoop/hive/metastore/api/Database;)V")));
    assertTrue("the analysis misses the final methods of BaseMetaStoreClient",
        unprotected.contains(new ClientMethod(BASE, "alter_partition",
            "(Ljava/lang/String;Ljava/lang/String;"
                + "Lorg/apache/hadoop/hive/metastore/api/Partition;"
                + "Lorg/apache/hadoop/hive/metastore/api/EnvironmentContext;)V")));
    assertTrue("the analysis misses the wrapper of the pool",
        unprotected.stream().anyMatch(method -> method.owner().equals(WRAPPER)));
  }

  @Test
  public void testEveryCallOfTheIcebergHiveCatalogToAThriftMethodOfHive4IsOverridden()
      throws Exception {
    for (String owner : CLIENT_CLASSES) {
      readClientClass(owner);
    }
    Set<Call> callSites = icebergCallSites();
    assertFalse("no call to the metastore client found in the Hive catalog of Iceberg",
        callSites.isEmpty());
    // MetastoreUtil binds the call by its name at runtime: there is no call to read.
    callSites.add(new Call(Opcodes.INVOKEINTERFACE, IFACE, "alter_table",
        "(Ljava/lang/String;Ljava/lang/String;"
            + "Lorg/apache/hadoop/hive/metastore/api/Table;"
            + "Lorg/apache/hadoop/hive/metastore/api/EnvironmentContext;)V"));

    List<String> missing = reach(callSites, false).stream()
        .filter(this::asksHive4OnlyMethod)
        .map(ClientMethod::toString)
        .sorted()
        .collect(Collectors.toList());
    assertEquals("Calls of the Hive catalog of Iceberg reach a thrift method Hive 4 "
        + "added without an override in ImpalaThriftHiveMetaStoreClient: "
        + String.join(", ", missing), List.of(), missing);

    // Proves that the analysis reaches the client classes from the calls of Iceberg.
    Set<ClientMethod> unprotected = reach(callSites, true);
    assertTrue("the analysis misses createTable", unprotected.stream().anyMatch(
        method -> method.name().equals("createTable") && method.owner().equals(CLIENT)));
  }

  private boolean asksHive4OnlyMethod(ClientMethod method) {
    return bodies_.get(method.owner()).get(method.key()).asksHive4OnlyMethod;
  }

  private static Set<String> overriddenMethods() {
    Set<String> result = new HashSet<>();
    for (Method method : ImpalaThriftHiveMetaStoreClient.class.getDeclaredMethods()) {
      result.add(method.getName() + descriptor(method));
    }
    return result;
  }

  private static String descriptor(Method method) {
    StringBuilder descriptor = new StringBuilder("(");
    for (Class<?> parameter : method.getParameterTypes()) {
      descriptor.append(typeDescriptor(parameter));
    }
    return descriptor.append(")").append(typeDescriptor(method.getReturnType()))
        .toString();
  }

  private static String typeDescriptor(Class<?> type) {
    if (type.isArray()) return "[" + typeDescriptor(type.getComponentType());
    switch (type.getName()) {
      case "boolean":
        return "Z";
      case "byte":
        return "B";
      case "char":
        return "C";
      case "short":
        return "S";
      case "int":
        return "I";
      case "long":
        return "J";
      case "float":
        return "F";
      case "double":
        return "D";
      case "void":
        return "V";
      default:
        return "L" + type.getName().replace('.', '/') + ";";
    }
  }

  private void readClientClass(String owner) throws IOException {
    byte[] classFile;
    try (InputStream in =
        getClass().getClassLoader().getResourceAsStream(owner + ".class")) {
      assertNotNull("no class file for " + owner, in);
      classFile = in.readAllBytes();
    }
    Map<String, Body> bodies = new HashMap<>();
    bodies_.put(owner, bodies);
    ImpalaClassFiles.classReaderOf(classFile).accept(new ClassVisitor(Opcodes.ASM9) {
      @Override
      public MethodVisitor visitMethod(int access, String name, String desc,
          String signature, String[] exceptions) {
        Body body = new Body();
        bodies.put(name + desc, body);
        return new MethodVisitor(Opcodes.ASM9) {
          @Override
          public void visitMethodInsn(int opcode, String targetOwner,
              String targetName, String targetDesc, boolean isInterface) {
            if (!targetName.startsWith("<") && CLIENT_CLASSES.contains(targetOwner)) {
              body.calls.add(new Call(opcode, targetOwner, targetName, targetDesc));
            }
            if (THRIFT_IFACE.equals(targetOwner)
                && Hive3MetastoreSurface.isHive4Only(targetName)) {
              body.asksHive4OnlyMethod = true;
            }
          }

          @Override
          public void visitInvokeDynamicInsn(String name, String descriptor,
              Handle bootstrapMethodHandle, Object... bootstrapMethodArguments) {
            for (Object argument : bootstrapMethodArguments) {
              if (argument instanceof Handle handle && handle.getOwner().equals(owner)) {
                body.calls.add(new Call(Opcodes.INVOKESTATIC, owner, handle.getName(),
                    handle.getDesc()));
              }
            }
          }
        };
      }
    }, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
  }

  /** The client methods the main classes of Impala call. */
  private Set<Call> impalaCallSites() throws IOException {
    Set<String> declared = declaredMethods();
    Set<Call> callSites = new HashSet<>();
    Set<String> scannedClasses = new HashSet<>();
    for (Path directory : ImpalaClassFiles.mainClassDirectories(BACKEND_CONFIG,
        IMPALA_PACKAGE + "catalog/metastore/LegacyHmsCalls")) {
      List<Path> classFiles;
      try (Stream<Path> paths = Files.walk(directory)) {
        classFiles = paths.filter(path -> path.toString().endsWith(".class"))
            .collect(Collectors.toList());
      }
      for (Path file : classFiles) {
        String className = directory.relativize(file).toString()
            .replace(File.separatorChar, '/').replace(".class", "");
        if (!className.startsWith(IMPALA_PACKAGE) || FALLBACK_CLASSES.contains(className)
            || !scannedClasses.add(className)) {
          continue;
        }
        collectCalls(Files.readAllBytes(file), declared, callSites);
      }
    }
    return callSites;
  }

  /** The client methods the Hive catalog of Iceberg and its helpers call. */
  private Set<Call> icebergCallSites() throws Exception {
    Set<Call> callSites = new HashSet<>();
    Path hiveCatalog = Path.of(HiveCatalog.class.getProtectionDomain().getCodeSource()
        .getLocation().toURI());
    assertTrue("the Hive catalog of Iceberg is not in a jar: " + hiveCatalog,
        Files.isRegularFile(hiveCatalog));
    try (JarFile jar = new JarFile(hiveCatalog.toFile())) {
      for (JarEntry entry : Collections.list(jar.entries())) {
        if (!entry.getName().startsWith("org/apache/iceberg/hive/")
            || !entry.getName().endsWith(".class")) {
          continue;
        }
        try (InputStream in = jar.getInputStream(entry)) {
          collectCalls(in.readAllBytes(), declaredMethods(), callSites);
        }
      }
    }
    return callSites;
  }

  private Set<String> declaredMethods() {
    Set<String> declared = new HashSet<>();
    for (Map<String, Body> bodies : bodies_.values()) {
      declared.addAll(bodies.keySet());
    }
    return declared;
  }

  /** The calls of a class file to the methods of the client classes. */
  private static void collectCalls(byte[] bytes, Set<String> declared,
      Set<Call> callSites) {
    if (!mentions(new String(bytes, StandardCharsets.ISO_8859_1),
        CLIENT_CLASSES.toArray(new String[0]))) {
      return;
    }
    ImpalaClassFiles.classReaderOf(bytes).accept(new ClassVisitor(Opcodes.ASM9) {
      @Override
      public MethodVisitor visitMethod(int access, String name, String desc,
          String signature, String[] exceptions) {
        return new MethodVisitor(Opcodes.ASM9) {
          @Override
          public void visitMethodInsn(int opcode, String owner, String targetName,
              String targetDesc, boolean isInterface) {
            if (CLIENT_CLASSES.contains(owner)
                && declared.contains(targetName + targetDesc)) {
              callSites.add(new Call(opcode, owner, targetName, targetDesc));
            }
          }

          @Override
          public void visitInvokeDynamicInsn(String name, String descriptor,
              Handle bootstrapMethodHandle, Object... bootstrapMethodArguments) {
            // A method reference to a method of the client classes.
            for (Object argument : bootstrapMethodArguments) {
              if (argument instanceof Handle handle
                  && CLIENT_CLASSES.contains(handle.getOwner())
                  && declared.contains(handle.getName() + handle.getDesc())) {
                callSites.add(new Call(opcodeOf(handle), handle.getOwner(),
                    handle.getName(), handle.getDesc()));
              }
            }
          }
        };
      }
    }, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
  }

  /** The opcode of the call that a method handle makes. */
  private static int opcodeOf(Handle handle) {
    return switch (handle.getTag()) {
      case Opcodes.H_INVOKEVIRTUAL, Opcodes.H_INVOKEINTERFACE -> Opcodes.INVOKEVIRTUAL;
      case Opcodes.H_INVOKESPECIAL -> Opcodes.INVOKESPECIAL;
      default -> Opcodes.INVOKESTATIC;
    };
  }

  private static boolean mentions(String text, String... names) {
    for (String name : names) {
      if (text.contains(name)) return true;
    }
    return false;
  }

  /**
   * The client methods the calls reach. With ignoreOverrides the body of a method
   * overridden by Impala is entered too.
   */
  private Set<ClientMethod> reach(Set<Call> calls, boolean ignoreOverrides) {
    Set<ClientMethod> reached = new HashSet<>();
    Deque<Call> pending = new ArrayDeque<>(calls);
    while (!pending.isEmpty()) {
      for (ClientMethod method : lookup(pending.pop(), ignoreOverrides)) {
        Map<String, Body> bodies = bodies_.get(method.owner());
        if (bodies == null || !bodies.containsKey(method.key())) continue;
        if (reached.add(method)) pending.addAll(bodies.get(method.key()).calls);
      }
    }
    return reached;
  }

  /** The methods a call runs, chosen the way the Java Virtual Machine chooses them. */
  private List<ClientMethod> lookup(Call call, boolean ignoreOverrides) {
    boolean inPoolClient =
        call.owner().equals(HIVE_CLIENT) || call.owner().equals(WRAPPER);
    List<ClientMethod> targets = new ArrayList<>();
    if (call.owner().equals(IFACE) && !call.isFixed()) {
      // Behind the interface is the wrapper of the pool or the client behind it.
      targets.addAll(lookupIn(POOL_CLIENT_CHAIN, call, false));
    }
    targets.addAll(lookupIn(inPoolClient ? POOL_CLIENT_CHAIN : FALLBACK_CHAIN, call,
        !ignoreOverrides && !inPoolClient && !call.isFixed()));
    return targets;
  }

  /**
   * The first class of the chain, from the owner of a fixed call on, that declares the
   * method. skipOverridden is for the hierarchy ImpalaThriftHiveMetaStoreClient heads.
   */
  private List<ClientMethod> lookupIn(List<String> chain, Call call,
      boolean skipOverridden) {
    if (skipOverridden && overrides_.contains(call.name() + call.desc())) {
      return List.of();
    }
    int from = call.isFixed() ? Math.max(chain.indexOf(call.owner()), 0) : 0;
    for (int i = from; i < chain.size(); i++) {
      Map<String, Body> bodies = bodies_.get(chain.get(i));
      if (bodies != null && bodies.containsKey(call.name() + call.desc())) {
        return List.of(new ClientMethod(chain.get(i), call.name(), call.desc()));
      }
    }
    return List.of();
  }
}
