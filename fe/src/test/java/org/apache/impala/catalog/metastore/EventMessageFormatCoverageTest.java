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
import static org.junit.Assert.assertTrue;

import com.google.common.collect.ImmutableSet;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import org.junit.Test;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.Handle;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;

/**
 * A metastore event is decoded with the deserializer of its own message format: a
 * metastore before Hive 4 writes plain JSON, Hive 4 gzips it, and the configured
 * deserializer reads one format. No class of the main classes of Impala asks for the
 * configured deserializer, apart from the accessor that serves it.
 */
public class EventMessageFormatCoverageTest {
  private static final String PROCESSOR =
      "org/apache/impala/catalog/events/MetastoreEventsProcessor";
  private static final String SHIM = "org/apache/impala/compat/MetastoreShim";
  private static final String ACCESSOR = "getMessageDeserializer";
  private static final String ONE_FORMAT =
      "()Lorg/apache/hadoop/hive/metastore/messaging/MessageDeserializer;";
  /** The accessor of the configured deserializer, and the field that keeps it. */
  private static final Set<String> SERVES_ONE_FORMAT = ImmutableSet.of(
      PROCESSOR + "#<clinit>", PROCESSOR + "#" + ACCESSOR);

  @Test
  public void testEveryEventIsDecodedInItsMessageFormat() throws IOException {
    Set<String> scanned = new HashSet<>();
    Set<String> decodedInOneFormat = new TreeSet<>();
    for (Path directory : ImpalaClassFiles.mainClassDirectories(PROCESSOR, SHIM)) {
      try (Stream<Path> classFiles = Files.walk(directory)) {
        List<Path> files =
            classFiles.filter(file -> file.toString().endsWith(".class")).toList();
        for (Path classFile : files) {
          String className = directory.relativize(classFile).toString()
              .replace(File.separatorChar, '/').replace(".class", "");
          if (!scanned.add(className)) continue;
          decodedInOneFormat.addAll(
              methodsReadingInOneFormat(Files.readAllBytes(classFile)));
        }
      }
    }
    // The classes of the events and of the shim were read.
    assertTrue(scanned.contains(PROCESSOR));
    assertTrue(scanned.contains(SHIM));
    decodedInOneFormat.removeAll(SERVES_ONE_FORMAT);
    assertEquals("Reads events in one format: " + String.join(", ", decodedInOneFormat),
        ImmutableSet.of(), decodedInOneFormat);
  }

  /** The methods of the class that ask for the deserializer of one format. */
  private static Set<String> methodsReadingInOneFormat(byte[] classFile) {
    Set<String> methods = new TreeSet<>();
    ClassReader reader = ImpalaClassFiles.classReaderOf(classFile);
    String owner = reader.getClassName();
    reader.accept(new ClassVisitor(Opcodes.ASM9) {
      @Override
      public MethodVisitor visitMethod(int access, String name, String descriptor,
          String signature, String[] exceptions) {
        String method = owner + "#" + name;
        return new MethodVisitor(Opcodes.ASM9) {
          @Override
          public void visitMethodInsn(int opcode, String targetOwner,
              String targetName, String targetDescriptor, boolean isInterface) {
            if (servesOneFormat(targetOwner, targetName, targetDescriptor)) {
              methods.add(method);
            }
          }

          @Override
          public void visitInvokeDynamicInsn(String name, String descriptor,
              Handle bootstrapMethodHandle, Object... bootstrapMethodArguments) {
            // A method reference to the accessor.
            for (Object argument : bootstrapMethodArguments) {
              if (argument instanceof Handle handle
                  && servesOneFormat(handle.getOwner(), handle.getName(),
                      handle.getDesc())) {
                methods.add(method);
              }
            }
          }
        };
      }
    }, ClassReader.SKIP_DEBUG | ClassReader.SKIP_FRAMES);
    return methods;
  }

  private static boolean servesOneFormat(String owner, String name, String descriptor) {
    return (owner.equals(PROCESSOR) || owner.equals(SHIM)) && name.equals(ACCESSOR)
        && descriptor.equals(ONE_FORMAT);
  }
}
