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

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.objectweb.asm.ClassReader;
import org.objectweb.asm.Opcodes;

/** The class files of the main classes of Impala for the tests that read them. */
final class ImpalaClassFiles {
  private ImpalaClassFiles() {}

  /** ASM 9.3 rejects class files newer than Java 20, the version is lowered first. */
  static ClassReader classReaderOf(byte[] classFile) {
    byte[] copy = classFile.clone();
    copy[6] = 0;
    copy[7] = Opcodes.V17;
    return new ClassReader(copy);
  }

  /**
   * The directories with the main classes of Impala, in the order of the class path: an
   * earlier directory holds the class that runs. A directory qualifies with the class
   * file of any of the given names, each written like a path.
   */
  static List<Path> mainClassDirectories(String... classNames) {
    Set<Path> directories = new LinkedHashSet<>();
    for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
      Path directory = Path.of(entry);
      if (!Files.isDirectory(directory)) continue;
      for (String className : classNames) {
        if (Files.exists(directory.resolve(className + ".class"))) {
          directories.add(directory);
          break;
        }
      }
    }
    return List.copyOf(directories);
  }
}
