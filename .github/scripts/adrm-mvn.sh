#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# A project launcher runs in the bare Temurin image without the host Maven installation.
set -eo pipefail
export IMPALA_HOME="$PWD"
export IMPALA_JAVA_HOME_OVERRIDE="$JAVA_HOME"
# shellcheck source=/dev/null
source "$IMPALA_HOME/bin/impala-config.sh" >/dev/null

# Match the Maven distribution used by the Impala CI environment.
version=3.9.8
checksum=7d171def9b85846bf757a2cec94b7529371068a0670df14682447224e57983528e97a6d1b850327e4ca02b139abaab7fcb93c4315119e6f0ffb3f0cbc0d0b9a2
dir=$(mktemp -d)
trap 'rm -rf "$dir"' EXIT
archive="apache-maven-$version-bin.tar.gz"
curl -fsSL --retry 3 "https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/$version/$archive" -o "$dir/$archive"
echo "$checksum  $dir/$archive" | sha512sum --check
tar -xzf "$dir/$archive" -C "$dir"

# The frontend resolves Kudu from a file repository in the native toolchain.
# Extract only its POM from the verified distribution. The dependency goal needs no native binaries.
kudu=$IMPALA_KUDU_VERSION
toolchain="https://$IMPALA_TOOLCHAIN_HOST/build/$IMPALA_TOOLCHAIN_BUILD_ID_X86_64"
compiler="gcc-$IMPALA_GCC_VERSION"
archive_name="kudu-$kudu-$compiler-ec2-package-ubuntu-22-04-x86_64.tar.gz"
curl -fsSL --retry 3 "$toolchain/kudu/$kudu-$compiler/$archive_name" -o "$dir/kudu.tar.gz"
echo "9e2ed89de72b13891e4a72906e91697d5ce527605f7e4f7be3e15d8f9375c2cc  $dir/kudu.tar.gz" | sha256sum --check
pom="org/apache/kudu/kudu-client/$kudu/kudu-client-$kudu.pom"
mkdir -p "$dir/repository/$(dirname "$pom")"
tar -xOzf "$dir/kudu.tar.gz" "kudu-$kudu/java/repository/$pom" > "$dir/repository/$pom"
# The archive has no Maven checksum sidecars. Supply one for the extracted file.
sha1sum "$dir/repository/$pom" | cut -d ' ' -f 1 > "$dir/repository/$pom.sha1"
export IMPALA_TOOLCHAIN_KUDU_MAVEN_REPOSITORY="file://$dir/repository"

"$dir/apache-maven-$version/bin/mvn" \
  -Daether.remoteRepositoryFilter.groupId=true \
  -Daether.remoteRepositoryFilter.groupId.basedir="$IMPALA_HOME/docker/ci/maven-repo-filters" \
  "$@"
