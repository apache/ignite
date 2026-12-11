#!/usr/bin/env bash
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# Builds the source tree in the current directory and prints its public declarations.
# Usage: cd <source tree> && bash <path to this script> > declarations.txt

set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
javac_bin="${JAVA_HOME:+$JAVA_HOME/bin/}javac"
java_bin="${JAVA_HOME:+$JAVA_HOME/bin/}java"

classes=$(mktemp -d)
trap 'rm -rf "$classes"' EXIT

"$javac_bin" -proc:none -nowarn -d "$classes" "$here"/src/framework/*.java >&2

profiles=$("$java_bin" -cp "$classes" framework.MavenTree profiles .)
mvn_args=()

if [ -n "$profiles" ]; then
    mvn_args+=("-P$profiles")
fi

# test-compile resolves test-jar dependencies to reactor directories; -Dmaven.test.skip=true skips compiling the tests.
# MavenTree selects the profiles needed to build every BOM module in the reactor without hardcoding profile names.
./mvnw -B -ntp test-compile dependency:build-classpath -Dmdep.outputFile=target/classpath.txt -Dmdep.includeScope=compile \
    -Dmaven.test.skip=true ${mvn_args[@]+"${mvn_args[@]}"} -T 1C >&2

cp=$("$java_bin" -cp "$classes" framework.MavenTree classpath .)

. bin/include/functions.sh
. bin/include/jvmdefaults.sh

javaMajorVersion "$java_bin"
read -ra opts <<< "$(getJavaSpecificOpts "$version" "")"

"$javac_bin" -proc:none -nowarn -d "$classes" -cp "$classes:$cp" "$here"/src/*.java "$here"/src/collectors/*.java >&2

"$java_bin" -Djava.awt.headless=true ${opts[@]+"${opts[@]}"} -cp "$classes:$cp" PublicDeclarations .
