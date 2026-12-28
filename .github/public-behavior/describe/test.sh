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

# Runs the unit tests of the Java declaration extractor framework and JavaApi collector.

set -euo pipefail

here=$(cd "$(dirname "$0")" && pwd)
jdk="${JAVA_HOME_17_X64:-${JAVA_HOME:-}}"
javac_bin="${jdk:+$jdk/bin/}javac"
java_bin="${jdk:+$jdk/bin/}java"

out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT

"$javac_bin" --release 17 -Xlint:all,-path -Werror -proc:none -d "$out" \
    "$here"/src/framework/*.java \
    "$here"/src/collectors/JavaApi.java \
    "$here"/test/DescribeTest.java

"$java_bin" -ea -cp "$out" DescribeTest "$here"
