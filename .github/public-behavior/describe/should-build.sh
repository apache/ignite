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

# Prints "true" if the PR diff between HEAD^1 and HEAD touches reactor modules, build scripts or check files, else "false".
# Fails with a non-zero exit status if MavenTree cannot parse the reactor POMs on either branch.
# Usage: bash should-build.sh <base-tree> <merge-tree>

set -euo pipefail

base_dir="$1"
merge_dir="$2"

jdk="${JAVA_HOME_17_X64:-${JAVA_HOME:-}}"
javac_bin="${jdk:+$jdk/bin/}javac"
java_bin="${jdk:+$jdk/bin/}java"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

"$javac_bin" --release 17 -proc:none -d "$tmp" "$merge_dir/.github/public-behavior/describe/src/framework/MavenTree.java"
"$java_bin" -cp "$tmp" framework.MavenTree watch-paths "$base_dir" "$merge_dir" > "$tmp/watch.txt"

watch=()
while IFS= read -r p; do
    [ -n "$p" ] && watch+=("$p")
done < "$tmp/watch.txt"

if git -C "$merge_dir" diff --quiet HEAD^1 HEAD -- ${watch[@]+"${watch[@]}"} mvnw mvnw.cmd .mvn bin \
    .github/public-behavior .github/workflows/public-behavior-changes.yml; then
    echo "false"
else
    echo "true"
fi
