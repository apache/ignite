#!/bin/bash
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

set -euo pipefail

# Get the absolute path to the project root directory
PROJECT_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../../../../" && pwd)"

# Change to the project root directory
cd "$PROJECT_ROOT" || exit 1

# Save current git state (branch name and commit hash)
ORIGINAL_BRANCH=$(git symbolic-ref --short HEAD 2>/dev/null || echo "")
ORIGINAL_COMMIT=$(git rev-parse HEAD)

# Track whether Dockerfiles were patched (for cleanup on exit)
DOCKERFILES_PATCHED=0
PATCHED_DOCKERFILES=""

# Function to restore original Dockerfiles
restore_dockerfiles() {
    if [ "$DOCKERFILES_PATCHED" -eq 1 ] && [ -n "$PATCHED_DOCKERFILES" ]; then
        echo -e "\nRestoring patched Dockerfiles"
        git checkout "$ORIGINAL_COMMIT" -- $PATCHED_DOCKERFILES || true
    fi
}

# Function to restore original git state
restore_git_state() {
    if [ -n "$ORIGINAL_BRANCH" ]; then
        echo -e "\nRestoring git state to branch: $ORIGINAL_BRANCH"
        git checkout "$ORIGINAL_BRANCH" 2>/dev/null || true
    else
        echo -e "\nRestoring git state to detached commit: $ORIGINAL_COMMIT"
        git checkout "$ORIGINAL_COMMIT" 2>/dev/null || true
    fi
    restore_dockerfiles
}

# Set trap to restore git state on exit (success or failure)
trap restore_git_state EXIT

# Check that commit hash is provided, or use the latest commit in current branch
if [ $# -eq 1 ]; then
    COMMIT_HASH=$1
elif [ $# -eq 0 ]; then
    COMMIT_HASH=$(git rev-parse HEAD)
else
    echo "Usage: $0 [commit_hash]"
    exit 1
fi

# Perform git checkout to the specified commit
echo -e "\nPerforming git checkout to commit: $COMMIT_HASH"
git checkout "$COMMIT_HASH"

# Build the project (skip if distribution archive already exists)
SOURCE_ARCHIVE="$PROJECT_ROOT/target/bin/apache-ignite-*.zip"

if ls $SOURCE_ARCHIVE 1> /dev/null 2>&1; then
    echo -e "\nDistribution archive already found, skipping build steps"
else
    echo -e "\nBuilding the project: ./mvnw clean install -T1C -Pall-java,licenses -DskipTests"
    ./mvnw clean install -T1C -Pall-java,licenses -DskipTests

    # Initialize the release
    echo -e "\nInitializing release: ./mvnw initialize -Prelease"
    ./mvnw initialize -Prelease
fi

# Copy and unpack the release archive
echo -e "\nCopying and unpacking the release archive"
# Detect CPU architecture
ARCH=$(uname -m)
case "$ARCH" in
    arm64|aarch64)
        TARGET_DIR="$PROJECT_ROOT/deliveries/docker/apache-ignite/arm64"
        ;;
    x86_64)
        TARGET_DIR="$PROJECT_ROOT/deliveries/docker/apache-ignite/x86_64"
        ;;
    *)
        echo "Unsupported architecture: $ARCH"
        exit 1
        ;;
esac

# Remove previously unpacked distribution directory and archives (if any)
rm -rf "$TARGET_DIR/apache-ignite-"*-bin
rm -f "$TARGET_DIR"/apache-ignite-*.zip

# Resolve the distribution archive path (the glob must match an existing file)
ARCHIVE_PATH=$(ls $SOURCE_ARCHIVE 2>/dev/null) || {
    echo -e "\nArchive not found: $SOURCE_ARCHIVE"
    exit 1
}

# Copy archive to target directory
cp "$ARCHIVE_PATH" "$TARGET_DIR/"

# Unpack the archive and remove it so that it does not get into the build context
cd "$TARGET_DIR"
unzip -o "$(basename "$ARCHIVE_PATH")"
rm -f "$(basename "$ARCHIVE_PATH")"

# Return to project root directory
cd "$PROJECT_ROOT"

# Copy the startup script
echo -e "\nCopying startup script"
cp "$PROJECT_ROOT/deliveries/docker/apache-ignite/run.sh" "$TARGET_DIR/"

# Patch Dockerfiles: switch Alpine-based base images to Debian ones (bypasses apk TLS cert
# issues in corporate networks) and fix directives incompatible with the Debian base
PATCHED_DOCKERFILES=$(find "$PROJECT_ROOT/deliveries/docker/apache-ignite" -name Dockerfile)
for DF in $PATCHED_DOCKERFILES; do
    echo -e "\nPatching $DF (Debian base image instead of Alpine)"
    awk '
    BEGIN { alpine = 0; skip = 0 }
    {
        # Historical style: drop the Alpine Temurin variant in favor of the Debian one
        if (/jre-alpine/) {
            sub(/jre-alpine/, "jre")
            print
            next
        }
        # Replace a plain Alpine base image with Debian (avoids TLS cert issues in corporate networks)
        if (/^FROM alpine:[0-9.]+$/) {
            sub(/^FROM alpine:[0-9.]+$/, "FROM eclipse-temurin:17-jre")
            alpine = 1
            print
            next
        }
        # The replacement base image (eclipse-temurin) keeps the JVM at /opt/java/openjdk
        if (alpine && /^ENV JAVA_HOME=/) {
            print "ENV JAVA_HOME=/opt/java/openjdk"
            next
        }
        # Busybox user/group tools do not exist on Debian: replace with passwd tools
        if (/addgroup/ && /ignite/) {
            sub(/addgroup .*-S[[:space:]]+ignite/, "groupadd -g 1000 --system ignite")
            print
            next
        }
        if (/adduser/ && /ignite/) {
            # ${IGNITE_HOME} is expanded by the Dockerfile shell at RUN time (see the ENV above)
            sub(/adduser .*-G[[:space:]]+ignite[[:space:]]+ignite/, "useradd -u 1000 --system --gid ignite --home-dir ${IGNITE_HOME} ignite")
            print
            next
        }
        # The replacement base image already contains the JVM and bash: reinstall only the auxiliary packages
        if (/^RUN apk/) {
            skip = 1
            print "RUN apt-get update && \\"
            print "    apt-get install -y --no-install-recommends wget ca-certificates && \\"
            print "    rm -rf /var/lib/apt/lists/*"
            next
        }
        if (skip) {
            # The apk block ends with the "bash" package line
            if (/^[[:space:]]*(add[[:space:]]+)?bash$/) {
                skip = 0
            }
            next
        }
        # Historical style: with a multi-file wildcard the destination must be a directory (end with /)
        if (/COPY apache-ignite\* apache-ignite$/) {
            sub(/COPY apache-ignite\* apache-ignite$/, "COPY apache-ignite* apache-ignite/")
        }
        print
    }' "$DF" > "${DF}.tmp" && mv "${DF}.tmp" "$DF"
done
DOCKERFILES_PATCHED=1

# Build Docker image
echo -e "\nBuilding Docker image - apacheignite/ignite:$COMMIT_HASH"
cd "$TARGET_DIR"
docker build . -t apacheignite/ignite:"$COMMIT_HASH"

# Return to project root directory
cd "$PROJECT_ROOT"

echo -e "\nDocker image built successfully - apacheignite/ignite:$COMMIT_HASH"
