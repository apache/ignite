/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.ignite.compatibility;

import java.util.Collection;
import java.util.List;
import org.jetbrains.annotations.Nullable;

/** Ignite versions used by rolling upgrade tests. */
public class RollingUpgradeTestVersions {
    /** Staged build of commit 86943b54d2436a41d38d8361f6446c59936d43d8. */
    private static final String STAGING_VERSION = "2.18.1";

    /** Maven repository hosting the staged build. */
    private static final String STAGING_REPOSITORY_URL =
        "https://repository.apache.org/service/local/repositories/orgapacheignite-1623/content/";

    /** @return Versions to test against the current branch. */
    public static Collection<String> versions() {
        return List.of(STAGING_VERSION);
    }

    /**
     * @param ver Ignite version under test.
     * @return Staging repository URL for the staged build, or {@code null} for released versions.
     */
    public static @Nullable String repositoryUrl(String ver) {
        return STAGING_VERSION.equals(ver) ? STAGING_REPOSITORY_URL : null;
    }
}
