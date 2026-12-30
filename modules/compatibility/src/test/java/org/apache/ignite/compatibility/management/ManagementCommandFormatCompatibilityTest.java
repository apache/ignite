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

package org.apache.ignite.compatibility.management;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import org.apache.ignite.compatibility.IgniteReleasedVersion;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.internal.management.api.CommandFormat.compare;
import static org.apache.ignite.internal.management.api.CommandFormat.snapshot;

/** Compares registered CLI formats across releases. Excludes common options, setter validation and command execution. */
@RunWith(Parameterized.class)
public class ManagementCommandFormatCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** */
    @Rule public final TemporaryFolder tmp = new TemporaryFolder();

    /** Old Ignite version. */
    @Parameterized.Parameter
    public String oldVer;

    /** */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return IgniteReleasedVersion.since(VER_2_18_0);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /** */
    @Test
    public void testOldCommandFormatAcceptedByCurrentVersion() throws Exception {
        File oldFile = tmp.newFile("commands.json");

        startGrid(1, oldVer, cfg -> {}, ign -> {
            try {
                Files.writeString(oldFile.toPath(), snapshot(((IgniteEx)ign).commandsRegistry()));
            }
            catch (IOException e) {
                throw new RuntimeException(e);
            }
        });

        String oldJson = Files.readString(oldFile.toPath());
        String curJson = snapshot(new IgniteCommandRegistry());
        boolean isIgnite2_18_0 = VER_2_18_0.toString().equals(oldVer);

        // Command families removed in IGNITE-28910 and IGNITE-28616.
        Set<String> allowedRemovals = isIgnite2_18_0 ? Set.of("--tracing-configuration", "--rolling-upgrade") : Set.of();

        // In 2.18.0, "--ssl --cache idle_verify" treated "--ssl" as a cache name.
        List<String> expErrs = isIgnite2_18_0
            ? List.of("Commands may shadow positional arguments [cmds=[--event, --io-test, --ssl]]")
            : List.of();

        assertEquals("Incompatible changes since " + oldVer, expErrs, compare(oldJson, curJson, allowedRemovals));
    }
}
