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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import org.apache.ignite.compatibility.IgniteReleasedVersion;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.jetbrains.annotations.NotNull;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.internal.management.api.ManagementCommandFormat.snapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatCompatibility.baseline;
import static org.apache.ignite.internal.management.api.ManagementCommandFormatCompatibility.compare;

/**
 * Compares executable command paths, experimental status, argument types, positions and group constraints
 * from the two versions' command registries. Defaults matter only when they affect group membership.
 * Replays representative CLI inputs for argument groups and new root command names without executing commands.
 * Common options, exit codes, confirmation prompts and exhaustive command-specific validation are outside this check.
 */
@RunWith(Parameterized.class)
public class ManagementCommandFormatCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** Temporary folder. */
    @Rule public final TemporaryFolder tmp = new TemporaryFolder();

    /** Old Ignite version. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Test parameters. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return IgniteReleasedVersion.since(VER_2_18_0);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /** Use the parser from the same release as the node and its command classes. */
    @Override protected @NotNull Collection<Dependency> getDependencies(String ver) {
        Collection<Dependency> deps = super.getDependencies(ver);

        deps.add(new Dependency("control-utility", "ignite-control-utility", false));

        return deps;
    }

    /** Checks whether the current registry still accepts scripts written for the old version. */
    @Test
    public void testOldCommandFormatAcceptedByCurrentVersion() throws Exception {
        IgniteCommandRegistry registry = new IgniteCommandRegistry();
        String curJson = snapshot(registry);
        File oldFile = tmp.newFile("commands.json");

        startGrid(1, oldVer, cfg -> {}, ign -> {
            try {
                Files.writeString(oldFile.toPath(), baseline(((IgniteEx)ign).commandsRegistry(), curJson));
            }
            catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });

        String oldJson = Files.readString(oldFile.toPath());

        List<String> errs = compare(oldJson, curJson, allowedRemovals(), registry, knownCollisions());

        assertTrue("Incompatible changes since " + oldVer + ":\n" + String.join("\n", errs), errs.isEmpty());
    }

    /** 2.18 accepted these literals as positional values before the command, e.g. --event --change-tag. */
    private Set<String> knownCollisions() {
        return VER_2_18_0.toString().equals(oldVer) ? Set.of("--event", "--io-test", "--ssl") : Set.of();
    }

    /** @return Command families excluded from removal checks for the tested version. */
    private Set<String> allowedRemovals() {
        // IGNITE-28910 and IGNITE-28616 deliberately removed these command families after 2.18.
        return VER_2_18_0.toString().equals(oldVer)
            ? Set.of("--tracing-configuration", "--rolling-upgrade")
            : Set.of();
    }
}
