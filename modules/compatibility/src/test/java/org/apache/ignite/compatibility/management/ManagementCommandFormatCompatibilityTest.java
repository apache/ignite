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

import java.util.Collection;
import java.util.List;
import java.util.Set;
import org.apache.ignite.Ignition;
import org.apache.ignite.client.Config;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.compatibility.IgniteReleasedVersion;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.commandline.ManagementCommandFormat;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;

/**
 * Compares executable command paths, experimental status, argument types, positions and group constraints
 * from the two nodes' command registries. Defaults matter only when they affect group membership.
 * Common control.sh options, exit codes, confirmation prompts and command-specific validation are outside this check.
 */
@RunWith(Parameterized.class)
public class ManagementCommandFormatCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** Old Ignite version. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Test parameters. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return IgniteReleasedVersion.since(VER_2_18_0);
    }

    /** {@inheritDoc} */
    @Override protected @NotNull Collection<Dependency> getDependencies(String igniteVer) {
        Collection<Dependency> dependencies = super.getDependencies(igniteVer);

        dependencies.add(new Dependency("control-utility", "ignite-control-utility", false));

        return dependencies;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /** Compares the command registries of the two nodes in the direction used by old scripts. */
    @Test
    public void testNoIncompatibleChanges() throws Exception {
        startGrid(1, oldVer, cfg -> {/* No-op. */}, ign -> ign.getOrCreateCache(DEFAULT_CACHE_NAME)
            .put(0, ManagementCommandFormat.snapshot(((IgniteEx)ign).commandsRegistry())));

        String oldJson;

        try (IgniteClient cli = Ignition.startClient(new ClientConfiguration().setAddresses(Config.SERVER))) {
            oldJson = cli.<Integer, String>cache(DEFAULT_CACHE_NAME).get(0);
        }

        stopAllGrids();

        String curJson = ManagementCommandFormat.snapshot(startGrid(0).commandsRegistry());

        // IGNITE-28910 and IGNITE-28616 deliberately removed these command families after 2.18.
        Set<String> removed = VER_2_18_0.toString().equals(oldVer)
            ? Set.of("--tracing-configuration", "--rolling-upgrade")
            : Set.of();

        List<String> errs = ManagementCommandFormat.compare(oldJson, curJson, removed);

        assertTrue("Incompatible changes since " + oldVer + ":\n" + String.join("\n", errs), errs.isEmpty());
    }
}
