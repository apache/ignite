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

package org.apache.ignite.compatibility.ru.scenarios;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.ignite.cluster.ClusterTopologyException;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.util.MavenUtils;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.internal.cluster.ClusterTopologyCheckedException;
import org.apache.ignite.internal.commandline.CommandHandler;
import org.apache.ignite.internal.management.cache.IdleVerifyResult;
import org.apache.ignite.internal.util.typedef.F;
import org.apache.ignite.internal.util.typedef.X;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;

import static org.apache.ignite.compatibility.testframework.junits.Dependency.APACHE_IGNITE_GROUP_ID;

/** Base class for rolling upgrade scenarios that use the control utility. */
abstract class AbstractRollingUpgradeControlUtilityTest extends AbstractRollingUpgradeTest {
    /** Execute the control utility against a live server and inspect its typed result. */
    static <T> T control(RollingUpgradeNode ctx, String... args) {
        int port = ctx.node().configuration().getClientConnectorConfiguration().getPort();
        List<String> cmd = new ArrayList<>(List.of(args));

        cmd.addAll(List.of("--port", Integer.toString(port), "--yes"));

        CommandHandler hnd = new CommandHandler(ctx.node().log());

        Assert.assertEquals(cmd.toString(), CommandHandler.EXIT_CODE_OK, hnd.execute(cmd));

        return hnd.getLastOperationResult();
    }

    /** A successful command exit alone does not rule out conflicts or incomplete verification. */
    static void checkHashes(IdleVerifyResult res) {
        Assert.assertNotNull(res);
        Assert.assertFalse(res.toString(), res.hasConflicts());
        Assert.assertTrue(res.toString(), F.isEmpty(res.lostPartitions()));

        if (!F.isEmpty(res.exceptions()) && res.exceptions().values().stream().allMatch(e ->
            X.hasCause(e, ClusterTopologyException.class, ClusterTopologyCheckedException.class))) {
            throw new ClusterTopologyException("Verification interrupted: " + res.exceptions());
        }

        Assert.assertTrue(String.valueOf(res.exceptions()), F.isEmpty(res.exceptions()));
        Assert.assertTrue(res.toString(), F.isEmpty(res.movingPartitions()));
    }

    /** Sources before 2.19 require the experimental CLI to enable RU. */
    static void enableLegacy(RollingUpgradeConfig cfg, Collection<String> jvmArgs, long timeout) throws Exception {
        String out = runControlUtility(cfg.source(), jvmArgs, timeout, "enable", cfg.target(), "--enable-experimental", "--yes");

        Assert.assertTrue(out, out.contains("Rolling upgrade enabled"));
    }

    /** Disable legacy RU and verify its status. */
    static void finishLegacy(RollingUpgradeConfig cfg, Collection<String> jvmArgs, long timeout) throws Exception {
        String out = runControlUtility(cfg.source(), jvmArgs, timeout, "disable", "--enable-experimental", "--yes");

        Assert.assertTrue(out, out.contains("Rolling upgrade disabled"));

        String status = runControlUtility(cfg.source(), jvmArgs, timeout, "status", "--enable-experimental");

        Assert.assertFalse(status, status.contains("Rolling upgrade status: enabled"));
    }

    /** Run the legacy command on the source version's classpath. */
    private static String runControlUtility(String src, Collection<String> jvmArgs, long timeout, String... args) throws Exception {
        List<String> cmd = new ArrayList<>();

        cmd.add(Path.of(System.getProperty("java.home"), "bin", U.isWindows() ? "java.exe" : "java").toString());
        cmd.addAll(jvmArgs);

        int cpIdx = cmd.indexOf("-cp") + 1;
        String jar = MavenUtils.getPathToArtifact(APACHE_IGNITE_GROUP_ID, "ignite-control-utility", src, null);

        cmd.set(cpIdx, jar + File.pathSeparator + cmd.get(cpIdx));
        cmd.add("org.apache.ignite.internal.commandline.CommandHandler");
        cmd.addAll(List.of("--host", "127.0.0.1", "--port", Integer.toString(ClientConnectorConfiguration.DFLT_PORT + 1)));
        cmd.add("--rolling-upgrade");
        cmd.addAll(List.of(args));

        Process proc = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        CompletableFuture<String> output = CompletableFuture.supplyAsync(() -> {
            try (InputStream in = proc.getInputStream()) {
                return new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
            catch (IOException e) {
                throw new IllegalStateException(e);
            }
        });

        try {
            Assert.assertTrue("Control utility timed out", proc.waitFor(timeout, TimeUnit.MILLISECONDS));

            String out = output.get(timeout, TimeUnit.MILLISECONDS);

            Assert.assertEquals(out, 0, proc.exitValue());

            return out;
        }
        finally {
            if (proc.isAlive())
                proc.destroyForcibly();
        }
    }

    /** {@inheritDoc} */
    @Override protected @NotNull Collection<Dependency> getDependencies(String ver) {
        Collection<Dependency> deps = super.getDependencies(ver);

        deps.add(new Dependency("control-utility", "ignite-control-utility", false));

        return deps;
    }
}
