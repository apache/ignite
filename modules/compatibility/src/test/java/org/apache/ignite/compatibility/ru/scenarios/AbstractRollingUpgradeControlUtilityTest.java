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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.internal.commandline.CommandHandler;
import org.apache.ignite.internal.management.cache.IdleVerifyResult;
import org.apache.ignite.internal.util.typedef.F;
import org.jetbrains.annotations.NotNull;
import org.junit.Assert;

/** Base class for rolling upgrade scenarios that use the control utility. */
abstract class AbstractRollingUpgradeControlUtilityTest extends AbstractRollingUpgradeStorageTest {
    /** Executes the control utility against a live server and returns the command result. */
    protected static <T> T control(RollingUpgradeNode ctx, String... args) {
        int port = ctx.node().configuration().getClientConnectorConfiguration().getPort();

        List<String> cmd = new ArrayList<>(List.of(args));

        cmd.addAll(List.of("--port", Integer.toString(port), "--yes"));

        CommandHandler hnd = new CommandHandler(ctx.node().log());

        Assert.assertEquals(cmd.toString(), CommandHandler.EXIT_CODE_OK, hnd.execute(cmd));

        return hnd.getLastOperationResult();
    }

    /**
     * Verifies that partition copies are consistent and that all nodes completed verification.
     * The command can succeed even if it reports conflicts or skips lost or moving partitions.
     *
     * @param res Result of idle verification or a snapshot or dump check.
     * @throws AssertionError If the result is missing or reports conflicts, node errors, lost or moving partitions.
     */
    protected static void checkHashes(IdleVerifyResult res) {
        Assert.assertNotNull(res);
        Assert.assertFalse(res.toString(), res.hasConflicts());
        Assert.assertTrue(res.toString(), F.isEmpty(res.lostPartitions()));

        Assert.assertTrue(String.valueOf(res.exceptions()), F.isEmpty(res.exceptions()));
        Assert.assertTrue(res.toString(), F.isEmpty(res.movingPartitions()));
    }

    /** {@inheritDoc} */
    @Override protected @NotNull Collection<Dependency> getDependencies(String ver) {
        Collection<Dependency> deps = super.getDependencies(ver);

        deps.add(new Dependency("control-utility", "ignite-control-utility", false));

        return deps;
    }
}
