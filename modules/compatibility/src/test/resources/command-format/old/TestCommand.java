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

package org.apache.ignite.internal.management.api;

import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.SystemViewCommandArg;
import org.apache.ignite.internal.management.baseline.BaselineVersionCommandArg;
import org.apache.ignite.internal.management.cache.CacheContentionCommandArg;
import org.apache.ignite.internal.management.cache.CacheIdleVerifyCommandArg;
import org.apache.ignite.internal.management.cache.CacheMetricsCommandArg;
import org.apache.ignite.internal.management.checkpoint.CheckpointCommandArg;
import org.apache.ignite.internal.management.kill.KillScanCommandArg;
import org.apache.ignite.internal.management.meta.MetaDetailsCommand;
import org.apache.ignite.internal.management.meta.MetaDetailsCommandArg;
import org.apache.ignite.internal.management.metric.MetricConfigureHitrateCommandArg;
import org.apache.ignite.internal.management.tx.TxCommandArg;

/** Original commands and argument definitions. */
public class TestCommand extends TestCommands {
    /** */
    public TestCommand() {
        snapshotCommands.register("List", SystemViewCommandArg.class).register("Details", new MetaDetailsCommand());
        snapshotCommands.register("Lists", NoArg.class);
        snapshotCommands.register("Status", NoArg.class);

        rootCollisions.register("Tx", TxCommandArg.class);
        rootCollisions.register("Cache", new Registry()).register("IdleVerify", CacheIdleVerifyCommandArg.class);

        subcommandCollisions.register("Tx", new TxCommand());
        subcommandCollisions.register("Scan", KillScanCommandArg.class);
        subcommandCollisions.register("Cache", new Registry()).register("Metrics", CacheMetricsCommandArg.class);

        argumentChanges.register("Contention", CacheContentionCommandArg.class);
        argumentChanges.register("Checkpoint", CheckpointCommandArg.class);
        argumentChanges.register("Copy", CopyArg.class);

        argumentChanges.register("Details", MetaDetailsCommandArg.class);
        argumentChanges.register("ById", MetaDetailsCommandArg.class);
        argumentChanges.register("Lookup", MetaDetailsCommandArg.class);
        argumentChanges.register("Nodes", NodesArg.class);
        argumentChanges.register("Hosts", TxCommandArg.class);
        argumentChanges.register("Flags", TxCommandArg.class);
        argumentChanges.register("Version", BaselineVersionCommandArg.class);
        argumentChanges.register("BoxedVersion", BaselineVersionCommandArg.class);
        argumentChanges.register("Hitrate", MetricConfigureHitrateCommandArg.class);

        argumentChanges.register("Scan", KillScanCommandArg.class);
        argumentChanges.register("Verify", CacheIdleVerifyCommandArg.class);
        argumentChanges.register("Metrics", CacheMetricsCommandArg.class);
    }

    /** */
    public static class CopyArg extends IgniteDataTransferObject {
        /** */
        @Positional @Argument String source;

        /** */
        @Positional @Argument String destination;

        /** */
        @Positional @Argument(optional = true) int count;
    }

    /** Node selectors can be combined. */
    @ArgumentGroup(value = {"servers", "clients", "nodes"}, optional = true)
    public static class NodesArg extends TxCommandArg {}
}
