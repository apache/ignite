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
        commands.register("List", SystemViewCommandArg.class).register("Details", new MetaDetailsCommand());
        commands.register("Lists", NoArg.class);
        commands.register("Status", NoArg.class);

        rootCommands.register("Tx", TxCommandArg.class);
        rootCommands.register("Cache", new Registry()).register("IdleVerify", CacheIdleVerifyCommandArg.class);

        subcommands.register("Tx", new TxCommand());
        subcommands.register("Scan", KillScanCommandArg.class);
        subcommands.register("Cache", new Registry()).register("Metrics", CacheMetricsCommandArg.class);

        arguments.register("Contention", CacheContentionCommandArg.class);
        arguments.register("Checkpoint", CheckpointCommandArg.class);
        arguments.register("Copy", CopyArg.class);

        arguments.register("Details", MetaDetailsCommandArg.class);
        arguments.register("ById", MetaDetailsCommandArg.class);
        arguments.register("Lookup", MetaDetailsCommandArg.class);
        arguments.register("Nodes", NodesArg.class);
        arguments.register("Hosts", TxCommandArg.class);
        arguments.register("Flags", TxCommandArg.class);
        arguments.register("Version", BaselineVersionCommandArg.class);
        arguments.register("BoxedVersion", BaselineVersionCommandArg.class);
        arguments.register("Hitrate", MetricConfigureHitrateCommandArg.class);

        arguments.register("Scan", KillScanCommandArg.class);
        arguments.register("Verify", CacheIdleVerifyCommandArg.class);
        arguments.register("Metrics", CacheMetricsCommandArg.class);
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
