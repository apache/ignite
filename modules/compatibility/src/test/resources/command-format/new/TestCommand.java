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

import java.util.UUID;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.management.baseline.BaselineAutoAdjustCommand;
import org.apache.ignite.internal.management.baseline.BaselineCommand.BaselineTaskArg;
import org.apache.ignite.internal.management.baseline.BaselineVersionCommandArg;
import org.apache.ignite.internal.management.cache.CacheIdleVerifyCommandArg;
import org.apache.ignite.internal.management.cache.CacheMetricsCommandArg;
import org.apache.ignite.internal.management.kill.KillScanCommandArg;
import org.apache.ignite.internal.management.meta.MetaDetailsCommandArg;
import org.apache.ignite.internal.management.metric.MetricConfigureHitrateCommandArg;
import org.apache.ignite.internal.management.tx.TxCommandArg;
import org.apache.ignite.lang.IgniteExperimental;

/** Updated commands and argument definitions. */
public class TestCommand extends TestCommands {
    /** */
    public TestCommand() {
        snapshotCommands.register("Status", new StatusCommand());

        rootCollisions.register("Tx", TxCommandArg.class);
        rootCollisions.register("Cache", new Registry()).register("IdleVerify", CacheIdleVerifyCommandArg.class);
        rootCollisions.register("Limit", NoArg.class);
        rootCollisions.register("MinSize", new Registry()).register("List", NoArg.class);
        rootCollisions.register("Limits", NoArg.class);

        Registry tx = subcommandCollisions.register("Tx", new TxCommand());

        tx.register("Limit", NoArg.class);
        tx.register("Info", NoArg.class); // A prefixed subcommand cannot be a value of --label.
        subcommandCollisions.register("Scan", KillScanCommandArg.class).register("List", NoArg.class);

        Registry cache = subcommandCollisions.register("Cache", new Registry());
        Registry metrics = cache.register("Metrics", CacheMetricsCommandArg.class);

        metrics.register("Enable", new Registry()).register("List", NoArg.class);
        metrics.register("ListItems", NoArg.class);

        argumentChanges.register("Contention", ContentionArg.class);
        argumentChanges.register("Checkpoint", CheckpointArg.class);
        argumentChanges.register("Copy", CopyArg.class);

        argumentChanges.register("Details", DetailsArg.class);
        argumentChanges.register("ById", ByIdArg.class);
        argumentChanges.register("Lookup", LookupArg.class);
        argumentChanges.register("Nodes", TxCommandArg.class);
        argumentChanges.register("Hosts", NodesWithHostsArg.class);
        argumentChanges.register("Flags", FlagsArg.class);
        argumentChanges.register("Version", VersionArg.class);
        argumentChanges.register("BoxedVersion", BoxedVersionArg.class);
        argumentChanges.register("Hitrate", HitrateArg.class);

        argumentChanges.register("Scan", ScanArg.class);
        argumentChanges.register("Verify", VerifyArg.class);
        argumentChanges.register("Metrics", MetricsArg.class);
    }

    /** */
    @IgniteExperimental
    @CliSubcommandsWithPrefix
    private static class StatusCommand extends ExecutableCommand {
        /** */
        StatusCommand() {
            super(NoArg.class);

            register("AutoAdjust", new BaselineAutoAdjustCommand());
        }
    }

    /** Widens the queue size and adds an optional count and flag. */
    public static class ContentionArg extends IgniteDataTransferObject {
        /** */
        @Positional @Argument(optional = true) long queueSize;

        /** */
        @Positional @Argument(optional = true) UUID nodeId;

        /** */
        @Positional @Argument(optional = true) int maxPrint;

        /** */
        @Positional @Argument(optional = true) int count;

        /** */
        @Argument(optional = true) boolean dryRun;
    }

    /** */
    public static class CheckpointArg extends IgniteDataTransferObject {
        /** */
        @Argument String reason;

        /** */
        @Argument(optional = true) int timeout;

        /** */
        @Argument boolean force;
    }

    /** Swaps source and destination and drops count. */
    public static class CopyArg extends IgniteDataTransferObject {
        /** */
        @Positional @Argument String destination;

        /** */
        @Positional @Argument String source;
    }

    /** The name alone no longer satisfies the group. */
    @ArgumentGroup(value = "typeId", optional = false)
    public static class DetailsArg extends MetaDetailsCommandArg {}

    /** Mandatory type ID outside a group. */
    public static class ByIdArg extends IgniteDataTransferObject {
        /** */
        @Argument(javaStyleName = true) int typeId;

        /** */
        @Argument(optional = true, javaStyleName = true) String typeName;
    }

    /** Type ID 1 now counts as absent. */
    @ArgumentGroup(value = {"typeId", "typeName"}, onlyOneOf = true, optional = false)
    public static class LookupArg extends MetaDetailsCommandArg {
        /** */
        public LookupArg() {
            typeId(1);
        }
    }

    /** */
    @ArgumentGroup(value = {"servers", "clients", "nodes", "hosts"}, optional = true, onlyOneOf = true)
    public static class NodesWithHostsArg extends TxCommandArg {
        /** */
        @Argument String[] hosts;
    }

    /** The omitted flag becomes false, distinct from its null default. */
    @ArgumentGroup(value = {"servers", "clients", "nodes", "remote"}, onlyOneOf = true, optional = true)
    public static class FlagsArg extends TxCommandArg {
        /** */
        @Argument Boolean remote;

        /** */
        public Boolean remote() {
            return remote;
        }
    }

    /** Zero matches the primitive default. */
    @ArgumentGroup(value = "topologyVersion", optional = false)
    public static class VersionArg extends BaselineVersionCommandArg {}

    /** Zero satisfies the group because the boxed version defaults to null. */
    @ArgumentGroup(value = {"topologyVersion", "latest"}, optional = false, onlyOneOf = true)
    public static class BoxedVersionArg extends BaselineTaskArg {
        /** */
        @Positional @Argument Long topologyVersion;

        /** */
        @Argument boolean latest;

        /** */
        public Long topologyVersion() {
            return topologyVersion;
        }

        /** */
        public boolean latest() {
            return latest;
        }
    }

    /** The metric name satisfies the group even when the interval is zero. */
    @ArgumentGroup(value = {"name", "newRateTimeInterval"}, optional = false)
    public static class HitrateArg extends MetricConfigureHitrateCommandArg {}

    /** */
    public static class ScanArg extends KillScanCommandArg {
        /** */
        @Argument(optional = true) boolean dryRun;
    }

    /** */
    public static class VerifyArg extends CacheIdleVerifyCommandArg {
        /** */
        @Argument(optional = true) boolean dryRun;
    }

    /** An unprefixed option can match the positional enum. */
    @ArgumentGroup(value = {"caches", "allCaches"}, onlyOneOf = true, optional = false)
    public static class MetricsArg extends CacheMetricsCommandArg {
        /** */
        @Argument(optional = true, withoutPrefix = true) boolean enable;
    }
}
