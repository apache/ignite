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

package org.apache.ignite.internal.visor;

import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import org.apache.ignite.IgniteIllegalStateException;
import org.apache.ignite.internal.IgnitionEx;
import org.apache.ignite.internal.Order;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.processors.metastorage.persistence.DistributedMetaStorageVersion;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteComponentFeatureSet;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteCoreFeature;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteCoreFeatureSet;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteNodeFeatureSet;
import org.apache.ignite.internal.thread.context.OperationContext;
import org.apache.ignite.internal.thread.context.Scope;
import org.apache.ignite.internal.util.typedef.internal.S;

import static org.apache.ignite.internal.processors.rollingupgrade.RollingUpgradeProcessor.OP_FEATURES_ATTR;

/**
 * Visor tasks argument.
 */
public class VisorTaskArgument<A> extends IgniteDataTransferObject {
    /** */
    private static final long serialVersionUID = 0L;

    /**
     * Magic header used for Management API argument serialization.
     *
     * <p>This value differs from the magic header defined in the parent class because some {@link IgniteDataTransferObject}
     * implementations (for example, {@link DistributedMetaStorageVersion}) are already stored in the PDS, which
     * requires full backward compatibility. A separate magic header is required to distinguish Management API arguments
     * serialized by pre-Rolling Upgrade clients and handle them correctly.</p>
     */
    private static final int MAGIC = 0xBAA55F5E;

    /** */
    transient IgniteNodeFeatureSet cmdInitiatorFeatures = new IgniteNodeFeatureSet(IgniteCoreFeatureSet.local());

    /** Node IDs task should be mapped to. */
    @Order(0)
    List<UUID> nodes;

    /** Task argument. */
    @Order(1)
    A arg;

    /** Debug flag. */
    @Order(2)
    boolean debug;

    /**
     * Default constructor.
     */
    public VisorTaskArgument() {
        // No-op.
    }

    /**
     * Create Visor task argument.
     *
     * @param nodes Node IDs task should be mapped to.
     * @param arg Task argument.
     * @param debug Debug flag.
     */
    public VisorTaskArgument(Collection<UUID> nodes, A arg, boolean debug) {
        assert nodes != null;
        assert !nodes.isEmpty();

        this.nodes = toList(nodes);
        this.arg = arg;
        this.debug = debug;
    }

    /**
     * Create Visor task argument with nodes, but without actual argument.
     *
     * @param nodes Node IDs task should be mapped to.
     * @param debug Debug flag.
     */
    public VisorTaskArgument(Collection<UUID> nodes, boolean debug) {
        this(nodes, null, debug);
    }

    /**
     * Create Visor task argument.
     *
     * @param node Node ID task should be mapped to.
     * @param arg Task argument.
     * @param debug Debug flag.
     */
    public VisorTaskArgument(UUID node, A arg, boolean debug) {
        this(Collections.singletonList(node), arg, debug);
    }

    /**
     * Create Visor task argument with nodes, but without actual argument.
     *
     * @param node Node ID task should be mapped to.
     * @param debug Debug flag.
     */
    public VisorTaskArgument(UUID node, boolean debug) {
        this(node, null, debug);
    }

    /** */
    public IgniteNodeFeatureSet initiatorFeatures() {
        return cmdInitiatorFeatures;
    }

    /**
     * @return Node IDs task should be mapped to.
     */
    public List<UUID> getNodes() {
        return nodes;
    }

    /**
     * @return Task argument.
     */
    public A getArgument() {
        return arg;
    }

    /**
     * @return Debug flag.
     */
    public boolean isDebug() {
        return debug;
    }

    /** {@inheritDoc} */
    @Override public void writeExternal(ObjectOutput out) throws IOException {
        out.writeInt(MAGIC);

        cmdInitiatorFeatures.componentFeatures(IgniteCoreFeature.COMPONENT_NAME).writeExternal(out);

        try (Scope ignored = OperationContext.set(OP_FEATURES_ATTR, cmdInitiatorFeatures)) {
            writeIgniteDataTransferObject(out);
        }
    }

    /** {@inheritDoc} */
    @Override public void readExternal(ObjectInput in) throws IOException, ClassNotFoundException {
        int hdr = in.readInt();

        if ((hdr & MAGIC) != MAGIC) {
            throw new IOException("Failed to deserialize the Ignite Management API command argument. Unexpected Ignite" +
                " DTO message header. The input stream is malformed or was generated by an incompatible Ignite version" +
                " [actual=" + Integer.toHexString(hdr) +
                ", expected=" + Integer.toHexString(MAGIC) + ']'
            );
        }

        IgniteCoreFeatureSet initiatorCoreFeatures = new IgniteCoreFeatureSet();
        initiatorCoreFeatures.readExternal(in);

        IgniteComponentFeatureSet locCoreFeatures = localCoreFeatures();

        if (!initiatorCoreFeatures.isUpgradableTo(locCoreFeatures)) {
            throw new IOException("Failed to deserialize the Ignite Management API command argument. The data was" +
                " serialized by an incompatible Ignite version" +
                " [remoteVersion=" + initiatorCoreFeatures.version() +
                ", localVersion=" + locCoreFeatures.version() + ']'
            );
        }

        cmdInitiatorFeatures = new IgniteNodeFeatureSet(initiatorCoreFeatures);

        try (Scope ignored = OperationContext.set(OP_FEATURES_ATTR, cmdInitiatorFeatures)) {
            readIgniteDataTransferObject(in);
        }
    }

    /** */
    private static IgniteComponentFeatureSet localCoreFeatures() {
        try {
            return IgnitionEx.localIgnite().context().localNodeFeatures().componentFeatures(IgniteCoreFeature.COMPONENT_NAME);
        }
        catch (IllegalArgumentException | IgniteIllegalStateException ignored) {
            return IgniteCoreFeatureSet.local();
        }
    }

    /** {@inheritDoc} */
    @Override public String toString() {
        return S.toString(VisorTaskArgument.class, this);
    }
}
