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

package org.apache.ignite.compatibility.messages;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.StringJoiner;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.IgniteInterruptedException;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.compatibility.RollingUpgradeTestVersions;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.GridKernalContext;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.managers.communication.GridIoMessage;
import org.apache.ignite.internal.managers.communication.IgniteMessageFactoryImpl;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GroupPartitionIdPair;
import org.apache.ignite.internal.processors.query.h2.twostep.messages.GridQueryNextPageResponse;
import org.apache.ignite.lang.IgniteInClosure;
import org.apache.ignite.lang.IgniteRunnable;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.ignite.internal.managers.communication.GridIoPolicy.PUBLIC_POOL;

/** Checks messages sent between old and current Ignite versions. */
@RunWith(Parameterized.class)
public class MessagesCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** */
    private static final String TOPIC = MessagesCompatibilityTest.class.getName();

    /**
     * Messages that are not checked.
     *
     * <p>Warning: add only messages that cannot affect Rolling Upgrade.</p>
     */
    private static final Set<String> EXCLUDED_MESSAGE_CLASSES = Set.of(
        "org.apache.ignite.spi.discovery.SerializableDataBagItemWrapper", // IGNITE-28988
        "org.apache.ignite.internal.processors.cache.distributed.GridDistributedTxFinishRequest", // IGNITE-29435
        "org.apache.ignite.internal.processors.cache.distributed.GridDistributedTxFinishResponse", // IGNITE-29435
        "org.apache.ignite.internal.processors.cache.distributed.GridDistributedTxPrepareRequest", // IGNITE-29435
        "org.apache.ignite.internal.processors.cache.distributed.GridDistributedTxPrepareResponse", // IGNITE-29435
        "org.apache.ignite.internal.processors.cache.distributed.GridDistributedLockRequest", // IGNITE-29435
        "org.apache.ignite.internal.processors.cache.distributed.GridDistributedLockResponse" // IGNITE-29435
    );

    /** Marks test wrappers. */
    private static final long WRAPPER_MAGIC = 1234567890123456789L;

    /** Group ID of the marker after each test message. */
    private static final int MARKER_MAGIC = -987654321;

    /** Old Ignite version. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Old versions used by the test. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return RollingUpgradeTestVersions.versions();
    }

    /** {@inheritDoc} */
    @Nullable @Override protected String getRepositoryUrl(String igniteVer) {
        return RollingUpgradeTestVersions.repositoryUrl(igniteVer);
    }

    /** {@inheritDoc} */
    @Override protected Collection<Dependency> getDependencies(String igniteVer) {
        Collection<Dependency> deps = super.getDependencies(igniteVer);

        deps.add(new Dependency("indexing", "ignite-indexing", false));

        return deps;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /**
     * The closure is serialized for the old node, so it must not capture the test instance.
     *
     * @return Configuration closure for both nodes.
     */
    protected IgniteInClosure<IgniteConfiguration> configurator() {
        return MessagesCompatibilityTest::configure;
    }

    /** Sets the same network options on both nodes. */
    private static void configure(IgniteConfiguration cfg) {
        cfg.setLocalHost("127.0.0.1")
            .setClientConnectorConfiguration(null)
            .setCommunicationSpi(new MessageCompatibilityCommunicationSpi())
            .setDiscoverySpi(new TcpDiscoverySpi().setIpFinder(
                new TcpDiscoveryVmIpFinder().setAddresses(List.of("127.0.0.1:47500..47509"))));
    }

    /** Checks that the current version can read messages from the old version. */
    @Test
    public void testOldMessagesReadByCurrentVersion() throws Exception {
        IgniteInClosure<IgniteConfiguration> cfg = configurator();

        IgniteEx cur = startGrid(0, cfg::apply);

        startGrid(1, oldVer, cfg, MessagesCompatibilityTest::sendMessagesToNewNode);

        validateMessageBatch(receive(cur));
    }

    /** Checks that the old version can read messages from the current version. */
    @Test
    public void testCurrentMessagesReadByOldVersion() throws Exception {
        IgniteInClosure<IgniteConfiguration> cfg = configurator();

        IgniteEx cur = startGrid(0, cfg::apply);

        startGrid(1, oldVer, cfg, MessagesCompatibilityTest::receiveMessagesFromNewNode);

        String catalog = receive(cur).retryCause();

        send(cur, createMessageBatch(cur.context(), catalog));

        receive(cur);
    }

    /** Builds a list of messages from the local message factory. */
    private static String createMessageCatalog(GridKernalContext ctx) {
        IgniteMessageFactoryImpl<?, ?> factory = (IgniteMessageFactoryImpl<?, ?>)ctx.messageFactory();

        StringJoiner catalog = new StringJoiner("\n");

        for (short type : factory.registeredDirectTypes()) {
            String cls = factory.create(type).getClass().getName();

            if (!EXCLUDED_MESSAGE_CLASSES.contains(cls))
                catalog.add(type + " " + cls);
        }

        return catalog.toString();
    }

    /** Creates a batch with a marker after each message. */
    private static Message createMessageBatch(GridKernalContext ctx, String catalog) {
        String[] entries = catalog.split("\n");
        List<Message> msgs = new ArrayList<>(entries.length * 2);

        for (int i = 0; i < entries.length; i++) {
            msgs.add(ctx.messageFactory().create(type(entries[i])));
            msgs.add(new GroupPartitionIdPair(MARKER_MAGIC, i));
        }

        return wrapper(msgs, catalog);
    }

    /** Checks a received batch and its markers. */
    private static void validateMessageBatch(GridQueryNextPageResponse wrapper) {
        String[] entries = wrapper.retryCause().split("\n");
        Collection<Message> vals = wrapper.values();

        assertNotNull(vals);
        assertEquals("Unexpected number of messages", entries.length * 2, vals.size());

        Iterator<Message> it = vals.iterator();

        for (int i = 0; i < entries.length; i++) {
            short type = type(entries[i]);
            String cls = className(entries[i]);
            Message msg = it.next();

            assertNotNull("Message is not registered [directType=" + type + ']', msg);
            assertEquals("Unexpected class [directType=" + type + ']', cls, msg.getClass().getName());

            assertEquals("Invalid marker [index=" + i + ']',
                new GroupPartitionIdPair(MARKER_MAGIC, i), it.next());
        }
    }

    /** Returns the direct type from a catalog entry. */
    private static short type(String entry) {
        int separator = entry.indexOf(' ');

        return Short.parseShort(entry.substring(0, separator));
    }

    /** Returns the class name from a catalog entry. */
    private static String className(String entry) {
        return entry.substring(entry.indexOf(' ') + 1);
    }

    /** Creates a test wrapper. */
    private static Message wrapper(Collection<Message> msgs, @Nullable String text) {
        GridQueryNextPageResponse wrapper = new GridQueryNextPageResponse(
            WRAPPER_MAGIC, 0, 0, 0, 0, 1, msgs, null, true
        );

        wrapper.retryCause(text);

        return wrapper;
    }

    /** Sends a test wrapper to the other node. */
    private static void send(IgniteEx ignite, Message wrapper) {
        ClusterNode remote = ignite.cluster().forRemotes().node();

        assertNotNull("Remote node is not in topology", remote);

        try {
            ignite.context().io().sendToCustomTopic(remote, TOPIC, wrapper, PUBLIC_POOL);
        }
        catch (IgniteCheckedException e) {
            throw new IgniteException("Failed to send compatibility message", e);
        }
    }

    /** Waits for the next test wrapper. */
    private static GridQueryNextPageResponse receive(Ignite ignite) {
        MessageCompatibilityCommunicationSpi spi = (MessageCompatibilityCommunicationSpi)ignite.configuration().getCommunicationSpi();

        try {
            GridQueryNextPageResponse wrapper = spi.msgs.poll(30, SECONDS);

            assertNotNull("Timed out waiting for a message. Check the remote node log.", wrapper);
            assertTrue("Invalid wrapper last flag", wrapper.last());

            return wrapper;
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();

            throw new IgniteInterruptedException(e);
        }
    }

    /** Sends messages from the old node to the current node. */
    private static void sendMessagesToNewNode(Ignite ignite) {
        IgniteEx old = (IgniteEx)ignite;

        send(old, createMessageBatch(old.context(), createMessageCatalog(old.context())));
    }

    /** Checks current messages on the old node. */
    private static void receiveMessagesFromNewNode(Ignite ignite) {
        IgniteEx old = (IgniteEx)ignite;

        send(old, wrapper(List.of(), createMessageCatalog(old.context())));

        validateMessageBatch(receive(old));

        send(old, wrapper(List.of(), null));
    }

    /** Reads test messages after wire deserialization and before payload unmarshalling. */
    private static class MessageCompatibilityCommunicationSpi extends TcpCommunicationSpi {
        /** Test wrappers in arrival order. */
        private final BlockingQueue<GridQueryNextPageResponse> msgs = new LinkedBlockingQueue<>();

        /** {@inheritDoc} */
        @Override protected void notifyListener(UUID sndId, Message msg, IgniteRunnable msgC) {
            if (!(msg instanceof GridIoMessage ioMsg)
                || !(ioMsg.message() instanceof GridQueryNextPageResponse wrapper)
                || wrapper.queryRequestId() != WRAPPER_MAGIC) {
                super.notifyListener(sndId, msg, msgC);

                return;
            }

            try {
                msgs.add(wrapper);
            }
            finally {
                msgC.run();
            }
        }
    }
}
