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
import java.util.Base64;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterNode;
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
import org.apache.ignite.plugin.extensions.communication.MessageFactory;
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi;
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi;
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.compatibility.IgniteReleasedVersion.since;
import static org.apache.ignite.internal.managers.communication.GridIoPolicy.PUBLIC_POOL;

/** Checks messages sent between old and current Ignite versions. */
@RunWith(Parameterized.class)
public class MessageFieldValuesCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** */
    private static final String TOPIC = MessageFieldValuesCompatibilityTest.class.getName();

    /**
     * Messages that are not checked.
     *
     * <p>Warning: add only messages that cannot affect Rolling Upgrade.</p>
     */
    private static final Set<String> EXCLUDED_MESSAGE_CLASSES = Set.of(
        "org.apache.ignite.spi.discovery.SerializableDataBagItemWrapper"
    );

    /** Marks test wrappers. */
    private static final long WRAPPER_MAGIC = 1234567890123456789L;

    /** Marks checksum messages. */
    private static final int CHECKSUM_MAGIC = -987654321;

    /** The receiver is ready. */
    private static final int READY = 0;

    /** Contains the message catalog. */
    private static final int CATALOG = 1;

    /** Contains test messages. */
    private static final int DATA = 2;

    /** Marks the end of the test. */
    private static final int DONE = 3;

    /** Reports a test error. */
    private static final int ERROR = 4;

    /** Old Ignite version. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Old versions used by the test. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return since(VER_2_18_0);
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
        startGrid(1, oldVer,
            MessageFieldValuesCompatibilityTest::configure,
            new SendOldMessages());

        IgniteEx cur = startGrid(0, MessageFieldValuesCompatibilityTest::configure);
        ClusterNode oldNode = cur.cluster().forRemotes().node();
        CompletableFuture<Void> done = new CompletableFuture<>();

        assertNotNull("Old node is not in topology", oldNode);

        communicationSpi(cur).configure(cur, (sndId, wrapper) -> {
            validateData(cur, sndId, wrapper);
            done.complete(null);
        }, done::completeExceptionally);

        send(cur.context(), oldNode.id(), wrapper(READY, List.of(), null));

        done.get(getTestTimeout(), MILLISECONDS);
    }

    /** Checks that the old version can read messages from the current version. */
    @Test
    public void testCurrentMessagesReadByOldVersion() throws Exception {
        startGrid(1, oldVer,
            MessageFieldValuesCompatibilityTest::configure,
            new ReceiveCurrentMessages());

        IgniteEx cur = startGrid(0, MessageFieldValuesCompatibilityTest::configure);
        ClusterNode oldNode = cur.cluster().forRemotes().node();
        CompletableFuture<Void> done = new CompletableFuture<>();

        assertNotNull("Old node is not in topology", oldNode);

        communicationSpi(cur).configure(cur, (sndId, wrapper) -> {
            switch (wrapper.segmentId()) {
                case CATALOG:
                    send(cur.context(), sndId, createMessageBatch(cur, sndId,
                        wrapper.retryCause() /* Old catalog. */));

                    break;

                case DONE:
                    done.complete(null);

                    break;

                default:
                    throw new AssertionError("Unexpected protocol message kind: " + wrapper.segmentId());
            }
        }, done::completeExceptionally);

        send(cur.context(), oldNode.id(), wrapper(READY, List.of(), null));

        done.get(getTestTimeout(), MILLISECONDS);
    }

    /** Builds a list of messages from the local message factory. */
    private static String localCatalog(GridKernalContext ctx) {
        MessageFactory<Message> factory = ctx.io().messageFactory();
        short[] types = ((IgniteMessageFactoryImpl<?, ?>)factory).registeredDirectTypes();

        return IntStream.range(0, types.length)
            .mapToObj(i -> factory.create(types[i]))
            .filter(msg -> !EXCLUDED_MESSAGE_CLASSES.contains(msg.getClass().getName()))
            .map(msg -> msg.directType() + " " + msg.getClass().getName())
            .collect(Collectors.joining("\n"));
    }

    /** Creates a batch with a checksum after each message. */
    private static Message createMessageBatch(IgniteEx ignite, UUID rmtId, String catalog) {
        GridKernalContext ctx = ignite.context();
        MessageFactory<Message> factory = ctx.io().messageFactory();
        String[] entries = catalogEntries(catalog);
        List<Message> msgs = new ArrayList<>(entries.length * 2);
        StringBuilder snapshots = new StringBuilder();
        ClusterNode rmtNode = ignite.cluster().node(rmtId);

        assertNotNull("Remote node is not in topology", rmtNode);

        Object serializationCtx = MessageFieldValues.peerContext(ignite, rmtNode);

        for (int i = 0; i < entries.length; i++) {
            short type = type(entries[i]);
            String cls = className(entries[i]);
            Message msg = factory.create(type);
            Message testMsg = factory.create(type);

            checkClass(msg, type, cls);
            checkClass(testMsg, type, cls);

            if (snapshots.length() > 0)
                snapshots.append('\n');

            String snapshot = MessageFieldValues.initializeAndSnapshot(factory, testMsg, serializationCtx);
            byte[] bytes = MessageFieldValues.serialize(factory, testMsg, serializationCtx);

            snapshots.append(type).append(' ').append(cls).append(' ')
                .append(Base64.getEncoder().encodeToString(snapshot.getBytes(UTF_8))).append(' ')
                .append(Base64.getEncoder().encodeToString(bytes));

            msgs.add(msg);
            msgs.add(new GroupPartitionIdPair(CHECKSUM_MAGIC, i));
        }

        return wrapper(DATA, msgs, snapshots.toString());
    }

    /** Checks a received batch and its checksums. */
    private static void validateData(IgniteEx ignite, UUID rmtId, GridQueryNextPageResponse wrapper) {
        String[] entries = catalogEntries(wrapper.retryCause());
        Collection<Message> vals = wrapper.values();
        MessageFactory<Message> factory = ignite.context().io().messageFactory();
        ClusterNode rmtNode = ignite.cluster().node(rmtId);

        assertNotNull("Remote node is not in topology", rmtNode);

        Object serializationCtx = MessageFieldValues.peerContext(ignite, rmtNode);

        assertTrue("Data size mismatch [classes=" + entries.length + ", values=" +
                (vals == null ? null : vals.size()) + ']',
            vals != null && vals.size() == entries.length * 2);

        Iterator<Message> it = vals.iterator();

        for (int i = 0; i < entries.length; i++) {
            short type = type(entries[i]);
            String cls = className(entries[i]);
            Message msg = it.next();
            Message restored = MessageFieldValues.deserialize(factory, serializedMessage(entries[i]), serializationCtx);

            checkClass(msg, type, cls);
            checkClass(restored, type, cls);
            MessageFieldValues.checkSnapshot(snapshot(entries[i]), restored);
            checkChecksum(it.next(), i);
        }
    }

    /** Checks the class registered for a direct type. */
    private static void checkClass(Message msg, short type, String expCls) {
        assertNotNull("Message is not registered [directType=" + type + ']', msg);
        assertEquals("Unexpected class [directType=" + type + ']', expCls, msg.getClass().getName());
    }

    /** Checks the checksum after a message. */
    private static void checkChecksum(Message msg, int idx) {
        assertTrue("Unexpected checksum [index=" + idx + ", message=" + msg + ']', msg instanceof GroupPartitionIdPair);

        GroupPartitionIdPair checksum = (GroupPartitionIdPair)msg;

        assertEquals("Invalid checksum marker [index=" + idx + ']', CHECKSUM_MAGIC, checksum.groupId());
        assertEquals("Checksum index does not match message index", idx, checksum.partitionId());
    }

    /** Splits a message catalog into entries. */
    private static String[] catalogEntries(String catalog) {
        return catalog.split("\n", -1);
    }

    /** Returns the direct type from a catalog entry. */
    private static short type(String entry) {
        int separator = entry.indexOf(' ');

        return Short.parseShort(entry.substring(0, separator));
    }

    /** Returns the class name from a catalog entry. */
    private static String className(String entry) {
        int start = entry.indexOf(' ') + 1;
        int end = entry.indexOf(' ', start);

        return end < 0 ? entry.substring(start) : entry.substring(start, end);
    }

    /** Returns the expected field values from a data entry. */
    private static String snapshot(String entry) {
        int start = nthSeparator(entry, 2) + 1;
        int end = nthSeparator(entry, 3);

        assertTrue("Field snapshot is missing [entry=" + entry + ']', start > 0 && end > start);

        return new String(Base64.getDecoder().decode(entry.substring(start, end)), UTF_8);
    }

    /** Returns serialized message bytes from a data entry. */
    private static byte[] serializedMessage(String entry) {
        int start = nthSeparator(entry, 3) + 1;

        assertTrue("Serialized message is missing [entry=" + entry + ']', start > 0);

        return Base64.getDecoder().decode(entry.substring(start));
    }

    /** Returns the index of a one-based space separator. */
    private static int nthSeparator(String str, int separator) {
        int idx = -1;

        for (int i = 0; i < separator; i++)
            idx = str.indexOf(' ', idx + 1);

        return idx;
    }

    /** Creates a test wrapper. */
    private static Message wrapper(
        int kind,
        Collection<Message> msgs,
        @Nullable String text
    ) {
        GridQueryNextPageResponse wrapper = new GridQueryNextPageResponse(
            WRAPPER_MAGIC, kind, 0, 0, 0, 1, msgs, null, true
        );

        wrapper.retryCause(text);

        return wrapper;
    }

    /** Sends a test wrapper. */
    private static void send(GridKernalContext ctx, UUID nodeId, Message wrapper) {
        try {
            ctx.io().sendToCustomTopic(nodeId, TOPIC, wrapper, PUBLIC_POOL);
        }
        catch (Exception e) {
            throw new IgniteException("Failed to send compatibility message", e);
        }
    }

    /** Returns the communication SPI used by this test. */
    private static MessageCompatibilityCommunicationSpi communicationSpi(Ignite ignite) {
        return (MessageCompatibilityCommunicationSpi)ignite.configuration().getCommunicationSpi();
    }

    /** Sends messages from the old node to the current node. */
    private static class SendOldMessages implements IgniteInClosure<Ignite> {
        /** {@inheritDoc} */
        @Override public void apply(Ignite ignite) {
            IgniteEx old = (IgniteEx)ignite;
            GridKernalContext ctx = old.context();
            String catalog = localCatalog(ctx);

            communicationSpi(old).configure(old,
                (sndId, ignored) -> send(ctx, sndId, createMessageBatch(old, sndId, catalog)),
                e -> old.log().error("Message compatibility exchange failed", e));
        }
    }

    /** Checks current messages on the old node. */
    private static class ReceiveCurrentMessages implements IgniteInClosure<Ignite> {
        /** {@inheritDoc} */
        @Override public void apply(Ignite ignite) {
            IgniteEx old = (IgniteEx)ignite;

            communicationSpi(old).configure(old, (sndId, wrapper) -> {
                switch (wrapper.segmentId()) {
                    case READY:
                        send(old.context(), sndId, wrapper(CATALOG, List.of(), localCatalog(old.context())));

                        break;

                    case DATA:
                        validateData(old, sndId, wrapper);
                        send(old.context(), sndId, wrapper(DONE, List.of(), null));

                        break;

                    default:
                        throw new AssertionError("Unexpected protocol message kind: " + wrapper.segmentId());
                }
            }, e -> old.log().error("Message compatibility exchange failed", e));
        }
    }

    /** Reads test messages after wire deserialization and before normal message handling. */
    private static class MessageCompatibilityCommunicationSpi extends TcpCommunicationSpi {
        /** Local context. */
        private volatile GridKernalContext ctx;

        /** Handles test messages. */
        private volatile BiConsumer<UUID, GridQueryNextPageResponse> hnd;

        /** Handles test errors. */
        private volatile Consumer<Throwable> errHnd;

        /** Sets handlers after the local node starts. */
        void configure(
            IgniteEx ignite,
            BiConsumer<UUID, GridQueryNextPageResponse> hnd,
            Consumer<Throwable> errHnd
        ) {
            ctx = ignite.context();
            this.hnd = hnd;
            this.errHnd = errHnd;
        }

        /** {@inheritDoc} */
        @Override protected void notifyListener(UUID sndId, Message msg, IgniteRunnable msgC) {
            if (!(msg instanceof GridIoMessage)
                || !(((GridIoMessage)msg).message() instanceof GridQueryNextPageResponse wrapper)
                || wrapper.queryRequestId() != WRAPPER_MAGIC) {
                super.notifyListener(sndId, msg, msgC);

                return;
            }

            try {
                assertTrue("Invalid wrapper last flag", wrapper.last());

                if (wrapper.segmentId() == ERROR) {
                    errHnd.accept(new AssertionError("Remote version failed: " + wrapper.retryCause()));

                    return;
                }

                hnd.accept(sndId, wrapper);
            }
            catch (AssertionError | RuntimeException e) {
                errHnd.accept(e);

                send(ctx, sndId, wrapper(ERROR, List.of(), e.toString()));
            }
            finally {
                msgC.run();
            }
        }
    }
}
