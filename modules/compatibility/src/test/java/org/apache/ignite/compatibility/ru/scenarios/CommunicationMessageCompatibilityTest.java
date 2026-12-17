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

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.ignite.internal.MessageSerializationContext;
import org.apache.ignite.internal.direct.DirectMessageReader;
import org.apache.ignite.internal.direct.DirectMessageWriter;
import org.apache.ignite.internal.direct.IgniteMessageSerializationContext;
import org.apache.ignite.internal.managers.communication.IgniteMessageFactoryImpl;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteNodeFeatureSet;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.marshaller.Marshallers;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.junit.Assert;
import org.junit.Test;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.IN_MEMORY;

/** Direct serialization of all registered communication and discovery messages. */
public class CommunicationMessageCompatibilityTest extends AbstractWireCompatibilityTest {
    /** Read the source build's messages with the target build. */
    @Test
    public void testSourceToTarget() throws Exception {
        checkMessages(false);
    }

    /** Read the target build's messages with the source build. */
    @Test
    public void testTargetToSource() throws Exception {
        checkMessages(true);
    }

    /** Obtain the actual peer features before writing, including for builds with identical version strings. */
    private void checkMessages(boolean reverse) throws Exception {
        String peer = runIsolated(new RollingUpgradeConfig(IN_MEMORY), !reverse, true, ctx ->
            Base64.getEncoder().encodeToString(Marshallers.jdk().marshal(ctx.node().context().localNodeFeatures())));

        transfer(reverse, (ctx, dir, write) -> exchange(ctx, dir, write, peer));
    }

    /** @return Number of direct types exchanged. */
    private static int exchange(RollingUpgradeNode ctx, Path dir, boolean write, String peer) throws Exception {
        IgniteMessageFactoryImpl<?, ?> factory = (IgniteMessageFactoryImpl<?, ?>)ctx.node().context().messageFactory();
        IgniteNodeFeatureSet loc = ctx.node().context().localNodeFeatures();
        IgniteNodeFeatureSet rmt = Marshallers.jdk().unmarshal(Base64.getDecoder().decode(peer), null);
        Map<Short, T2<byte[], String>> data = write ? new LinkedHashMap<>() : load(dir);
        List<String> errors = new ArrayList<>();

        if (write) {
            Files.write(dir.resolve("features"), Marshallers.jdk().marshal(loc));

            for (short type : factory.registeredDirectTypes())
                data.put(type, null);
        }
        else
            rmt = Marshallers.jdk().unmarshal(Files.readAllBytes(dir.resolve("features")), null);

        MessageSerializationContext schema = IgniteMessageSerializationContext.buildForPeers(loc, rmt);
        ByteBuffer buf = ByteBuffer.allocate(1 << 20);

        for (short type : data.keySet()) {
            try {
                if (write) {
                    Message msg = factory.create(type);
                    String expected = fields(msg, true, schema);

                    data.put(type, new T2<>(encode(msg, factory, schema, buf), expected));
                }
                else {
                    T2<byte[], String> entry = data.get(type);
                    ByteBuffer bytes = ByteBuffer.wrap(entry.get1());
                    DirectMessageReader reader = new DirectMessageReader(factory, ctx.node().context().cacheObjects());

                    reader.setBuffer(bytes);

                    Message msg = reader.readMessage(false, schema);

                    assertNotNull(msg);
                    assertEquals(type, msg.directType());
                    assertEquals("Unread bytes", 0, bytes.remaining());
                    assertEquals(entry.get2(), fields(msg, false, schema));
                    Assert.assertArrayEquals("Forwarded message " + type, entry.get1(), encode(msg, factory, schema, buf));
                }
            }
            catch (Exception | AssertionError e) {
                errors.add(type + ": " + e);
            }
        }

        verify(errors, data.size());

        if (write)
            save(dir, data);

        return data.size();
    }

    /** Re-encoding must retain the raw suffix, including fields unknown to the reader. */
    private static byte[] encode(Message msg, IgniteMessageFactoryImpl<?, ?> factory, MessageSerializationContext schema, ByteBuffer buf) {
        DirectMessageWriter writer = new DirectMessageWriter(factory);

        writer.setBuffer(buf.clear());
        assertTrue(writer.writeMessage(msg, false, schema));

        return Arrays.copyOf(buf.array(), buf.position());
    }
}
