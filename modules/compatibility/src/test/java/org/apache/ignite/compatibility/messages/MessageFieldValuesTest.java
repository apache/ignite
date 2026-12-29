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

import org.apache.ignite.internal.CoreMessagesProvider;
import org.apache.ignite.internal.managers.communication.IgniteMessageFactoryImpl;
import org.apache.ignite.internal.processors.cache.distributed.dht.preloader.GroupPartitionIdPair;
import org.apache.ignite.plugin.extensions.communication.Message;
import org.apache.ignite.plugin.extensions.communication.MessageFactory;
import org.apache.ignite.plugin.extensions.communication.MessageFactoryProvider;
import org.junit.Test;

import static org.junit.Assert.assertThrows;

/** Tests synthetic message field initialization and independent value comparison. */
public class MessageFieldValuesTest {
    /** Checks that fields are initialized and compared by name rather than only by their wire type. */
    @Test
    public void testSwappedFieldsAreDetected() {
        MessageFactory<Message> factory = new IgniteMessageFactoryImpl<>(
            new MessageFactoryProvider[] {new CoreMessagesProvider()});
        GroupPartitionIdPair msg = new GroupPartitionIdPair();
        String snapshot = MessageFieldValues.initializeAndSnapshot(factory, msg, null);
        Message restored = MessageFieldValues.deserialize(factory, MessageFieldValues.serialize(factory, msg, null), null);

        MessageFieldValues.checkSnapshot(snapshot, restored);

        assertThrows(AssertionError.class,
            () -> MessageFieldValues.checkSnapshot(
                snapshot,
                new GroupPartitionIdPair(msg.partitionId(), msg.groupId())));
    }
}
