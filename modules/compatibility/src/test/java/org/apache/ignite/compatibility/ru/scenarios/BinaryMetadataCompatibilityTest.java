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

import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import org.apache.ignite.IgniteBinary;
import org.apache.ignite.Ignition;
import org.apache.ignite.binary.BinaryType;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.configuration.ClientConnectorConfiguration;
import org.apache.ignite.lang.IgniteCallable;
import org.junit.Test;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.PDS;

/** Read types created by either build on both servers, through thin clients and after a PDS restart. */
public class BinaryMetadataCompatibilityTest extends AbstractRollingUpgradeTest {
    /** Publish metadata on the source server. */
    @Test
    public void testSourceToTarget() throws Exception {
        assertEquals("true", runOnMixedCluster(false, BinaryMetadataCompatibilityTest::checkClusterTypes));
    }

    /** Publish metadata on the target server. */
    @Test
    public void testTargetToSource() throws Exception {
        assertEquals("true", runOnMixedCluster(true, BinaryMetadataCompatibilityTest::checkClusterTypes));
    }

    /** Check persisted metadata before any local registration on the new version. */
    @Test
    public void testPersistedTypes() throws Exception {
        RollingUpgradeConfig cfg = new RollingUpgradeConfig(PDS);

        runIsolated(cfg, false, false, ctx -> {
            publish(ctx.node().binary());
            ctx.checkpoint();

            return true;
        });

        runIsolated(cfg, true, false, ctx -> {
            checkTypes(ctx.node().binary());

            return true;
        });
    }

    /** Use a fresh thin client per endpoint so its local metadata cache cannot hide a missing type. */
    private static boolean checkClusterTypes(RollingUpgradeNode ctx) {
        publish(ctx.node().binary());

        Collection<UUID> checked = ctx.node().compute(ctx.node().cluster().forServers()).broadcast((IgniteCallable<UUID>)() -> {
            checkTypes(Ignition.localIgnite().binary());

            return Ignition.localIgnite().cluster().localNode().id();
        });

        assertEquals(2, Set.copyOf(checked).size());

        for (int i = 1; i <= 2; i++) {
            ClientConfiguration cfg = new ClientConfiguration().setPartitionAwarenessEnabled(false).setClusterDiscoveryEnabled(false)
                .setAddresses("127.0.0.1:" + (ClientConnectorConfiguration.DFLT_PORT + i));

            try (IgniteClient client = Ignition.startClient(cfg)) {
                checkTypes(client.binary());
            }
        }

        return true;
    }

    /** Register two types and add a second schema to the first. */
    private static void publish(IgniteBinary binary) {
        binary.builder("RuPerson").setField("id", 1).build();
        binary.builder("RuPerson").setField("id", 2).setField("name", "Alice").build();
        binary.builder("RuAccount").setField("balance", 42L).setField("active", true).build();
    }

    /** Validate type identifiers, exact field sets and field types independently of local Java classes. */
    private static void checkTypes(IgniteBinary binary) {
        for (String name : List.of("RuPerson", "RuAccount")) {
            BinaryType type = binary.type(binary.typeId(name));

            assertNotNull(name, type);
            assertEquals(name, type.typeName());
            assertEquals(binary.typeId(name), type.typeId());
            assertFalse(type.isEnum());
        }

        BinaryType person = binary.type(binary.typeId("RuPerson"));
        BinaryType account = binary.type(binary.typeId("RuAccount"));

        assertEquals(Set.of("id", "name"), Set.copyOf(person.fieldNames()));
        assertEquals("int", person.fieldTypeName("id"));
        assertEquals("String", person.fieldTypeName("name"));
        assertEquals(Set.of("balance", "active"), Set.copyOf(account.fieldNames()));
        assertEquals("long", account.fieldTypeName("balance"));
        assertEquals("boolean", account.fieldTypeName("active"));
    }
}
