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

import java.lang.reflect.Modifier;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration;
import org.apache.ignite.internal.codegen.idto.IDTOSerializerFactory;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.processors.cache.CacheMetricsSnapshot;
import org.apache.ignite.internal.processors.cluster.CacheMetricsMessage;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.marshaller.Marshallers;
import org.apache.ignite.testframework.GridTestUtils;
import org.junit.Test;
import org.reflections.Reflections;
import org.reflections.scanners.SubTypesScanner;
import org.reflections.util.ConfigurationBuilder;

/**
 * Check the rolling upgrade requirement that either build can read DTOs written by the other.
 * Each direction runs in two separate JVMs with upgrade mode enabled. The writer records the Java
 * serialization bytes and a JSON snapshot of the payload fields before it shuts down. For DTOs with
 * hand-written serializers and no {@code @Order}, the snapshot includes non-transient instance fields.
 * The reader must reconstruct the same class and field values from the bytes alone.
 * <p>
 * This is a strict compatibility check: every DTO discovered on the writer must be readable.
 * A deliberate version rejection still fails this test because the receiver never reads the payload.
 * See {@link #testTargetToSource()} for the management protocol case.
 */
public class IgniteDataTransferObjectCompatibilityTest extends AbstractWireCompatibilityTest {
    /** Verify that the newer build can read DTOs produced by the older build. */
    @Test
    public void testSourceToTarget() throws Exception {
        transfer(false, IgniteDataTransferObjectCompatibilityTest::checkArguments);
    }

    /**
     * Verify that the older build can read DTOs produced by the newer build.
     * <p>
     * {@code VisorTaskArgument.readExternal} checks the initiator's version and features before reading
     * the command arguments. An older receiver can therefore reject a newer initiator even when both
     * builds declare the same features. {@code ManagementApiVersionValidationTest} checks that policy
     * in core. Here the rejection must remain visible as a failure of the reverse direction; it does
     * not establish whether the command argument fields themselves are compatible.
     */
    @Test
    public void testTargetToSource() throws Exception {
        transfer(true, IgniteDataTransferObjectCompatibilityTest::checkArguments);
    }

    /** Include custom serializers and DTO subclasses absent from the generated registry in incremental builds. */
    private static Set<Class<? extends IgniteDataTransferObject>> dtoTypes() {
        // Scan the actual product artifacts, not test classes on the compatibility runner's classpath.
        ConfigurationBuilder cfg = new ConfigurationBuilder().setScanners(new SubTypesScanner()).setUrls(
            IgniteDataTransferObject.class.getProtectionDomain().getCodeSource().getLocation(),
            IndexingQueryEngineConfiguration.class.getProtectionDomain().getCodeSource().getLocation(),
            CalciteQueryEngineConfiguration.class.getProtectionDomain().getCodeSource().getLocation());

        Set<Class<? extends IgniteDataTransferObject>> types = new LinkedHashSet<>(commands().values());
        Map<Class<? extends IgniteDataTransferObject>, ?> serializers =
            GridTestUtils.getFieldValue(IDTOSerializerFactory.getInstance(), "serdes");

        types.addAll(serializers.keySet());
        types.addAll(new Reflections(cfg).getSubTypesOf(IgniteDataTransferObject.class));
        types.removeIf(cls -> Modifier.isAbstract(cls.getModifiers()));

        return types;
    }

    /**
     * @param ctx Local node used to report failures with their original causes.
     * @param dir Temporary directory shared by the two JVMs.
     * @param write Whether this JVM produces the samples or verifies them.
     * @return Number of distinct DTO classes transferred.
     */
    private static int checkArguments(RollingUpgradeNode ctx, Path dir, boolean write) throws Exception {
        Map<Class<? extends IgniteDataTransferObject>, T2<byte[], String>> data = write ? new LinkedHashMap<>() : load(dir);
        List<String> errors = new ArrayList<>();

        // Intersecting the registries would silently drop types missing from the reader.
        Set<Class<? extends IgniteDataTransferObject>> types = write ? dtoTypes() : data.keySet();

        for (Class<? extends IgniteDataTransferObject> type : types) {
            try {
                if (write) {
                    IgniteDataTransferObject arg = sample(type);
                    String expected = fields(arg, true);

                    data.put(type, new T2<>(Marshallers.jdk().marshal(arg), expected));
                }
                else {
                    T2<byte[], String> entry = data.get(type);
                    IgniteDataTransferObject arg = Marshallers.jdk().unmarshal(entry.get1(), null);

                    assertEquals(type, arg.getClass());
                    assertEquals(entry.get2(), fields(arg, false));
                }
            }
            catch (Exception | AssertionError e) {
                // Check the remaining types for independent failures, then fail the direction in verify().
                ctx.node().log().error("DTO compatibility failure: " + type.getName(), e);
                errors.add(type.getName() + ": " + (e.getCause() == null ? e : e.getCause()));
            }
        }

        verify(errors, types.size());

        if (write)
            save(dir, data);

        return data.size();
    }

    /** Custom metrics serialization stores selected counters from a nested message. */
    private static IgniteDataTransferObject sample(Class<? extends IgniteDataTransferObject> type) throws Exception {
        if (type == CacheMetricsSnapshot.class) {
            CacheMetricsMessage msg = new CacheMetricsMessage();

            msg.cacheGets(17);
            msg.cachePuts(29);

            return new CacheMetricsSnapshot(msg);
        }

        // A public Externalizable constructor may belong to a package-private DTO.
        return U.newInstance(type);
    }
}
