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

import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.lang.reflect.Modifier;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import org.apache.ignite.calcite.CalciteQueryEngineConfiguration;
import org.apache.ignite.indexing.IndexingQueryEngineConfiguration;
import org.apache.ignite.internal.codegen.idto.IDTOSerializerFactory;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;
import org.apache.ignite.internal.dto.IgniteDataTransferObjectInput;
import org.apache.ignite.internal.processors.cache.CacheMetricsSnapshot;
import org.apache.ignite.internal.processors.cluster.CacheMetricsMessage;
import org.apache.ignite.internal.processors.rollingupgrade.feature.IgniteCoreFeatureSet;
import org.apache.ignite.internal.util.typedef.T2;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.internal.visor.VisorTaskArgument;
import org.apache.ignite.marshaller.Marshallers;
import org.apache.ignite.testframework.GridTestUtils;
import org.jetbrains.annotations.Nullable;
import org.junit.Assert;
import org.junit.Test;
import org.reflections.Reflections;
import org.reflections.scanners.SubTypesScanner;
import org.reflections.util.ConfigurationBuilder;

import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.Storage.IN_MEMORY;

/**
 * Check the rolling upgrade requirement that either build can read DTOs written by the other.
 * Each build runs in its own JVM with upgrade mode enabled. The writer records the Java
 * serialization bytes and a JSON snapshot of the payload fields before it shuts down. For DTOs with
 * hand-written serializers and no {@code @Order}, the snapshot includes non-transient instance fields.
 * The reader must reconstruct the same class and field values from the bytes alone.
 * <p>
 * Every discovered type must be read successfully. For {@link VisorTaskArgument}, the management
 * protocol also restricts who may initiate a command. See {@link #testTargetToSource()}.
 */
public class IgniteDataTransferObjectCompatibilityTest extends AbstractWireCompatibilityTest {
    /** Verify that the newer build can read DTOs produced by the older build. */
    @Test
    public void testSourceToTarget() throws Exception {
        transfer(false, (ctx, dir, write) -> checkArguments(ctx, dir, write, null));
    }

    /**
     * Verify that the older build can read DTOs produced by the newer build.
     * <p>
     * A newer build may forward an older initiator's command, but may not initiate a command on an
     * older receiver. Start the source build first to create a real source envelope. The target must
     * deserialize and reserialize it, preserving both the initiator and the payload. Independently test
     * the version guard on a fresh target command, as required by {@code ManagementApiVersionValidationTest}.
     */
    @Test
    public void testTargetToSource() throws Exception {
        String original = runIsolated(new RollingUpgradeConfig(IN_MEMORY), false, true, ctx ->
            Base64.getEncoder().encodeToString(Marshallers.jdk().marshal(command())));

        transfer(true, (ctx, dir, write) -> checkArguments(ctx, dir, write, original));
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
     * @param original Source command to forward on the reverse path, or {@code null} for a direct transfer.
     * @return Number of distinct DTO classes transferred.
     */
    private static int checkArguments(RollingUpgradeNode ctx, Path dir, boolean write, @Nullable String original) throws Exception {
        Map<Class<? extends IgniteDataTransferObject>, T2<byte[], String>> data = write ? new LinkedHashMap<>() : load(dir);
        List<String> errors = new ArrayList<>();

        // Intersecting the registries would silently drop types missing from the reader.
        Set<Class<? extends IgniteDataTransferObject>> types = write ? dtoTypes() : data.keySet();

        assertTrue("Missing management envelope", types.contains(VisorTaskArgument.class));

        for (Class<? extends IgniteDataTransferObject> type : types) {
            try {
                if (write) {
                    IgniteDataTransferObject arg;

                    if (type == VisorTaskArgument.class) {
                        arg = original == null ? command() : Marshallers.jdk().unmarshal(Base64.getDecoder().decode(original), null);

                        assertEquals(fields(command(), false), fields(arg, false));

                        if (original != null)
                            writeTargetCommand(dir);
                    }
                    else
                        arg = sample(type);

                    String expected = fields(arg, type != VisorTaskArgument.class);

                    data.put(type, new T2<>(Marshallers.jdk().marshal(arg), expected));
                }
                else {
                    T2<byte[], String> entry = data.get(type);
                    IgniteDataTransferObject arg = Marshallers.jdk().unmarshal(entry.get1(), null);

                    assertEquals(type, arg.getClass());
                    assertEquals(entry.get2(), fields(arg, false));

                    if (original != null && arg instanceof VisorTaskArgument<?> forwarded) {
                        assertEquals(IgniteCoreFeatureSet.local(), forwarded.initiatorFeatures());
                        checkTargetCommand(dir);
                    }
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

    /** Use non-default values for all three payload fields on both paths. */
    private static VisorTaskArgument<String> command() {
        return new VisorTaskArgument<>(new UUID(1, 2), "probe", true);
    }

    /** Record the actual sender features separately to verify where readExternal stopped. */
    private static void writeTargetCommand(Path dir) throws IOException {
        try (ObjectOutputStream out = new ObjectOutputStream(Files.newOutputStream(dir.resolve("target-command")))) {
            out.writeObject(IgniteCoreFeatureSet.local());
            command().writeExternal(out);
        }
    }

    /** A malformed header or broken payload must not pass as a version rejection. */
    private static void checkTargetCommand(Path dir) throws Exception {
        try (ObjectInputStream in = new ObjectInputStream(Files.newInputStream(dir.resolve("target-command")))) {
            IgniteCoreFeatureSet targetFeatures = (IgniteCoreFeatureSet)in.readObject();
            IgniteCoreFeatureSet srcFeatures = IgniteCoreFeatureSet.local();
            VisorTaskArgument<String> arg = new VisorTaskArgument<>();

            if (targetFeatures.version().compareTo(srcFeatures.version()) > 0) {
                Assert.assertThrows(IOException.class, () -> arg.readExternal(in));
                assertEquals(targetFeatures, arg.initiatorFeatures());
                assertNull(arg.getNodes());
                assertNull(arg.getArgument());
                assertFalse(arg.isDebug());

                // The rejected envelope must leave the complete DTO payload unread and independently decodable.
                try (IgniteDataTransferObjectInput payload = new IgniteDataTransferObjectInput(in)) {
                    IDTOSerializerFactory.getInstance().serializer(VisorTaskArgument.class).readExternal(arg, payload);
                    assertEquals(-1, payload.read());
                }
            }
            else
                arg.readExternal(in);

            assertEquals(targetFeatures, arg.initiatorFeatures());
            assertEquals(fields(command(), false), fields(arg, false));
            assertEquals(-1, in.read());
        }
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
