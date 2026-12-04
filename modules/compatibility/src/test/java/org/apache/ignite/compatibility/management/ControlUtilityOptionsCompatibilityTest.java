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

package org.apache.ignite.compatibility.management;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.Ignition;
import org.apache.ignite.client.Config;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.compatibility.IgniteReleasedVersion;
import org.apache.ignite.compatibility.testframework.junits.Dependency;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.commandline.ArgumentParser;
import org.apache.ignite.internal.commandline.CommandHandler;
import org.apache.ignite.internal.commandline.argument.parser.CLIArgument;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.compatibility.management.ManagementCommandFormatCompatibilityTest.compareArgs;
import static org.apache.ignite.compatibility.management.ManagementCommandFormatCompatibilityTest.text;
import static org.apache.ignite.compatibility.management.ManagementCommandFormatCompatibilityTest.type;
import static org.apache.ignite.internal.commandline.CommandHandler.UTILITY_NAME;

/**
 * Checks that the options that the control utility accepts with any command and its exit codes stay backward compatible:
 * a script written for an old Ignite version must run on the current one. The options are taken from {@link ArgumentParser}
 * and the exit codes from {@link CommandHandler} of both versions.
 */
@RunWith(Parameterized.class)
public class ControlUtilityOptionsCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** Old Ignite version. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Test parameters. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return IgniteReleasedVersion.since(VER_2_18_0);
    }

    /** {@inheritDoc} */
    @Override protected @NotNull Collection<Dependency> getDependencies(String igniteVer) {
        Collection<Dependency> dependencies = super.getDependencies(igniteVer);

        dependencies.add(new Dependency("control-utility", "ignite-control-utility", false));

        return dependencies;
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /**
     * Checks that an option of the old version is not removed, has a compatible type and the same default value, that
     * no mandatory option is added and that the exit codes are not removed or changed.
     */
    @Test
    public void testNoIncompatibleChanges() throws Exception {
        startGrid(1, oldVer, cfg -> {/* No-op. */}, ign -> ign.getOrCreateCache(DEFAULT_CACHE_NAME).put(0, options(ign)));

        String oldJson;

        try (IgniteClient cli = Ignition.startClient(new ClientConfiguration().setAddresses(Config.SERVER))) {
            oldJson = cli.<Integer, String>cache(DEFAULT_CACHE_NAME).get(0);
        }

        stopAllGrids();

        ObjectMapper mapper = new ObjectMapper();

        JsonNode oldOpts = mapper.readTree(oldJson);
        JsonNode curOpts = mapper.readTree(options(startGrid(0)));

        List<String> errs = new ArrayList<>();

        compareArgs(UTILITY_NAME, oldOpts, curOpts, errs);

        oldOpts.get("constants").properties().forEach(e -> {
            JsonNode curVal = curOpts.get("constants").get(e.getKey());

            if (!Objects.equals(e.getValue(), curVal))
                errs.add("Constant changed [name=" + e.getKey() + ", old=" + e.getValue() + ", cur=" + curVal + ']');
        });

        assertTrue("Incompatible changes since " + oldVer + ":\n" + String.join("\n", errs), errs.isEmpty());
    }

    /**
     * Describes the control utility of the node. Example:
     * <pre>
     * {"args": {"--host": "java.lang.String", "--port": "int"}, "required": [],
     *     "defaults": {"--host": "127.0.0.1", "--port": "10800"}, "constants": {"EXIT_CODE_OK": 0, "DFLT_PORT": 10800}}
     * </pre>
     * <ul>
     *     <li>args - types of the options that the utility accepts with any command.</li>
     *     <li>required - mandatory options.</li>
     *     <li>defaults - values of the options that a script does not pass.</li>
     *     <li>constants - public numeric constants of {@link CommandHandler}: the exit codes and the default port.</li>
     * </ul>
     *
     * @param ign Node.
     * @return JSON with the names, the types and the default values of the options and with the exit codes.
     */
    private static String options(Ignite ign) {
        Map<String, Object> args = new LinkedHashMap<>();
        Map<String, String> dflts = new LinkedHashMap<>();
        List<List<String>> required = new ArrayList<>();

        ArgumentParser parser = new ArgumentParser(ign.log(), ((IgniteEx)ign).commandsRegistry(), null);

        for (CLIArgument<?> opt : U.<List<CLIArgument<?>>>field(parser, "common")) {
            args.put(opt.name(), type(opt.type()));

            if (!opt.optional())
                required.add(List.of(opt.name()));

            Object dflt = opt.defaultValueSupplier().apply(null);

            if (dflt != null)
                dflts.put(opt.name(), text(dflt));
        }

        Map<String, Integer> consts = new LinkedHashMap<>();

        try {
            for (Field fld : CommandHandler.class.getFields()) {
                if (Modifier.isStatic(fld.getModifiers()) && fld.getType() == int.class)
                    consts.put(fld.getName(), fld.getInt(null));
            }
        }
        catch (IllegalAccessException e) {
            throw new IgniteException(e);
        }

        return new ObjectMapper()
            .valueToTree(Map.of("args", args, "required", required, "defaults", dflts, "constants", consts))
            .toString();
    }
}
