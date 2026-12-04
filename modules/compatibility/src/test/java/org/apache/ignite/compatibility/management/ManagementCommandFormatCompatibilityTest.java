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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.primitives.Primitives;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.Ignition;
import org.apache.ignite.client.Config;
import org.apache.ignite.client.IgniteClient;
import org.apache.ignite.compatibility.IgniteReleasedVersion;
import org.apache.ignite.compatibility.testframework.junits.IgniteCompatibilityAbstractTest;
import org.apache.ignite.configuration.ClientConfiguration;
import org.apache.ignite.internal.IgniteEx;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.management.api.CliSubcommandsWithPrefix;
import org.apache.ignite.internal.management.api.Command;
import org.apache.ignite.internal.management.api.CommandUtils;
import org.apache.ignite.internal.management.api.CommandsRegistry;
import org.apache.ignite.internal.management.api.Positional;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;

/**
 * Checks that the format of the management commands stays backward compatible: a script written for an old Ignite version
 * must run on the current one. The commands and their arguments are taken from {@link IgniteCommandRegistry} of the nodes
 * of both versions.
 */
@RunWith(Parameterized.class)
public class ManagementCommandFormatCompatibilityTest extends IgniteCompatibilityAbstractTest {
    /** Argument types that accept every value of the key type. */
    private static final Map<String, String> WIDER_TYPES = Map.of("int", "long", "float", "double");

    /** Commands removed deliberately: tracing configuration by IGNITE-28910, rolling upgrade by IGNITE-28616. */
    private static final Set<String> REMOVED_CMDS = Set.of("TracingConfiguration", "RollingUpgrade");

    /** Old Ignite version. */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Test parameters. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return IgniteReleasedVersion.since(VER_2_18_0);
    }

    /** {@inheritDoc} */
    @Override protected void afterTest() throws Exception {
        stopAllGrids();

        super.afterTest();
    }

    /**
     * Checks that a script that runs a command of the old version runs it in the current version as well: the command
     * and its arguments are not removed, the arguments have a compatible type and the same default value, no mandatory
     * argument and no restriction on the arguments is added, the command needs no new option and no new confirmation.
     */
    @Test
    public void testNoIncompatibleChanges() throws Exception {
        startGrid(1, oldVer, cfg -> {/* No-op. */}, ign -> ign.getOrCreateCache(DEFAULT_CACHE_NAME).put(0, commands(ign)));

        String oldJson;

        try (IgniteClient cli = Ignition.startClient(new ClientConfiguration().setAddresses(Config.SERVER))) {
            oldJson = cli.<Integer, String>cache(DEFAULT_CACHE_NAME).get(0);
        }

        stopAllGrids();

        ObjectMapper mapper = new ObjectMapper();

        JsonNode curCmds = mapper.readTree(commands(startGrid(0)));

        List<String> errs = new ArrayList<>();

        mapper.readTree(oldJson).properties().forEach(e -> {
            String cmd = e.getKey();
            JsonNode oldCmd = e.getValue();
            JsonNode curCmd = curCmds.get(cmd);

            if (curCmd == null) {
                if (!REMOVED_CMDS.contains(cmd.split(" ")[0]))
                    errs.add("Command removed [cmd=" + cmd + ']');

                return;
            }

            compareArgs(cmd, oldCmd, curCmd, errs);

            if (!oldCmd.get("experimental").asBoolean() && curCmd.get("experimental").asBoolean())
                errs.add("Command became experimental [cmd=" + cmd + ']');

            if (!oldCmd.get("confirmation").asBoolean() && curCmd.get("confirmation").asBoolean())
                errs.add("Confirmation added [cmd=" + cmd + ']');

            if (oldCmd.get("prefix").asBoolean() != curCmd.get("prefix").asBoolean())
                errs.add("Prefix of the command name changed [cmd=" + cmd + ']');

            List<Set<String>> oldOnlyOneOf = new ArrayList<>();

            oldCmd.get("onlyOneOf").forEach(grp -> oldOnlyOneOf.add(names(grp)));

            // An old script may pass together the old arguments that were not in one such group.
            curCmd.get("onlyOneOf").forEach(grp -> {
                Set<String> oldArgs = names(grp);

                oldArgs.removeIf(arg -> !oldCmd.get("args").has(arg));

                if (oldArgs.size() > 1 && oldOnlyOneOf.stream().noneMatch(oldGrp -> oldGrp.containsAll(oldArgs)))
                    errs.add("Arguments became mutually exclusive [cmd=" + cmd + ", args=" + grp + ']');
            });
        });

        assertTrue("Incompatible changes since " + oldVer + ":\n" + String.join("\n", errs), errs.isEmpty());
    }

    /**
     * Describes the commands of the node. Example of a command:
     * <pre>
     * "Baseline Add": {"args": {"0": "java.lang.String[]", "--verbose": "boolean"}, "required": [["0"]], "onlyOneOf": [],
     *     "defaults": {"--verbose": "false"}, "experimental": false, "prefix": false, "confirmation": true}
     * </pre>
     * <ul>
     *     <li>args - types of the arguments. An argument is named as in a script, a positional one by its position.
     *     The type is the class name or the constants of an enum.</li>
     *     <li>required - a script must pass at least one argument of each group.</li>
     *     <li>onlyOneOf - a script must not pass more than one argument of each group.</li>
     *     <li>defaults - values of the arguments that a script does not pass.</li>
     *     <li>experimental - a script must pass the option that enables the experimental commands.</li>
     *     <li>prefix - the command is a subcommand whose name is passed with the prefix of a command.</li>
     *     <li>confirmation - the command may ask for a confirmation.</li>
     * </ul>
     *
     * @param ign Node.
     * @return JSON with the names of all commands, the names, the types and the default values of their arguments
     *      and the restrictions on them.
     */
    private static String commands(Ignite ign) {
        Map<String, Object> res = new LinkedHashMap<>();

        describe("", ((IgniteEx)ign).commandsRegistry(), res);

        return new ObjectMapper().valueToTree(res).toString();
    }

    /**
     * @param path Names of the parent commands.
     * @param reg Commands to describe.
     * @param res Descriptions of the commands by their names.
     */
    private static void describe(String path, CommandsRegistry<?, ?> reg, Map<String, Object> res) {
        reg.commands().forEachRemaining(e -> {
            String name = path + e.getKey();
            Command<?, ?> cmd = e.getValue();

            if (CommandUtils.executable(cmd)) {
                Map<String, Object> args = new LinkedHashMap<>();
                Map<String, String> dflts = new LinkedHashMap<>();
                List<List<String>> required = new ArrayList<>();
                List<List<String>> onlyOneOf = new ArrayList<>();

                AtomicInteger posIdx = new AtomicInteger();

                Object dfltArg;

                try {
                    dfltArg = cmd.argClass().getDeclaredConstructor().newInstance();
                }
                catch (ReflectiveOperationException ex) {
                    throw new IgniteException(ex);
                }

                Function<Field, String> arg = fld -> {
                    String argName = fld.isAnnotationPresent(Positional.class)
                        ? String.valueOf(posIdx.getAndIncrement())
                        : CommandUtils.toFormattedFieldName(fld);

                    args.put(argName, type(fld.getType()));

                    Object dflt = U.field(dfltArg, fld.getName());

                    if (dflt != null)
                        dflts.put(argName, text(dflt));

                    return argName;
                };

                Consumer<Field> singleArg = fld -> {
                    String argName = arg.apply(fld);

                    // A mandatory argument has no default value: the parser fails without it whatever the field is initialized with.
                    if (!fld.getAnnotation(Argument.class).optional())
                        required.add(List.of(argName));
                };

                // An argument of a group is never mandatory by itself, see CommandUtils#argument.
                CommandUtils.visitCommandParams(cmd.argClass(), singleArg, singleArg, (grp, flds) -> {
                    List<String> argNames = flds.stream().map(arg).collect(Collectors.toList());

                    if (!grp.optional())
                        required.add(argNames);

                    if (grp.onlyOneOf())
                        onlyOneOf.add(argNames);
                });

                res.put(name, Map.of(
                    "args", args,
                    "required", required,
                    "onlyOneOf", onlyOneOf,
                    "defaults", dflts,
                    "experimental", CommandUtils.experimental(cmd),
                    "prefix", reg.getClass().isAnnotationPresent(CliSubcommandsWithPrefix.class),
                    "confirmation", Stream.of(cmd.getClass().getMethods())
                        .anyMatch(m -> m.getName().equals("confirmationPrompt") && m.getDeclaringClass() != Command.class)
                ));
            }

            if (cmd instanceof CommandsRegistry)
                describe(name + ' ', (CommandsRegistry<?, ?>)cmd, res);
        });
    }

    /**
     * Checks that the arguments of the old version are not removed, have a compatible type and the same default value
     * and that no mandatory argument is added.
     *
     * @param cmd Name of the command.
     * @param oldCmd Description of the command in the old version.
     * @param curCmd Description of the command in the current version.
     * @param errs Incompatible changes.
     */
    static void compareArgs(String cmd, JsonNode oldCmd, JsonNode curCmd, List<String> errs) {
        oldCmd.get("args").properties().forEach(e -> {
            String arg = e.getKey();
            JsonNode oldType = e.getValue();
            JsonNode curType = curCmd.get("args").get(arg);

            if (curType == null) {
                errs.add("Argument removed [cmd=" + cmd + ", arg=" + arg + ']');

                return;
            }

            if (!compatible(oldType, curType))
                errs.add("Argument type changed [cmd=" + cmd + ", arg=" + arg + ", old=" + oldType + ", cur=" + curType + ']');

            JsonNode oldDflt = oldCmd.get("defaults").get(arg);
            JsonNode curDflt = curCmd.get("defaults").get(arg);

            if (!Objects.equals(oldDflt, curDflt)) {
                errs.add("Default value changed [cmd=" + cmd + ", arg=" + arg + ", old=" + oldDflt +
                    ", cur=" + curDflt + ']');
            }
        });

        List<Set<String>> oldRequired = new ArrayList<>();

        oldCmd.get("required").forEach(grp -> oldRequired.add(names(grp)));

        // An old script passes at least one argument of each old group, so a current group must contain an old one.
        curCmd.get("required").forEach(grp -> {
            if (oldRequired.stream().noneMatch(names(grp)::containsAll))
                errs.add("Mandatory argument added [cmd=" + cmd + ", args=" + grp + ']');
        });
    }

    /**
     * @param cls Class of the argument.
     * @return Type of the argument: the constants of an enum, the name of the class otherwise, the same for a primitive
     *      and its wrapper.
     */
    static Object type(Class<?> cls) {
        return cls.isEnum()
            ? Stream.of(cls.getEnumConstants()).map(c -> ((Enum<?>)c).name()).collect(Collectors.toList())
            : Primitives.unwrap(cls).getTypeName();
    }

    /**
     * @param val Default value of the argument.
     * @return Text of the value, the content of an array.
     */
    static String text(Object val) {
        String str = Arrays.deepToString(new Object[] {val});

        return str.substring(1, str.length() - 1);
    }

    /**
     * @param oldType Type of the argument in the old version.
     * @param curType Type of the argument in the current version.
     * @return {@code True} if the current type accepts every value of the old one.
     */
    private static boolean compatible(JsonNode oldType, JsonNode curType) {
        if (oldType.isArray())
            return names(curType).containsAll(names(oldType));

        return oldType.equals(curType) || curType.asText().equals(WIDER_TYPES.get(oldType.asText()));
    }

    /**
     * @param arr JSON array of strings.
     * @return Strings of the array.
     */
    private static Set<String> names(JsonNode arr) {
        Set<String> res = new HashSet<>();

        arr.forEach(name -> res.add(name.asText()));

        return res;
    }
}
