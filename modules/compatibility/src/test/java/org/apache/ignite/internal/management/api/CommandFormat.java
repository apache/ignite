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

package org.apache.ignite.internal.management.api;

import java.io.IOException;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.primitives.Primitives;
import org.apache.ignite.internal.dto.IgniteDataTransferObject;

/**
 * CLI format of one executable command.
 *
 * @param args Types by option name or positional index.
 * @param positional Positional field names in CLI order.
 * @param required Required groups and standalone mandatory arguments.
 * @param onlyOneOf Groups of mutually exclusive arguments.
 * @param defaults Initial values of group members, null for arrays.
 * @param experimental Whether the command requires experimental mode.
 */
public record CommandFormat(
    Map<String, ArgumentType> args,
    List<String> positional,
    List<Set<String>> required,
    List<Set<String>> onlyOneOf,
    Map<String, String> defaults,
    boolean experimental
) {
    /** Shared JSON mapper. */
    private static final ObjectMapper MAPPER = new ObjectMapper();

    /** Reads all group defaults from one argument instance. */
    CommandFormat(Class<? extends IgniteDataTransferObject> argCls, boolean experimental) {
        this(new LinkedHashMap<>(), new ArrayList<>(), new ArrayList<>(), new ArrayList<>(), new LinkedHashMap<>(), experimental);

        try {
            IgniteDataTransferObject dflts = argCls.getDeclaredConstructor().newInstance();

            CommandUtils.visitCommandParams(
                argCls,
                this::addStandaloneArgument,
                this::addStandaloneArgument,
                (grp, flds) -> addArgumentGroup(grp, flds, dflts)
            );
        }
        catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot create command arguments for " + argCls.getName(), e);
        }
    }

    /**
     * @param reg Node's command registry.
     * @return JSON snapshot of all executable commands.
     */
    public static String snapshot(CommandsRegistry<?, ?> reg) throws IOException {
        Map<String, CommandFormat> cmds = new LinkedHashMap<>();

        collectCommands(reg, "", cmds);

        return snapshot(cmds);
    }

    /** @return Command formats as JSON. */
    static String snapshot(Map<String, CommandFormat> cmds) throws IOException {
        return MAPPER.writeValueAsString(cmds);
    }

    /** @return Commands indexed by their CLI invocation. */
    public static Map<String, CommandFormat> readSnapshot(String json) throws IOException {
        return MAPPER.readValue(json, new TypeReference<>() {});
    }

    /** Collects executable commands by CLI path. */
    private static void collectCommands(CommandsRegistry<?, ?> reg, String parent, Map<String, CommandFormat> cmds) {
        boolean prefixed = parent.isEmpty() || reg.getClass().isAnnotationPresent(CliSubcommandsWithPrefix.class);
        char delim = prefixed ? CommandUtils.CMD_WORDS_DELIM : CommandUtils.PARAM_WORDS_DELIM;

        reg.commands().forEachRemaining(e -> {
            Command<?, ?> cmd = e.getValue();
            String name = CommandUtils.toFormattedName(e.getKey(), delim);
            String cmdName = prefixed ? CommandUtils.NAME_PREFIX + name : name;
            String path = parent.isEmpty() ? cmdName : parent + ' ' + cmdName;

            if (!e.getKey().equals(CommandUtils.fromFormattedCommandName(name, delim)))
                throw new IllegalStateException("Cannot resolve command path " + path + " to registry key " + e.getKey());

            if (CommandUtils.executable(cmd)) {
                if (cmds.containsKey(path))
                    throw new IllegalStateException("Duplicate command: " + path);

                cmds.put(path, new CommandFormat(cmd.argClass(), CommandUtils.experimental(cmd)));
            }

            if (cmd instanceof CommandsRegistry<?, ?> children)
                collectCommands(children, path, cmds);
        });
    }

    /** Field initializers do not make standalone arguments optional. */
    private void addStandaloneArgument(Field fld) {
        String name = addArgument(fld);

        if (!fld.getAnnotation(Argument.class).optional())
            required.add(Set.of(name));
    }

    /** A group member counts only if its value differs from the default. */
    private void addArgumentGroup(ArgumentGroup grp, List<Field> flds, IgniteDataTransferObject dflts) {
        Set<String> names = new LinkedHashSet<>();

        for (Field fld : flds) {
            String name = addArgument(fld);

            names.add(name);

            Object dflt = fld.getType().isArray() ? null : groupDefault(dflts, fld);

            defaults.put(name, dflt instanceof Enum<?> val ? val.name() : Objects.toString(dflt, null));
        }

        if (!grp.optional())
            required.add(names);

        if (grp.onlyOneOf() && names.size() > 1)
            onlyOneOf.add(names);
    }

    /** Keeps positional field names to detect reordering. */
    private String addArgument(Field fld) {
        String name;

        if (fld.isAnnotationPresent(Positional.class)) {
            name = String.valueOf(positional.size());

            positional.add(fld.getName());
        }
        else
            name = CommandUtils.toFormattedFieldName(fld).toLowerCase(Locale.ROOT);

        if (args.putIfAbsent(name, ArgumentType.of(fld.getType())) != null)
            throw new IllegalStateException("Duplicate argument [class=" + fld.getDeclaringClass().getName() + ", arg=" + name + ']');

        return name;
    }

    /** @return Option name or positional field name. */
    String argumentName(String key) {
        return Character.isDigit(key.charAt(0)) ? positional.get(Integer.parseInt(key)) : key;
    }

    /** @return First positional field that could accept the token, or null. */
    String positionalArgument(String token) {
        for (int i = 0; i < positional.size(); i++) {
            ArgumentType type = args.get(String.valueOf(i));

            if (type.name().equals(String.class.getName()) || type.values().contains(token.toUpperCase(Locale.ROOT)))
                return positional.get(i);
        }

        return null;
    }

    /** @return Initial value used by CommandUtils.argument. */
    private static Object groupDefault(IgniteDataTransferObject dflts, Field fld) {
        try {
            return dflts.getClass().getMethod(fld.getName()).invoke(dflts);
        }
        catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Cannot read default for " + fld, e);
        }
    }

    /** CLI argument type, array flag and accepted enum names. */
    public record ArgumentType(String name, boolean array, Set<String> values) {
        /** CLI widenings preserve all input formats, including hexadecimal integers. */
        private static final Map<String, String> WIDER_TYPES = Map.of(
            "int", "long",
            "float", "double",
            "enum", String.class.getName(),
            "char[]", String.class.getName()
        );

        /** @return The CLI type, treating boxed and primitive values alike. */
        public static ArgumentType of(Class<?> cls) {
            // CommandUtils.parseVal preserves commas in a single char[] value.
            if (cls == char[].class)
                return new ArgumentType("char[]", false, Set.of());

            Class<?> type = cls.isArray() ? cls.getComponentType() : cls;

            if (type.isEnum()) {
                Set<String> vals = Arrays.stream(type.getEnumConstants()).map(c -> ((Enum<?>)c).name()).collect(Collectors.toSet());

                return new ArgumentType("enum", cls.isArray(), vals);
            }

            return new ArgumentType(Primitives.unwrap(type).getName(), cls.isArray(), Set.of());
        }

        /** @return Whether all values of the old type are still accepted. */
        boolean accepts(ArgumentType old) {
            return array == old.array && (name.equals(WIDER_TYPES.get(old.name))
                || name.equals(old.name) && values.containsAll(old.values));
        }
    }
}
