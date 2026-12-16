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
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import com.google.common.collect.Sets;
import org.apache.ignite.internal.commandline.ManagementCommandParser;
import org.apache.ignite.internal.management.IgniteCommandRegistry;
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.readSnapshot;
import static org.apache.ignite.internal.management.api.ManagementCommandFormat.snapshot;

/** Checks whether a command still accepts invocations from an older version. */
public final class ManagementCommandFormatCompatibility {
    /** Command path as printed by the CLI. */
    private final String cmd;

    /** Format used by existing scripts. */
    private final ManagementCommandFormat old;

    /** Format under test. */
    private final ManagementCommandFormat cur;

    /** Incompatibilities across all commands. */
    private final List<String> errs;

    /** */
    private ManagementCommandFormatCompatibility(String cmd, ManagementCommandFormat old, ManagementCommandFormat cur, List<String> errs) {
        this.cmd = cmd;
        this.old = old;
        this.cur = cur;
        this.errs = errs;
    }

    /** Run in the old JVM so that both the parser and the argument classes come from the baseline release. */
    public static String baseline(IgniteCommandRegistry registry, String curJson) throws IOException {
        Map<String, ManagementCommandFormat> oldCmds = ManagementCommandFormat.commands(registry);
        Map<String, ManagementCommandFormat> curCmds = readSnapshot(curJson);
        Set<String> added = addedCommands(oldCmds, curCmds).getOrDefault("", Set.of());

        oldCmds.forEach((name, old) -> {
            ManagementCommandFormat cur = curCmds.get(name);

            if (cur != null)
                new ManagementCommandParser(registry, name).collect(old, cur, added);
        });

        return snapshot(oldCmds);
    }

    /**
     * @param oldJson Baseline registry snapshot.
     * @param curJson Snapshot to check.
     * @param allowedRemovals Command paths deliberately removed with their descendants since this baseline.
     * @param registry Registry corresponding to the current snapshot.
     * @param knownCollisions Historical positional values that now name top-level registries.
     * @return Incompatible changes for scripts using the old registry.
     */
    public static List<String> compare(
        String oldJson,
        String curJson,
        Set<String> allowedRemovals,
        IgniteCommandRegistry registry,
        Set<String> knownCollisions
    ) throws IOException {
        Map<String, ManagementCommandFormat> oldCmds = readSnapshot(oldJson);
        Map<String, ManagementCommandFormat> curCmds = readSnapshot(curJson);
        Map<String, Set<String>> added = addedCommands(oldCmds, curCmds);

        List<String> errs = new ArrayList<>();

        oldCmds.forEach((name, oldCmd) -> {
            ManagementCommandFormat curCmd = curCmds.get(name);

            if (curCmd != null) {
                ManagementCommandFormatCompatibility check = new ManagementCommandFormatCompatibility(name, oldCmd, curCmd, errs);

                check.compareCommand(added);
                check.replay(registry, knownCollisions);
            }
            else if (allowedRemovals.stream().noneMatch(path -> name.equals(path) || name.startsWith(path + ' ')))
                errs.add("Command removed [cmd=" + name + ']');
        });

        return errs;
    }

    /** @return Command names introduced under each parent, including the root. */
    private static Map<String, Set<String>> addedCommands(
        Map<String, ManagementCommandFormat> oldCmds,
        Map<String, ManagementCommandFormat> curCmds
    ) {
        Map<String, Set<String>> oldNames = commandNames(oldCmds.keySet());
        Map<String, Set<String>> added = commandNames(curCmds.keySet());

        added.forEach((parent, names) -> names.removeAll(oldNames.getOrDefault(parent, Set.of())));

        return added;
    }

    /** Index immediate children by parent path, including non-executable registries and the root. */
    private static Map<String, Set<String>> commandNames(Set<String> paths) {
        Map<String, Set<String>> res = new HashMap<>();

        for (String path : paths) {
            String parent = "";

            for (String name : path.split(" ")) {
                res.computeIfAbsent(parent, k -> new TreeSet<>()).add(name);

                parent = parent.isEmpty() ? name : parent + ' ' + name;
            }
        }

        return res;
    }

    /** */
    private void compareCommand(Map<String, Set<String>> added) {
        if (!old.experimental() && cur.experimental())
            errs.add("Command became experimental [cmd=" + cmd + ']');

        compareArguments();
        comparePositionalArguments();
        compareCommandNames(added);

        for (String name : cur.args().keySet()) {
            // If the old argument belonged to a group, replay determines whether it could be omitted.
            if (cur.mandatory(name) && !old.mandatory(name) && !old.defaults().containsKey(name))
                errs.add("Mandatory argument added [cmd=" + cmd + ", args=[" + name + "]]");
        }
    }

    /** Recheck accepted inputs with this version's parser, including the selected command. */
    private void replay(IgniteCommandRegistry registry, Set<String> knownCollisions) {
        if (old.invocations().isEmpty())
            return;

        ManagementCommandParser parser = new ManagementCommandParser(registry, cmd);
        Set<String> rejected = new TreeSet<>();

        for (List<String> input : old.invocations()) {
            String err = parser.error(input, knownCollisions);

            if (err != null)
                rejected.add(err);
        }

        for (String reason : rejected)
            errs.add("Invocation rejected [cmd=" + cmd + ", reason=" + reason + ']');
    }

    /** New commands can consume tokens before the argument parser sees them. */
    private void compareCommandNames(Map<String, Set<String>> added) {
        // The CLI searches for the first recognized command, even when options precede it.
        for (String name : added.getOrDefault("", Set.of())) {
            if (old.args().containsKey(name))
                errs.add("Command shadows argument [cmd=" + cmd + ", arg=" + name + ']');
        }

        // Only the first token after the parent can select a subcommand.
        ArgumentType firstPositional = old.args().get("0");

        for (String child : added.getOrDefault(cmd, Set.of())) {
            // A key such as "42" is printed as "4_2". Both spellings select the same subcommand.
            boolean numeric = Character.isDigit(child.charAt(0));
            String token = numeric ? CommandUtils.fromFormattedCommandName(child, CommandUtils.PARAM_WORDS_DELIM) : child;

            if ((!numeric && old.args().containsKey(child)) || (firstPositional != null && firstPositional.acceptsToken(token)))
                errs.add("Subcommand shadows argument [cmd=" + cmd + ", arg=" + child + ']');
        }
    }

    /** Every old option and positional slot must still accept its old values. */
    private void compareArguments() {
        old.args().forEach((name, type) -> {
            ArgumentType curType = cur.args().get(name);

            if (curType == null)
                errs.add("Argument removed [cmd=" + cmd + ", arg=" + name + ']');
            else if (!curType.accepts(type))
                errs.add("Argument type changed [cmd=" + cmd + ", arg=" + name + ", old=" + type + ", cur=" + curType + ']');
        });
    }

    /** Check positional order and whether a new option can consume an old positional value. */
    private void comparePositionalArguments() {
        Set<String> addedArgs = Sets.difference(cur.args().keySet(), old.args().keySet());

        for (int i = 0; i < old.positional().size(); i++) {
            String name = old.positional().get(i);
            int idx = cur.positional().indexOf(name);

            if (idx >= 0 && idx != i)
                errs.add("Positional argument moved [cmd=" + cmd + ", arg=" + name + ", old=" + i + ", cur=" + idx + ']');

            ArgumentType type = old.args().get(String.valueOf(i));

            for (String option : addedArgs) {
                // Exclude positional indices from the new option names.
                if (!Character.isDigit(option.charAt(0)) && type.acceptsToken(option))
                    errs.add("Option shadows positional argument [cmd=" + cmd + ", arg=" + name + ", option=" + option + ']');
            }
        }
    }
}
