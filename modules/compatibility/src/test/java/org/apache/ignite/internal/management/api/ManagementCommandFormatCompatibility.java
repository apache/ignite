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
import java.util.stream.Collectors;
import com.google.common.collect.Sets;
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.readSnapshot;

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

    /**
     * @param oldJson Baseline registry snapshot.
     * @param curJson Snapshot to check.
     * @param allowedRemovals Command paths deliberately removed with their descendants since this baseline.
     * @return Incompatible changes for scripts using the old registry.
     */
    public static List<String> compare(String oldJson, String curJson, Set<String> allowedRemovals) throws IOException {
        Map<String, ManagementCommandFormat> oldCmds = readSnapshot(oldJson);
        Map<String, ManagementCommandFormat> curCmds = readSnapshot(curJson);
        Map<String, Set<String>> oldNames = commandNames(oldCmds.keySet());
        Map<String, Set<String>> added = commandNames(curCmds.keySet());

        added.forEach((parent, names) -> names.removeAll(oldNames.getOrDefault(parent, Set.of())));

        List<String> errs = new ArrayList<>();

        oldCmds.forEach((name, oldCmd) -> {
            ManagementCommandFormat curCmd = curCmds.get(name);

            if (curCmd != null)
                new ManagementCommandFormatCompatibility(name, oldCmd, curCmd, errs).compareCommand(added);
            else if (allowedRemovals.stream().noneMatch(path -> name.equals(path) || name.startsWith(path + ' ')))
                errs.add("Command removed [cmd=" + name + ']');
        });

        return errs;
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
        compareRequiredGroups();
        compareExclusiveGroups();
        compareCommandNames(added);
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

    /** A new default can make an old value stop satisfying a required group. */
    private void compareRequiredGroups() {
        for (Set<String> grp : cur.required()) {
            if (grp.stream().anyMatch(this::newFlagCounts))
                continue;

            // Find values that counted in the old version but may be ignored now.
            Set<String> changed = grp.stream().filter(arg -> startsCounting(arg, cur, old)).collect(Collectors.toSet());

            // Missing this group would count two flags that could not both count in an old script.
            Set<String> changedFlags = changed.stream().filter(old::isFlag).collect(Collectors.toSet());

            if (old.onlyOneOf().stream().anyMatch(oldGrp -> Sets.intersection(oldGrp, changedFlags).size() > 1))
                continue;

            Set<String> unchanged = Sets.difference(grp, changed);

            if (old.required().stream().noneMatch(unchanged::containsAll)) {
                String reason = old.required().stream().anyMatch(grp::containsAll)
                    ? "Default changed in required group"
                    : "Mandatory argument added";

                errs.add(reason + " [cmd=" + cmd + ", args=" + new TreeSet<>(grp) + ']');
            }
        }
    }

    /** Check whether old arguments and omitted new flags can now conflict. */
    private void compareExclusiveGroups() {
        for (Set<String> grp : cur.onlyOneOf()) {
            long newFlagsCnt = grp.stream().filter(this::newFlagCounts).count();

            if (newFlagsCnt > 1) {
                errs.add("Conflicting flag defaults [cmd=" + cmd + ", args=" + new TreeSet<>(grp) + ']');

                continue;
            }

            Set<String> oldArgs = new TreeSet<>(Sets.intersection(grp, old.args().keySet()));

            if (newFlagsCnt == 0 && invertedFlagDefaults(oldArgs))
                continue;

            for (String arg : grp) {
                if (startsCounting(arg, old, cur) && oldArgs.stream().anyMatch(other -> !other.equals(arg)))
                    errs.add("Argument default excludes other arguments [cmd=" + cmd + ", arg=" + arg + ']');
            }

            if (oldArgs.size() > 1 && old.onlyOneOf().stream().noneMatch(oldGrp -> oldGrp.containsAll(oldArgs)))
                errs.add("Arguments became mutually exclusive [cmd=" + cmd + ", args=" + oldArgs + ']');
        }
    }

    /** If both flags of a required pair invert their defaults, counting both now means neither counted before. */
    private boolean invertedFlagDefaults(Set<String> oldArgs) {
        return oldArgs.size() == 2 && old.required().contains(oldArgs)
            && oldArgs.stream().allMatch(arg -> cur.isFlag(arg) && cur.defaults().get(arg) != null && startsCounting(arg, old, cur));
    }

    /** Old scripts omit new flags. The parser supplies false, which counts if the getter returns true or null. */
    private boolean newFlagCounts(String name) {
        return !old.args().containsKey(name) && startsCounting(name, old, cur);
    }

    /** @return Whether a value ignored in {@code from} counts in {@code to}. Missing flags default to false. */
    private static boolean startsCounting(String name, ManagementCommandFormat from, ManagementCommandFormat to) {
        if (to.isFlag(name)) {
            String dflt = from.defaults().getOrDefault(name, "false");

            return dflt != null && !dflt.equals(to.defaults().getOrDefault(name, "false"));
        }

        String val = from.defaults().get(name);
        ArgumentType target = to.args().get(name);

        if (val == null || target == null)
            return false;

        String type = from.args().get(name).name();

        // A new long default outside the int range could never have been supplied by an old script.
        if ("long".equals(type) && "int".equals(target.name()) && !target.acceptsToken(val))
            return false;

        // Multiple spellings can match the old default and produce distinct values after widening.
        if ("enum".equals(type) && String.class.getName().equals(target.name()))
            return true;

        if ("float".equals(type) && "double".equals(target.name()) && !"NaN".equals(val))
            return true;

        return !val.equals(to.defaults().get(name));
    }
}
