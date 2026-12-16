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
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import com.google.common.collect.Sets;
import com.google.common.primitives.Ints;
import org.apache.ignite.internal.management.api.ManagementCommandFormat.ArgumentType;

import static org.apache.ignite.internal.management.api.ManagementCommandFormat.readSnapshot;

/** Checks whether the current command declarations accept the old format. */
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
     * @param curJson Current registry snapshot.
     * @param allowedRemovals Command paths deliberately removed with their descendants since this baseline.
     * @return Incompatible changes for scripts using the old registry.
     */
    public static List<String> compare(String oldJson, String curJson, Set<String> allowedRemovals) throws IOException {
        return compare(oldJson, curJson, allowedRemovals, Set.of());
    }

    /** Known positional collisions apply only to new root commands, never to named options or subcommands. */
    public static List<String> compare(
        String oldJson,
        String curJson,
        Set<String> allowedRemovals,
        Set<String> knownCollisions
    ) throws IOException {
        Map<String, ManagementCommandFormat> oldCmds = readSnapshot(oldJson);
        Map<String, ManagementCommandFormat> curCmds = readSnapshot(curJson);
        Map<String, Set<String>> oldNames = commandNames(oldCmds.keySet());
        Map<String, Set<String>> added = commandNames(curCmds.keySet());

        added.forEach((parent, names) -> names.removeAll(oldNames.getOrDefault(parent, Set.of())));

        List<String> errs = new ArrayList<>();

        oldCmds.forEach((name, oldCmd) -> {
            ManagementCommandFormat curCmd = curCmds.get(name);

            if (curCmd != null)
                new ManagementCommandFormatCompatibility(name, oldCmd, curCmd, errs).compareCommand(added, knownCollisions);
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
    private void compareCommand(Map<String, Set<String>> added, Set<String> knownCollisions) {
        if (!old.experimental() && cur.experimental())
            errs.add("Command became experimental [cmd=" + cmd + ']');

        compareNames(added, knownCollisions);

        for (int i = 0; i < old.positional().size(); i++) {
            String name = old.positional().get(i);
            int idx = cur.positional().indexOf(name);

            if (idx >= 0 && idx != i)
                errs.add("Positional argument moved [cmd=" + cmd + ", arg=" + name + ", old=" + i + ", cur=" + idx + ']');
        }

        old.args().forEach((name, type) -> {
            ArgumentType curType = cur.args().get(name);
            String arg = Character.isDigit(name.charAt(0)) ? old.positional().get(Integer.parseInt(name)) : name;

            if (curType == null)
                errs.add("Argument removed [cmd=" + cmd + ", arg=" + arg + ']');
            else if (!curType.accepts(type))
                errs.add("Argument type changed [cmd=" + cmd + ", arg=" + arg + ", old=" + type + ", cur=" + curType + ']');
            else if (!old.validation().getOrDefault(name, Set.of()).containsAll(cur.validation().getOrDefault(name, Set.of())))
                errs.add("Review changed argument validation [cmd=" + cmd + ", arg=" + arg + ']');
        });

        compareGroups();
    }

    /** Command lookup scans tokens even before the intended command. Options take precedence over positional values. */
    private void compareNames(Map<String, Set<String>> added, Set<String> knownCollisions) {
        for (String root : added.getOrDefault("", Set.of())) {
            if (old.args().containsKey(root))
                errs.add("Command shadows argument [cmd=" + cmd + ", arg=" + root + ']');
            else if (!knownCollisions.contains(root))
                checkPositional(root, true);
        }

        for (String child : added.getOrDefault(cmd, Set.of())) {
            boolean option = !Character.isDigit(child.charAt(0)) && old.args().containsKey(child);

            if (option || old.acceptsPositional(0, positionalToken(child)))
                errs.add("Subcommand shadows argument [cmd=" + cmd + ", arg=" + child + ']');
        }

        for (String option : cur.args().keySet()) {
            if (!old.args().containsKey(option) && !Character.isDigit(option.charAt(0)))
                checkPositional(option, false);
        }
    }

    /** An old script may put several positional values before the command. */
    private void checkPositional(String name, boolean root) {
        String token = positionalToken(name);

        for (int i = 0; i < old.positional().size(); i++) {
            if (!old.acceptsPositional(i, token))
                continue;

            String arg = " [cmd=" + cmd + ", arg=" + old.positional().get(i);

            errs.add(root ? "Command shadows positional argument" + arg + ", command=" + name + ']'
                : "Option shadows positional argument" + arg + ", option=" + name + ']');
        }
    }

    /** Command lookup accepts 42 for the printed key 4_2 and ignores the case of NaN and Infinity. */
    private static String positionalToken(String name) {
        if (Character.isDigit(name.charAt(0)))
            return CommandUtils.fromFormattedCommandName(name, CommandUtils.PARAM_WORDS_DELIM);

        if ("nan".equals(name))
            return "NaN";

        return "infinity".equals(name) ? "Infinity" : name;
    }

    /** A required group fails if all its members can be absent. An exclusive group fails if any pair can coexist. */
    private void compareGroups() {
        Map<String, Set<Presence>> states = new HashMap<>();

        for (String name : Sets.union(old.args().keySet(), cur.args().keySet()))
            states.put(name, presence(name));

        if (!possible(states, Set.of(), false))
            throw new IllegalStateException("Unsatisfiable baseline argument groups [cmd=" + cmd + ']');

        for (Set<String> grp : cur.required()) {
            if (possible(states, grp, false)) {
                String reason = Collections.disjoint(grp, cur.defaults().keySet())
                    ? "Mandatory argument added"
                    : "Required group tightened";

                errs.add(reason + " [cmd=" + cmd + ", args=" + grp + ']');
            }
        }

        for (Set<String> grp : cur.onlyOneOf()) {
            for (Set<String> pair : Sets.combinations(grp, 2)) {
                if (possible(states, pair, true)) {
                    errs.add("Arguments became mutually exclusive [cmd=" + cmd + ", args=" + pair + ']');

                    break;
                }
            }
        }
    }

    /**
     * Can a valid old invocation make all specified arguments count (or all not count) in the new version?
     * CommandUtils.argumentGroupsValues requires disjoint groups, so each old group can be checked independently.
     */
    private boolean possible(Map<String, Set<Presence>> states, Set<String> names, boolean present) {
        Set<String> canCount = new HashSet<>();
        Set<String> mustCount = new HashSet<>();

        for (Map.Entry<String, Set<Presence>> entry : states.entrySet()) {
            String name = entry.getKey();
            boolean canOmit = false;

            for (Presence state : entry.getValue()) {
                if (names.contains(name) && state.cur != present)
                    continue;

                if (state.old)
                    canCount.add(name);
                else
                    canOmit = true;
            }

            if (!canOmit) {
                if (!canCount.contains(name))
                    return false;

                mustCount.add(name);
            }
        }

        return old.required().stream().noneMatch(grp -> Collections.disjoint(grp, canCount))
            && old.onlyOneOf().stream().noneMatch(grp -> Sets.intersection(grp, mustCount).size() > 1);
    }

    /** Classify omission, explicit defaults and non-default values without invoking command setters. */
    private Set<Presence> presence(String name) {
        Set<Presence> res = new HashSet<>();

        res.add(new Presence(old.countsWhenOmitted(name), cur.countsWhenOmitted(name)));

        ArgumentType type = old.args().get(name);

        // Old scripts can only omit an argument introduced in the current version.
        if (type == null)
            return res;

        String prev = old.defaults().get(name);
        String next = cur.defaults().get(name);

        if (old.isFlag(name))
            res.add(new Presence(!"true".equals(prev), !"true".equals(next)));
        else if (!type.array() && !type.values().isEmpty()) {
            for (String val : type.values()) {
                res.add(new Presence(!val.equals(prev), !val.equalsIgnoreCase(next)));

                // Enum input is case-insensitive, whereas a String default matches only one spelling.
                if (ArgumentType.of(String.class).equals(cur.args().get(name)))
                    res.add(new Presence(!val.equals(prev), true));
            }
        }
        else if ("float".equals(type.name()) && ArgumentType.of(double.class).equals(cur.args().get(name))) {
            res.add(new Presence(true, true));

            // Many double values round to a float default. Only NaN has no distinct double spelling by value.
            if (prev != null && (!prev.equals(next) || !Float.isNaN(Float.parseFloat(prev))))
                res.add(new Presence(false, true));

            if (next != null && (prev == null || !Float.valueOf(next).equals(Float.valueOf(prev))))
                res.add(new Presence(true, false));
        }
        else {
            res.add(new Presence(true, true));

            if (prev != null && !prev.equals(next))
                res.add(new Presence(false, true));

            // Widening int to long may put the new default outside the old input range.
            if (next != null && !next.equals(prev) && (!"int".equals(type.name()) || Ints.tryParse(next) != null))
                res.add(new Presence(true, false));
        }

        return res;
    }

    /** Whether the same argument counts towards a requirement or exclusion in each version. */
    private record Presence(boolean old, boolean cur) {
        // No-op.
    }
}
