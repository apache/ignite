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

package org.apache.ignite.internal.maintenance;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.ignite.internal.util.typedef.internal.S;
import org.apache.ignite.maintenance.MaintenanceTask;

/** Maintenance task state for logging. */
public class MaintenanceTaskState implements Comparable<MaintenanceTaskState> {
    /** */
    public enum State {
        /** Active {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance action}. */
        ACTIVE,

        /** {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance action} cancelled. */
        CANCELLED,

        /** Completed {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance action}. */
        COMPLETED,

        /** Completed {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance action} with false result. */
        COMPLETED_WITH_FALSE,

        /** Completed {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance action} with null result. */
        COMPLETED_WITH_NULL,

        /** Completed {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance action} with true result */
        COMPLETED_WITH_TRUE,

        /** Failed {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance action}. */
        FAILED,

        /** Skipped {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance stopping action}. */
        SKIPPED,
    }

    /** Maximum number of executed actions to log. */
    private static final int MAX_EXECUTED_ACTIONS = 10;

    /** Maintenance task. */
    private final MaintenanceTask task;

    /** Whether the task is registered in the active maintenance tasks. */
    private volatile boolean isRegistered = true;

    /** Lifecycles of executed maintenance task actions. */
    private final List<ActionLifecycle> executedActions = new CopyOnWriteArrayList<>();

    /** @param task {@link MaintenanceTask Maintenance task}. */
    public MaintenanceTaskState(MaintenanceTask task) {
        this.task = task;
    }

    /** @return {@link MaintenanceTask Maintenance task}. */
    public MaintenanceTask task() {
        return task;
    }

    /** @return {@code true} if the task is registered in the active tasks. */
    public boolean isRegistered() {
        return isRegistered;
    }

    /** Task unregistered from the active tasks. */
    public void unregistered() {
        isRegistered = false;
    }

    /** @return Executed actions lifecycles. */
    public List<ActionLifecycle> executedActionsLifecycles() {
        return new ArrayList<>(executedActions);
    }

    /**
     * Add current action lifecycle.
     * @param lifecycle Current executed action lifecycle.
     */
    public void addActionLifecycle(ActionLifecycle lifecycle) {
        lifecycle.recordState(State.ACTIVE);

        executedActions.add(lifecycle);

        while (executedActions.size() > MAX_EXECUTED_ACTIONS)
            executedActions.remove(0);
    }

    /** */
    private static String abbreviate(String str, int maxLength) {
        return str.length() <= maxLength ? str : str.substring(0, maxLength - 3) + "...";
    }

    /** */
    private static String escapeParameter(String value) {
        if (value == null)
            return "null";

        StringBuilder sb = new StringBuilder(value.length());

        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);

            switch (c) {
                case '"':
                    sb.append("\\\"");
                    break;

                case '\\':
                    sb.append("\\\\");
                    break;

                case '\n':
                    sb.append("\\n");
                    break;

                case '\r':
                    sb.append("\\r");
                    break;

                case '\t':
                    sb.append("\\t");
                    break;

                default:
                    if (Character.isISOControl(c))
                        sb.append(String.format("\\u%04x", (int)c));
                    else
                        sb.append(c);
            }
        }

        return sb.toString();
    }

    /** @return Executed actions string representation. */
    private String executedActionsToString() {
        List<ActionLifecycle> lifecycles = executedActionsLifecycles();

        if (lifecycles.isEmpty())
            return "[]";

        StringJoiner joiner = new StringJoiner(", ");

        for (ActionLifecycle lifecycle : lifecycles)
            joiner.add(lifecycle.toString());

        return "[" + joiner + "]";
    }

    /** */
    @Override public int compareTo(MaintenanceTaskState other) {
        return task.name().compareTo(other.task.name());
    }

    /** */
    @Override public boolean equals(Object o) {
        if (this == o)
            return true;

        if (o == null || getClass() != o.getClass())
            return false;

        MaintenanceTaskState that = (MaintenanceTaskState)o;

        return Objects.equals(task.name(), that.task.name());
    }

    /** */
    @Override public int hashCode() {
        return Objects.hash(task.name());
    }

    /** */
    @Override public String toString() {
        return S.toString(isRegistered() ? "Registered" : "Unregistered",
            "name", task().name(), false,
            "description", task().description(), false,
            "params", "[" + escapeParameter(abbreviate(task().parameters(), 1000)) + "]", false,
            "executedActions", executedActionsToString(), false);
    }

    /** */
    public static final class ActionLifecycle {
        /** Name of the maintenance task action. */
        private final String actionName;

        /** States recorded during the action execution. */
        private final List<State> states = new CopyOnWriteArrayList<>();

        /** */
        public ActionLifecycle(String actionName) {
            this.actionName = actionName;
        }

        /** */
        public String actionName() {
            return actionName;
        }

        /** */
        public List<State> states() {
            return Collections.unmodifiableList(states);
        }

        /** */
        public void recordState(State state) {
            states.add(state);
        }

        /** */
        @Override public String toString() {
            StringJoiner joiner = new StringJoiner("->");

            for (State state : states())
                joiner.add(state.name());

            return actionName + "=" + joiner;
        }
    }
}
