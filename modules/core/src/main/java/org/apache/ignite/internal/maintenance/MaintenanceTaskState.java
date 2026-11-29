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
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.ignite.maintenance.MaintenanceTask;

/** Maintenance task state for logging. */
public class MaintenanceTaskState {
    /** */
    public enum State {
        /** Active {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance task action}. */
        ACTIVE,

        /** {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance task action} cancelled. */
        CANCELLED,

        /** Completed {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance task action}. */
        COMPLETED,

        /** Failed {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance task action}. */
        FAILED,

        /** Skipped {@link org.apache.ignite.maintenance.MaintenanceAction Maintenance task stopping action}. */
        SKIPPED,
    }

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
        executedActions.add(lifecycle);
    }

    /** */
    @Override public String toString() {
        List<ActionLifecycle> lifecycles = executedActionsLifecycles();

        StringBuilder sb = new StringBuilder()
            .append("    ^-- ")
            .append(isRegistered() ? "REGISTERED" : "UNREGISTERED")
            .append(" name=").append(task().name())
            .append(", description=").append(task().description())
            .append(", params=[").append(task().parameters()).append("]");

        if (!lifecycles.isEmpty()) {
            sb.append(", executedActions=[");

            boolean firstAction = true;

            for (ActionLifecycle lifecycle : lifecycles) {
                if (!firstAction)
                    sb.append(", ");

                firstAction = false;

                sb.append(lifecycle.actionName()).append("=");

                boolean firstState = true;

                for (var state : lifecycle.states()) {
                    if (!firstState)
                        sb.append("->");

                    firstState = false;

                    sb.append(state.name());
                }
            }

            sb.append("]");
        }

        return sb.toString();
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
        public void state(State state) {
            states.add(state);
        }
    }
}
