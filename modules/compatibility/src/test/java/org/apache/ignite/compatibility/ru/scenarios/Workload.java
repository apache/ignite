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

/** Base class for workloads that exercise Ignite APIs at each stage of a rolling upgrade or rollback. */
abstract class Workload {
    /**
     * Verify that the workload can complete on the current topology before advancing to the next step.
     *
     * @param ctx Node executing this step.
     * @throws Exception If the operation cannot complete.
     */
    abstract void check(RollingUpgradeNode ctx) throws Exception;

    /** Initialize shared resources once on the Ignite ver. X client before RU starts. */
    void prepareOnClientX(RollingUpgradeNode ctx) {
        // No-op.
    }

    /** Initialize the workload on each client when it joins the cluster. */
    void start(RollingUpgradeNode ctx) {
        // No-op.
    }

    /** Release client-local resources before the client leaves the cluster. */
    void stop() {
        // No-op.
    }

    /** Release shared resources on the remaining client, which may run in a different JVM than {@link #prepareOnClientX}. */
    void finish(RollingUpgradeNode ctx) {
        // No-op.
    }
}
