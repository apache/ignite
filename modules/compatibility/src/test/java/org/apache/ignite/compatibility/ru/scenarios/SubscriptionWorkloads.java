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

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import javax.cache.event.CacheEntryEvent;
import org.apache.ignite.IgniteEvents;
import org.apache.ignite.cache.query.ContinuousQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.events.DiscoveryEvent;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.lang.IgnitePredicate;
import org.junit.Assert;

import static org.apache.ignite.compatibility.ru.scenarios.CacheWorkloads.CACHE;
import static org.apache.ignite.events.EventType.EVT_NODE_FAILED;
import static org.apache.ignite.events.EventType.EVT_NODE_JOINED;
import static org.apache.ignite.events.EventType.EVT_NODE_LEFT;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Tests discovery listeners and continuous queries during RU/RD. */
class SubscriptionWorkloads {
    /** */
    private SubscriptionWorkloads() {
        // No-op.
    }

    /** @return Subscriptions active for the lifetime of each client. */
    static List<Workload> create() {
        return List.of(new EventListenerWorkload(), new ContinuousQueryWorkload());
    }

    /** One continuous query per client, shared by periodic and per-topology checks. */
    private static class ContinuousQueryWorkload extends PeriodicWorkload {
        /** Futures awaiting continuous query events for each cache key. */
        private Map<Integer, CompletableFuture<Void>> pending;

        /** Subscription retained until the client stops. */
        private QueryCursor<?> cursor;

        /** {@inheritDoc} */
        @Override void start(RollingUpgradeNode ctx) {
            pending = new ConcurrentHashMap<>();

            ContinuousQuery<Integer, Integer> qry = new ContinuousQuery<>();

            qry.setLocalListener(evts -> {
                for (CacheEntryEvent<? extends Integer, ? extends Integer> evt : evts) {
                    CompletableFuture<Void> fut = pending.get(evt.getKey());

                    if (fut != null && evt.getKey().equals(evt.getValue()))
                        fut.complete(null);
                }
            });

            cursor = ctx.node().<Integer, Integer>cache(CACHE).query(qry);
        }

        /** {@inheritDoc} */
        @Override protected Collection<ClusterNode> targets(RollingUpgradeNode ctx) {
            return ctx.primaryServers(CACHE);
        }

        /** {@inheritDoc} */
        @Override boolean run(RollingUpgradeNode ctx, ClusterNode target) throws Exception {
            int key = ctx.nextKey(CACHE, target);
            CompletableFuture<Void> fut = new CompletableFuture<>();

            pending.put(key, fut);

            try {
                ctx.node().cache(CACHE).put(key, key);

                // Backup notifications may be delivered only after discovery detects the primary's departure.
                fut.get(ctx.operationTimeout(), TimeUnit.MILLISECONDS);

                return true;
            }
            finally {
                pending.remove(key);
            }
        }

        /** {@inheritDoc} */
        @Override void stop() {
            if (cursor != null)
                cursor.close();
        }
    }

    /** Checks discovery events for every topology version since registration, including those reached during rollback. */
    private static class EventListenerWorkload extends Workload {
        /** Client-local event source. */
        private IgniteEvents evts;

        /** Subscription to remove before leaving the cluster. */
        private IgnitePredicate<DiscoveryEvent> listener;

        /** Topology versions reported by the discovery listener, used to detect missing events. */
        private Set<Long> observed;

        /** Last verified topology version. */
        private long checkedVer;

        /** {@inheritDoc} */
        @Override void start(RollingUpgradeNode ctx) {
            observed = ConcurrentHashMap.newKeySet();
            checkedVer = ctx.node().cluster().topologyVersion();
            evts = ctx.node().events();
            listener = evt -> {
                observed.add(evt.topologyVersion());

                return true;
            };

            evts.localListen(listener, EVT_NODE_JOINED, EVT_NODE_LEFT, EVT_NODE_FAILED);
        }

        /** {@inheritDoc} */
        @Override void check(RollingUpgradeNode ctx) throws IgniteInterruptedCheckedException {
            long cur = ctx.node().cluster().topologyVersion();

            while (checkedVer < cur) {
                long expected = checkedVer + 1;

                Assert.assertTrue("Missing discovery event " + expected,
                    waitForCondition(() -> observed.contains(expected), ctx.operationTimeout()));
                checkedVer = expected;
            }
        }

        /** {@inheritDoc} */
        @Override void stop() {
            if (evts != null)
                evts.stopLocalListen(listener, EVT_NODE_JOINED, EVT_NODE_LEFT, EVT_NODE_FAILED);
        }
    }
}
