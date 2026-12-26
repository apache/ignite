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

import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import javax.cache.event.CacheEntryEvent;
import org.apache.ignite.IgniteEvents;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.cache.query.ContinuousQuery;
import org.apache.ignite.cache.query.QueryCursor;
import org.apache.ignite.cluster.ClusterNode;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.events.DiscoveryEvent;
import org.apache.ignite.internal.IgniteInterruptedCheckedException;
import org.apache.ignite.lang.IgnitePredicate;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;

import static org.apache.ignite.cache.CacheAtomicityMode.TRANSACTIONAL;
import static org.apache.ignite.cache.CacheWriteSynchronizationMode.FULL_SYNC;
import static org.apache.ignite.compatibility.ru.scenarios.RollingUpgradeConfig.PARTS;
import static org.apache.ignite.events.EventType.EVT_NODE_FAILED;
import static org.apache.ignite.events.EventType.EVT_NODE_JOINED;
import static org.apache.ignite.events.EventType.EVT_NODE_LEFT;
import static org.apache.ignite.testframework.GridTestUtils.waitForCondition;

/** Tests continuous query notifications and discovery events while servers are replaced. */
public class RollingUpgradeSubscriptionTest extends AbstractRollingUpgradeStorageTest {
    /** Cache updated to trigger continuous query notifications. */
    private static final String CACHE = "ru-subscriptions";

    /** Checks that both subscriptions keep delivering events after server replacements. */
    @Test
    public void testSubscriptions() throws Exception {
        runScenario(new RollingUpgradeConfig(storage), null, new EventListenerWorkload(), new ContinuousQueryWorkload());
    }

    /** Keeps one continuous query open per client and checks the notification for each test write. */
    private static class ContinuousQueryWorkload extends PeriodicWorkload {
        /** Pending notifications keyed by the cache key written by the test. */
        private Map<Integer, CompletableFuture<Void>> pending;

        /** Cursor that keeps the subscription open until the client stops. */
        private QueryCursor<?> cursor;

        /** {@inheritDoc} */
        @Override void prepareOnClientX(RollingUpgradeNode ctx) {
            ctx.node().createCache(new CacheConfiguration<Integer, Integer>(CACHE)
                .setAffinity(new RendezvousAffinityFunction(false, PARTS))
                .setBackups(1).setAtomicityMode(TRANSACTIONAL).setWriteSynchronizationMode(FULL_SYNC));
        }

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
        @Override boolean run(RollingUpgradeNode ctx, @Nullable ClusterNode target) throws Exception {
            int key = ctx.nextKey(CACHE, target);
            CompletableFuture<Void> fut = new CompletableFuture<>();

            // The event may arrive before put returns. Unique keys keep background and targeted writes separate.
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

    /** Checks discovery events for every topology version since the client registered its listener. */
    private static class EventListenerWorkload extends Workload {
        /** Client-local event source. */
        private IgniteEvents evts;

        /** Listener removed before the client leaves the cluster. */
        private IgnitePredicate<DiscoveryEvent> listener;

        /** Topology versions reported by the listener, used to detect missing events. */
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

                assertTrue("Missing discovery event " + expected,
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
