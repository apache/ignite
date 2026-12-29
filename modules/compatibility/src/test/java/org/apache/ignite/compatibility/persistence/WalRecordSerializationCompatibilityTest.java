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

package org.apache.ignite.compatibility.persistence;

import java.io.File;
import java.io.Serializable;
import java.nio.file.Files;
import java.util.Collection;
import java.util.List;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteException;
import org.apache.ignite.cluster.ClusterState;
import org.apache.ignite.compatibility.persistence.WalSegments.ExportedGroupKey;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.DataRegionConfiguration;
import org.apache.ignite.configuration.DataStorageConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.lang.IgniteInClosure;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import static org.apache.ignite.compatibility.IgniteReleasedVersion.VER_2_18_0;
import static org.apache.ignite.compatibility.IgniteReleasedVersion.since;
import static org.apache.ignite.internal.processors.cache.persistence.snapshot.dump.AbstractCacheDumpTest.encryptionSpi;

/**
 * The old node writes the WAL and reads it back to establish the expected values and verify sample completeness.
 * The current version reads the same segments offline. Starting a node on the old persistent store
 * is covered by {@link PersistenceBasicCompatibilityTest}.
 */
@RunWith(Parameterized.class)
public class WalRecordSerializationCompatibilityTest extends IgnitePersistenceCompatibilityAbstractTest {
    /** Both JVMs use this ID to locate the same WAL files. */
    private static final String CONSISTENT_ID = "walRecordCompatibilityNode";

    /** Stores the old node's results until the test finishes. */
    @Rule public final TemporaryFolder tmp = new TemporaryFolder();

    /** */
    @Parameterized.Parameter
    public String oldVer;

    /** @return Releases whose WAL the current version must read. */
    @Parameterized.Parameters(name = "oldVer={0}")
    public static Collection<String> versions() {
        return since(VER_2_18_0);
    }

    /** Both readers must decode the same records from unencrypted WAL segments. */
    @Test
    public void testOldRecordsReadByCurrent() throws Exception {
        List<WalSnapshot> readByOld = runOnOldNode(cfg -> persistent(cfg), oldNode -> {
            oldNode.createCache(DEFAULT_CACHE_NAME);

            WalFormats formats = WalFormats.discover(oldNode, DEFAULT_CACHE_NAME);
            WalRecordSamples samples = WalRecordSamples.generate(oldNode, DEFAULT_CACHE_NAME, formats);
            WalCoverage coverage = new WalCoverage(formats, samples.entries());
            WalSegments segments = WalSegments.dedicated(oldNode);

            segments.write(oldNode, samples.records());

            return coverage.readPayloads(segments::readOffline);
        });

        List<WalSnapshot> readByCur = WalSegments.dedicated(CONSISTENT_ID).readOffline(WalSnapshot::capture);

        WalSnapshot.assertCompatible("Unencrypted WAL", readByOld, readByCur);
    }

    /** Both readers must decode the encrypted WAL segments with the group key and preserve placeholders without it. */
    @Test
    public void testOldEncryptedRecordsReadByCurrent() throws Exception {
        EncryptedWalRead oldWal = runOnOldNode(cfg -> persistentEncrypted(cfg), oldNode -> {
            oldNode.createCache(encryptedCache());

            WalFormats formats = WalFormats.discover(oldNode, DEFAULT_CACHE_NAME);
            WalRecordSamples samples = WalRecordSamples.generate(oldNode, DEFAULT_CACHE_NAME, formats);
            WalCoverage coverage = new WalCoverage(formats, samples.entries());
            WalSegments segments = WalSegments.dedicated(oldNode);

            segments.write(oldNode, samples.records());

            List<WalSnapshot> withKeys = coverage.readPayloads(hnd -> segments.readWithNode(oldNode, hnd));
            List<WalSnapshot> withoutKeys = coverage.readEncryptedPlaceholders(segments::readOffline);

            return new EncryptedWalRead(withKeys, withoutKeys, WalSegments.exportGroupKey(oldNode, DEFAULT_CACHE_NAME));
        });

        WalSegments segments = WalSegments.dedicated(CONSISTENT_ID);

        List<WalSnapshot> curWithKeys = segments.readOfflineWithKey(oldWal.groupKey(), WalSnapshot::capture);
        List<WalSnapshot> curWithoutKeys = segments.readOffline(WalSnapshot::capture);

        WalSnapshot.assertCompatible("Encrypted WAL with keys", oldWal.withKeys(), curWithKeys);
        WalSnapshot.assertCompatible("Encrypted WAL without keys", oldWal.withoutKeys(), curWithoutKeys);
    }

    /** Stops the old node before returning its result or rethrowing its failure in the test JVM. */
    private <T> T runOnOldNode(
        IgniteInClosure<IgniteConfiguration> cfgClo,
        TestIgniteCallable<T> action
    ) throws Exception {
        File resFile = tmp.newFile();

        try {
            startGrid(1, oldVer, cfgClo, remoteAction(resFile, action));
        }
        finally {
            stopAllGrids();
        }

        Object res = U.fromBytes(Files.readAllBytes(resFile.toPath()));

        if (res instanceof Error err)
            throw err;

        if (res instanceof Exception ex)
            throw ex;

        return (T)res;
    }

    /** Wraps {@code action} into a serializable closure without capturing the test instance. */
    private static IgniteInClosure<Ignite> remoteAction(
        File resFile,
        TestIgniteCallable<?> action
    ) {
        return node -> {
            Serializable res;

            try {
                node.cluster().state(ClusterState.ACTIVE);

                res = (Serializable)action.call(node);
            }
            catch (Throwable t) {
                res = t;
            }

            try {
                Files.write(resFile.toPath(), U.toBytes(res));
            }
            catch (Exception e) {
                throw new IgniteException(e);
            }
        };
    }

    /** */
    private static void persistent(IgniteConfiguration cfg) {
        cfg.setLocalHost("127.0.0.1");
        cfg.setConsistentId(CONSISTENT_ID);
        cfg.setDataStorageConfiguration(new DataStorageConfiguration()
            .setDefaultDataRegionConfiguration(new DataRegionConfiguration().setPersistenceEnabled(true)));
    }

    /** */
    private static void persistentEncrypted(IgniteConfiguration cfg) {
        persistent(cfg);

        cfg.setEncryptionSpi(encryptionSpi());
    }

    /** A named group keeps the group ID distinct from the cache ID when testing encryption. */
    private static CacheConfiguration<?, ?> encryptedCache() {
        return new CacheConfiguration<>(DEFAULT_CACHE_NAME).setGroupName("wal-group").setEncryptionEnabled(true);
    }

    /** Reference records read on the old node with and without keys, plus the key needed to decode the WAL offline. */
    private record EncryptedWalRead(
        List<WalSnapshot> withKeys,
        List<WalSnapshot> withoutKeys,
        ExportedGroupKey groupKey
    ) implements Serializable { }
}
