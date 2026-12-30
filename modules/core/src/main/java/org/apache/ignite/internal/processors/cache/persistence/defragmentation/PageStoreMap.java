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

package org.apache.ignite.internal.processors.cache.persistence.defragmentation;

import java.util.Arrays;
import java.util.Collection;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.IgniteException;
import org.apache.ignite.internal.pagemem.store.PageStore;
import org.apache.ignite.internal.pagemem.store.PageStoreCollection;
import org.apache.ignite.internal.processors.cache.persistence.StorageException;
import org.apache.ignite.internal.util.collection.IntMap;
import org.apache.ignite.internal.util.collection.IntRWHashMap;
import org.apache.ignite.internal.util.typedef.internal.S;
import org.apache.ignite.internal.util.typedef.internal.U;

/** */
class PageStoreMap implements PageStoreCollection {
    /** GroupId -> PartId -> PageStore */
    private final IntMap<IntMap<PageStore>> grpPageStoresMap = new IntRWHashMap<>();

    /** */
    public void addPageStore(
        int grpId,
        int partId,
        PageStore pageStore
    ) {
        IntMap<PageStore> pageStoresMap = grpPageStoresMap.get(grpId);

        if (pageStoresMap == null) {
            grpPageStoresMap.putIfAbsent(grpId, new IntRWHashMap<>());

            pageStoresMap = grpPageStoresMap.get(grpId);
        }

        pageStoresMap.put(partId, pageStore);
    }

    /** Remove from map and stop page store. */
    public void removePageStore(
        int grpId,
        int partId
    ) {
        IntMap<PageStore> pageStoresMap = grpPageStoresMap.get(grpId);

        PageStore store = pageStoresMap == null ? null : pageStoresMap.get(partId);

        if (store == null)
            return;

        try {
            store.stop(false);

            pageStoresMap.remove(partId);
        }
        catch (StorageException e) {
            // After a failed force(), FilePageStore.close() skips force() and closes the file.
            U.closeWithSuppressingException(store, e);

            throw new IgniteException(e);
        }
    }

    /** Remove from map and stop all registered page stores for given group. */
    public void clear(int grpId) {
        clearGroups(grpId);
    }

    /** Remove from map and stop all registered page stores. */
    public void clear() {
        clearGroups(grpPageStoresMap.keys());
    }

    /** Try to close all stores even if one fails. */
    private void clearGroups(int... grpIds) {
        RuntimeException err = null;

        for (int grpId : grpIds) {
            IntMap<PageStore> pageStoresMap = grpPageStoresMap.get(grpId);

            if (pageStoresMap == null)
                continue;

            for (int partId : pageStoresMap.keys()) {
                try {
                    removePageStore(grpId, partId);
                }
                catch (RuntimeException e) {
                    err = U.addSuppressed(err, e);
                }
            }

            if (pageStoresMap.isEmpty())
                grpPageStoresMap.remove(grpId);
        }

        if (err != null)
            throw err;
    }

    /** {@inheritDoc} */
    @Override public PageStore getStore(int grpId, int partId) throws IgniteCheckedException {
        IntMap<PageStore> partPageStoresMap = grpPageStoresMap.get(grpId);

        if (partPageStoresMap == null) {
            throw new IgniteCheckedException(S.toString("Page store map not found. ",
                "grpId", grpId, false,
                "partId", partId, false,
                "keys", Arrays.toString(grpPageStoresMap.keys()), false,
                "this", hashCode(), false
            ));
        }

        PageStore pageStore = partPageStoresMap.get(partId);

        if (pageStore == null) {
            throw new IgniteCheckedException(S.toString("Page store not found. ",
                "grpId", grpId, false,
                "partId", partId, false,
                "keys", Arrays.toString(partPageStoresMap.keys()), false,
                "this", hashCode(), false
            ));
        }

        return pageStore;
    }

    /** {@inheritDoc} */
    @Override public Collection<PageStore> getStores(int grpId) throws IgniteCheckedException {
        IntMap<PageStore> partPageStoresMap = grpPageStoresMap.get(grpId);

        if (partPageStoresMap == null) {
            throw new IgniteCheckedException(S.toString("Page store map not found. ",
                "grpId", grpId, false,
                "keys", Arrays.toString(grpPageStoresMap.keys()), false,
                "this", hashCode(), false
            ));
        }

        return partPageStoresMap.values();
    }
}
