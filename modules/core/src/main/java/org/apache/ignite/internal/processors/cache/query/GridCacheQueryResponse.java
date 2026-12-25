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

package org.apache.ignite.internal.processors.cache.query;

import java.util.Collection;
import org.apache.ignite.internal.Marshalled;
import org.apache.ignite.internal.Order;
import org.apache.ignite.internal.cache.query.index.IndexQueryResultMeta;
import org.apache.ignite.internal.processors.cache.GridCacheDeployable;
import org.apache.ignite.internal.processors.cache.GridCacheIdMessage;
import org.apache.ignite.internal.util.ErrorMessage;
import org.apache.ignite.internal.util.typedef.internal.S;
import org.jetbrains.annotations.Nullable;

/**
 * Page of cache query response.
 */
public class GridCacheQueryResponse extends GridCacheIdMessage implements GridCacheDeployable {
    /** */
    @Order(0)
    boolean finished;

    /** */
    @Order(1)
    long reqId;

    /** */
    @Order(2)
    @Nullable ErrorMessage errMsg;

    /** */
    @Order(3)
    boolean fields;

    /** */
    @Order(4)
    IndexQueryResultMeta idxQryMetadata;

    /** */
    @Order(5)
    Collection<byte[]> dataBytes;

    /** */
    @Marshalled("dataBytes")
    Collection<Object> data;

    /**
     * Empty constructor.
     */
    public GridCacheQueryResponse() {
        //No-op.
    }

    /**
     * @param cacheId Cache ID.
     * @param reqId Request id.
     * @param finished Last response or not.
     * @param fields Fields query or not.
     * @param data Query data.
     */
    public GridCacheQueryResponse(int cacheId, long reqId, boolean finished, boolean fields, @Nullable Collection<?> data) {
        this.cacheId = cacheId;
        this.reqId = reqId;
        this.finished = finished;
        this.fields = fields;
        this.data = (Collection<Object>)data;
    }

    /**
     * @param cacheId Cache ID.
     * @param reqId Request id.
     * @param err Error.
     */
    public GridCacheQueryResponse(int cacheId, long reqId, Throwable err) {
        this.cacheId = cacheId;
        this.reqId = reqId;
        errMsg = new ErrorMessage(err);

        finished = true;
    }

    /**
     * @return IndexQuery metadata.
     */
    public IndexQueryResultMeta indexQueryMetadata() {
        return idxQryMetadata;
    }

    /**
     * @param idxQryMetadata IndexQuery metadata.
     */
    public void indexQueryMetadata(IndexQueryResultMeta idxQryMetadata) {
        this.idxQryMetadata = idxQryMetadata;
    }

    /**
     * @return Query data.
     */
    public Collection<Object> data() {
        return data;
    }

    /** @return If this is last response for this request or not. */
    public boolean finished() {
        return finished;
    }

    /**
     * @return Request id.
     */
    public long requestId() {
        return reqId;
    }

    /** {@inheritDoc} */
    @Override public @Nullable Throwable error() {
        return ErrorMessage.error(errMsg);
    }

    /**
     * @return If fields query.
     */
    public boolean fields() {
        return fields;
    }

    /** {@inheritDoc} */
    @Override public String toString() {
        return S.toString(GridCacheQueryResponse.class, this);
    }
}
