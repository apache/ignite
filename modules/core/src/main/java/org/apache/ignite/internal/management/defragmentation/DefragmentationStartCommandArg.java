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

package org.apache.ignite.internal.management.defragmentation;

import org.apache.ignite.internal.Order;
import org.apache.ignite.internal.management.api.Argument;
import org.apache.ignite.internal.management.defragmentation.DefragmentationCommand.DefragmentationStatusCommandArg;

/** Arguments for starting defragmentation without a restart. */
public class DefragmentationStartCommandArg extends DefragmentationStatusCommandArg {
    /** */
    private static final long serialVersionUID = 0;

    /** Caches to defragment. */
    @Order(0)
    @Argument(example = "cache1,cache2,cache3", optional = true)
    String[] caches;

    /** @return Caches to defragment. */
    public String[] caches() {
        return caches;
    }

    /** @param caches Caches to defragment. */
    public void caches(String[] caches) {
        this.caches = caches;
    }
}
