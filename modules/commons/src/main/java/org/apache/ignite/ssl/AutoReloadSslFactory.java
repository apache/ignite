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

package org.apache.ignite.ssl;

import java.util.concurrent.TimeUnit;

/**
 * Automatic reload settings of an SSL context factory. Ignite reads them from the factories of its transports:
 * {@link AbstractSslContextFactory} implements this interface, and a Jetty factory of the HTTP REST endpoint can implement
 * it to change its settings. A Jetty factory that does not implement it keeps automatic reload enabled with the lead time
 * {@link #DFLT_AUTO_RELOAD_BEFORE_EXPIRY_MS}. The reload command reloads a factory either way.
 */
public interface AutoReloadSslFactory {
    /** Default lead time for automatic certificate reload: 7 days. */
    public static final long DFLT_AUTO_RELOAD_BEFORE_EXPIRY_MS = TimeUnit.DAYS.toMillis(7);

    /** @return Whether Ignite reloads the factory before its certificates expire. Changes require a node restart. */
    public boolean isAutoReloadEnabled();

    /**
     * @return How long before the earliest certificate expiry in the private key chains automatic reload becomes due,
     *     in milliseconds. Must be positive.
     */
    public long getAutoReloadBeforeExpiryMs();
}
