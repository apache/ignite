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

package org.apache.ignite.marshaller.jdk;

import java.io.InputStream;
import org.apache.ignite.IgniteCheckedException;
import org.apache.ignite.internal.util.CommonUtils;
import org.apache.ignite.marshaller.Marshaller;

/**
 * Implementation of {@link org.apache.ignite.marshaller.Marshaller} based on JDK serialization mechanism.
 */
public interface JdkMarshaller extends Marshaller {
    /**
     * Unmarshals object from byte array using {@link CommonUtils#gridClassLoader()}.
     *
     * @param <T> Type of unmarshalled object.
     * @param arr Byte array.
     * @return Unmarshalled object.
     * @throws IgniteCheckedException If unmarshalling failed.
     */
    public default <T> T unmarshal(byte[] arr) throws IgniteCheckedException {
        return unmarshal(arr, null);
    }

    /**
     * Unmarshals object from the input stream using {@link CommonUtils#gridClassLoader()}.
     * This method should not close given input stream.
     *
     * @param <T> Type of unmarshalled object.
     * @param in Input stream.
     * @return Unmarshalled object.
     * @throws IgniteCheckedException If unmarshalling failed.
     */
    public default <T> T unmarshal(InputStream in) throws IgniteCheckedException {
        return unmarshal(in, null);
    }
}
