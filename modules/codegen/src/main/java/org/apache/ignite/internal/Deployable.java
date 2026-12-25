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

package org.apache.ignite.internal;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a field of a cache message whose value is a user object (or an array or a collection of user objects) that
 * must be deployed before the message is sent.
 *
 * @see Marshalled
 */
@Retention(RetentionPolicy.CLASS)
@Target(ElementType.FIELD)
public @interface Deployable {
    /**
     * Name of the companion wire field. Can be omitted for a {@link Marshalled} field with a single companion: the
     * companion named by {@link Marshalled#value()} is used then.
     */
    String value() default "";
}
