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

package org.apache.ignite.compatibility.affinity;

import java.io.IOException;
import java.lang.reflect.Constructor;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URL;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import com.google.common.base.Defaults;
import com.google.common.reflect.ClassPath;
import org.apache.ignite.Ignite;
import org.apache.ignite.cache.affinity.AffinityFunction;
import org.apache.ignite.internal.IgniteVersionUtils;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.junit.Test;

/**
 * {@link AffinityCompatibilityTest} compares the results only for its inputs. A class of the affinity package that no key
 * or affinity function of the inputs uses, or a field that keeps its default value in all of them, takes no part in the
 * comparison, and a change in its behavior goes unnoticed. The tests here take the inputs of the current version, so they
 * also see the blocks of releases to come. A node builds the binary keys.
 */
public class AffinityCompatibilityCoverageTest extends GridCommonAbstractTest {
    /** {@inheritDoc} */
    @Override protected void beforeTestsStarted() throws Exception {
        super.beforeTestsStarted();

        startGrid(0);
    }

    /** Each top-level class of the affinity package that has objects is used by some key or affinity function. */
    @Test
    public void testEachClassCompared() throws Exception {
        Map<Class<?>, List<Object>> objsByCls = affinityObjectsByClass(grid(0));
        Set<String> notCompared = new TreeSet<>();

        for (Class<?> cls : affinityClasses()) {
            if (!objsByCls.containsKey(cls))
                notCompared.add(cls.getSimpleName());
        }

        assertTrue("No key or affinity function of AffinityCompatibilityTest uses these classes. " +
            "Add one to the block of the first version that has the class: " + notCompared, notCompared.isEmpty());
    }

    /**
     * Each field of such a class has a value other than the default in some object. With the default value in all objects,
     * a change in how other values work goes unnoticed.
     */
    @Test
    public void testEachFieldChangedInSomeObject() throws Exception {
        Set<String> dfltFields = new TreeSet<>();

        for (Map.Entry<Class<?>, List<Object>> e : affinityObjectsByClass(grid(0)).entrySet())
            dfltFields.addAll(fieldsWithDefaultValueOnly(e.getKey(), e.getValue()));

        assertTrue("These fields keep the default value in all keys and affinity functions of AffinityCompatibilityTest. " +
            "Add one with another value to the block of the first version that has the field. For a field calculated " +
            "from another one, change that one: " + dfltFields, dfltFields.isEmpty());
    }

    /**
     * @param ign Node to build binary keys on.
     * @return Objects of the affinity package classes among the keys and affinity functions of the current version,
     *      by the class.
     */
    private static Map<Class<?>, List<Object>> affinityObjectsByClass(Ignite ign) {
        Map<Class<?>, List<Object>> res = new HashMap<>();

        for (Object obj : AffinityCompatibilityTest.keysAndFunctions(ign, IgniteVersionUtils.VER)) {
            if (isAffinityClass(obj.getClass()))
                res.computeIfAbsent(obj.getClass(), cls -> new ArrayList<>()).add(obj);
        }

        return res;
    }

    /** @return Top-level classes of the affinity package that have objects: neither interfaces nor abstract classes. */
    private static List<Class<?>> affinityClasses() throws IOException {
        List<Class<?>> res = new ArrayList<>();

        for (ClassPath.ClassInfo info : ClassPath.from(AffinityFunction.class.getClassLoader())
            .getTopLevelClassesRecursive(AffinityFunction.class.getPackage().getName())) {
            Class<?> cls = info.load();

            if (!cls.isInterface() && !Modifier.isAbstract(cls.getModifiers()) && isAffinityClass(cls))
                res.add(cls);
        }

        return res;
    }

    /**
     * Tests of the affinity package are in the same package, but in another jar or directory.
     *
     * @param cls Class.
     * @return {@code true} if the class is in the affinity package of the product.
     */
    private static boolean isAffinityClass(Class<?> cls) {
        return cls.getName().startsWith(AffinityFunction.class.getPackage().getName() + '.') &&
            location(cls).equals(location(AffinityFunction.class));
    }

    /**
     * @param cls Class.
     * @return Jar or directory of the class.
     */
    private static URL location(Class<?> cls) {
        return cls.getProtectionDomain().getCodeSource().getLocation();
    }

    /**
     * @param cls Class.
     * @param objs Objects of the class.
     * @return Fields of the class and its superclasses, except static and transient ones, that have the default value in all
     *      objects. The default value is the value of a new object if the class has a public constructor without parameters,
     *      and {@code null}, 0 or {@code false} otherwise. In the second case a field that the constructor sets always counts
     *      as changed.
     */
    private static List<String> fieldsWithDefaultValueOnly(Class<?> cls, List<Object> objs) throws Exception {
        Object dflt = null;

        for (Constructor<?> ctor : cls.getConstructors()) {
            if (ctor.getParameterCount() == 0)
                dflt = ctor.newInstance();
        }

        List<String> res = new ArrayList<>();

        for (Class<?> c = cls; c != Object.class; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                if (Modifier.isStatic(f.getModifiers()) || Modifier.isTransient(f.getModifiers()))
                    continue;

                f.setAccessible(true);

                Object dfltVal = dflt != null ? f.get(dflt) : Defaults.defaultValue(f.getType());

                boolean changed = false;

                for (Object obj : objs)
                    changed |= !Objects.deepEquals(f.get(obj), dfltVal);

                if (!changed)
                    res.add(cls.getSimpleName() + "." + f.getName());
            }
        }

        return res;
    }
}
