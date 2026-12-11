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
 * also see the block of the next release. A node builds the binary keys.
 */
public class AffinityCompatibilityCoverageTest extends GridCommonAbstractTest {
    /** {@inheritDoc} */
    @Override protected void beforeTestsStarted() throws Exception {
        super.beforeTestsStarted();

        startGrid(0);
    }

    /** Each concrete top-level class of the affinity package is used by some key or affinity function. */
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
     * Each field of such a class takes at least two values in the objects. With the default value in all objects, a change
     * in how other values work goes unnoticed. Of two values, one is not the default, even if the class has no constructor
     * that shows the default.
     */
    @Test
    public void testEachFieldTakesTwoValues() throws Exception {
        Set<String> oneValFields = new TreeSet<>();

        for (Map.Entry<Class<?>, List<Object>> e : affinityObjectsByClass(grid(0)).entrySet())
            oneValFields.addAll(fieldsWithOneValue(e.getKey(), e.getValue()));

        assertTrue("These fields keep one value in all keys and affinity functions of AffinityCompatibilityTest. " +
            "Add one with another value to the block of the first version that has the field. For a field calculated " +
            "from another one, change that one: " + oneValFields, oneValFields.isEmpty());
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

    /** @return Concrete top-level classes of the affinity package: neither interfaces nor abstract classes. */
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
     * The product has classes of the package in several modules. Core tests lie in the package too, in the jar or directory
     * of {@link GridCommonAbstractTest}.
     *
     * @param cls Class.
     * @return {@code true} if the class is in the affinity package of the product.
     */
    private static boolean isAffinityClass(Class<?> cls) {
        return cls.getName().startsWith(AffinityFunction.class.getPackage().getName() + '.') &&
            !location(cls).equals(location(GridCommonAbstractTest.class));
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
     * @return Fields of the class and its superclasses, except static and transient ones, that have the same value in all
     *      objects.
     */
    private static List<String> fieldsWithOneValue(Class<?> cls, List<Object> objs) throws Exception {
        List<String> res = new ArrayList<>();

        for (Class<?> c = cls; c != Object.class; c = c.getSuperclass()) {
            for (Field f : c.getDeclaredFields()) {
                if (Modifier.isStatic(f.getModifiers()) || Modifier.isTransient(f.getModifiers()))
                    continue;

                f.setAccessible(true);

                Object firstVal = f.get(objs.get(0));
                boolean oneVal = true;

                for (Object obj : objs)
                    oneVal &= Objects.deepEquals(f.get(obj), firstVal);

                if (oneVal)
                    res.add(cls.getSimpleName() + "." + f.getName());
            }
        }

        return res;
    }
}
