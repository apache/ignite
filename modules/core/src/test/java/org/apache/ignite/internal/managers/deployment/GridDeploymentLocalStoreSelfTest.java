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

package org.apache.ignite.internal.managers.deployment;

import java.io.Serializable;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentMap;
import org.apache.ignite.compute.ComputeJob;
import org.apache.ignite.compute.ComputeJobResult;
import org.apache.ignite.compute.ComputeTask;
import org.apache.ignite.compute.ComputeTaskName;
import org.apache.ignite.compute.ComputeTaskSplitAdapter;
import org.apache.ignite.internal.IgniteDeploymentCheckedException;
import org.apache.ignite.internal.util.typedef.internal.U;
import org.apache.ignite.testframework.GridTestUtils;
import org.apache.ignite.testframework.junits.GridTestKernalContext;
import org.apache.ignite.testframework.junits.common.GridCommonAbstractTest;
import org.jsr166.ConcurrentLinkedHashMap;
import org.junit.Test;

/**
 * Local deployment store test.
 */
public class GridDeploymentLocalStoreSelfTest extends GridCommonAbstractTest {
    /** */
    private GridDeploymentLocalStore store;

    /** {@inheritDoc} */
    @Override protected void beforeTest() throws Exception {
        GridTestKernalContext ctx = newContext();

        store = new GridDeploymentLocalStore(ctx, new GridDeploymentCommunication(ctx, log));
    }

    /**
     * @param taskCls Task class.
     * @throws Exception If failed.
     */
    private void deploy(Class<? extends ComputeTask<?, ?>> taskCls) throws Exception {
        GridTestUtils.invoke(store, "register", taskCls.getClassLoader(), taskCls);
    }

    /**
     * @throws Exception If failed.
     */
    @SuppressWarnings({"TooBroadScope"})
    @Test
    public void testDeploy() throws Exception {
        String taskName = "GridDeploymentTestTask";

        Class<? extends ComputeTask<?, ?>> task = GridDeploymentTestTask.class;

        deploy(task);

        checkResourceRegisteredInSpi(task.getClassLoader(), taskName, store, true);

        Map<String, String> rcsMap = new HashMap<>(2);
        rcsMap.put(taskName, task.getName());
        rcsMap.put(task.getName(), task.getName());

        // Note we use task name instead of class name.
        DeploymentResource t1 = U.invoke(
            store.getClass(),
            store,
            "findResource0",
            rcsMap,
            taskName,
            task.getClassLoader()
        );

        assertNotNull(t1);

        assertSame(t1.getResourceClass(), task);

        assertEquals(t1.getName(), taskName);

        store.explicitUndeploy(null, taskName);

        checkResourceRegisteredInSpi(task.getClassLoader(), taskName, store, false);
        checkResourceRegisteredInSpi(task.getClassLoader(), task.getName(), store, false);
    }

    /**
     * @throws Exception If failed.
     */
    @SuppressWarnings({"TooBroadScope"})
    @Test
    public void testRedeploy() throws Exception {
        String taskName = "GridDeploymentTestTask";

        // Test versioned redeploy.
        Class<? extends ComputeTask<?, ?>> t1 = GridDeploymentTestTask.class;
        Class<? extends ComputeTask<?, ?>> t2 = GridDeploymentTestTask1.class;

        deploy(t1);

        try {
            deploy(t2);

            assert false : "Exception must be thrown for registering with the same name.";
        }
        catch (IgniteDeploymentCheckedException ignored) {
            // No-op.
        }

        store.explicitUndeploy(null, "GridDeploymentTestTask");

        checkResourceRegisteredInSpi(t1.getClassLoader(), "GridDeploymentTestTask", store, false);

        deploy(t1);

        try {
            deploy(t2);

            assert false : "Exception must be thrown for registering with the same name.";
        }
        catch (IgniteDeploymentCheckedException ignored) {
            // No-op.
        }

        store.explicitUndeploy(null, t1.getName());

        checkResourceRegisteredInSpi(t1.getClassLoader(), taskName, store, false);
        checkResourceRegisteredInSpi(t1.getClassLoader(), t1.getName(), store, false);
    }

    /**
     * Checks the resource is registered in SPI.
     *
     * @param tstClsLdr Class loader.
     * @param taskName Name of resource.
     * @param store Deployment store.
     * @param registered True id the resource registered, false otherwise.
     */
    private void checkResourceRegisteredInSpi(ClassLoader tstClsLdr, String taskName, GridDeploymentLocalStore store, boolean registered) {
        ConcurrentLinkedHashMap<ClassLoader, ConcurrentMap<String, String>> ldrRsrcs = U.field(store, "ldrRsrcs");

        ConcurrentMap<String, String> rcsAliasMap = ldrRsrcs.get(tstClsLdr);

        if (registered)
            assertNotNull(rcsAliasMap.get(taskName));
        else
            assertTrue(rcsAliasMap == null || rcsAliasMap.get(taskName) == null);
    }

    /**
     *
     */
    @SuppressWarnings({"PublicInnerClass", "InnerClassMayBeStatic"})
    @ComputeTaskName(value = "GridDeploymentTestTask")
    public class GridDeploymentTestTask extends ComputeTaskSplitAdapter<Object, Object> {
        /** {@inheritDoc} */
        @Override protected Collection<? extends ComputeJob> split(int gridSize, Object arg) {
            return null;
        }

        /** {@inheritDoc} */
        @Override public Serializable reduce(List<ComputeJobResult> results) {
            return null;
        }
    }

    /**
     *
     */
    @SuppressWarnings({"PublicInnerClass", "InnerClassMayBeStatic"})
    @ComputeTaskName(value = "GridDeploymentTestTask")
    public class GridDeploymentTestTask1 extends ComputeTaskSplitAdapter<Object, Object> {
        /** {@inheritDoc} */
        @Override protected Collection<? extends ComputeJob> split(int gridSize, Object arg) {
            return null;
        }

        /** {@inheritDoc} */
        @Override public Serializable reduce(List<ComputeJobResult> results) {
            return null;
        }
    }
}
