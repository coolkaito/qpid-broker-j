/*
 *
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.qpid.server.store.berkeleydb.replication;

import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.lang.reflect.Method;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.opentest4j.TestAbortedException;

import org.apache.qpid.test.utils.TestFailureHandler;

/** Owns each HA group until all test and class lifecycle methods have completed. */
public final class GroupBrokerAdminExtension implements BeforeAllCallback, BeforeEachCallback, AfterEachCallback,
        TestFailureHandler
{
    private static final ExtensionContext.Namespace NAMESPACE =
            ExtensionContext.Namespace.create(GroupBrokerAdminExtension.class);

    @Override
    public void beforeAll(final ExtensionContext context)
    {
        final GroupResources resources = new GroupResources(context);
        context.getStore(NAMESPACE).put(GroupResources.class, resources);
        try
        {
            assumeTrue("BDB".equals(System.getProperty("virtualhostnode.type", "BDB")),
                    "VirtualHostNodeStoreType should be BDB");
            resources._admin.beforeTestClass(context.getRequiredTestClass());
        }
        catch (RuntimeException | Error e)
        {
            resources.recordFailure(e);
            throw e;
        }
    }

    @Override
    public void beforeEach(final ExtensionContext context)
    {
        final GroupResources resources = resources(context);
        final InvocationResources invocation = new InvocationResources(resources, context.getRequiredTestMethod());
        context.getStore(NAMESPACE).put(InvocationResources.class, invocation);
        try
        {
            ((GroupJmsTestBase) context.getRequiredTestInstance()).setTestResources(
                    resources._admin, context.getRequiredTestMethod().getName());
            resources._admin.beforeTestMethod(context.getRequiredTestClass(), context.getRequiredTestMethod());
        }
        catch (RuntimeException | Error e)
        {
            resources.recordFailure(e);
            throw e;
        }
    }

    @Override
    public void afterEach(final ExtensionContext context)
    {
        context.getExecutionException().ifPresent(resources(context)::recordFailure);
        final InvocationResources invocation = context.getStore(NAMESPACE)
                .get(InvocationResources.class, InvocationResources.class);
        if (invocation != null)
        {
            invocation.close();
        }
    }

    @Override
    public void recordFailure(final ExtensionContext context, final Throwable failure)
    {
        resources(context).recordFailure(failure);
    }

    private static GroupResources resources(final ExtensionContext context)
    {
        return context.getStore(NAMESPACE).get(GroupResources.class, GroupResources.class);
    }

    private static final class GroupResources implements AutoCloseable
    {
        private final GroupBrokerAdmin _admin = new GroupBrokerAdmin();
        private final AtomicBoolean _closed = new AtomicBoolean();
        private final ExtensionContext _context;

        private GroupResources(final ExtensionContext context)
        {
            _context = context;
        }

        private void recordFailure(final Throwable failure)
        {
            if (failure != null && !(failure instanceof TestAbortedException))
            {
                _admin.preserveTestArtifacts();
            }
        }

        @Override
        public void close()
        {
            if (_closed.compareAndSet(false, true))
            {
                _context.getExecutionException().ifPresent(this::recordFailure);
                try
                {
                    _admin.afterTestClass(_context.getRequiredTestClass());
                }
                catch (RuntimeException | Error e)
                {
                    recordFailure(e);
                    throw e;
                }
            }
        }
    }

    private static final class InvocationResources implements AutoCloseable
    {
        private final AtomicBoolean _closed = new AtomicBoolean();
        private final GroupResources _resources;
        private final Method _method;

        private InvocationResources(final GroupResources resources, final Method method)
        {
            _resources = resources;
            _method = method;
        }

        @Override
        public void close()
        {
            if (_closed.compareAndSet(false, true))
            {
                try
                {
                    _resources._admin.afterTestMethod(_resources._context.getRequiredTestClass(), _method);
                }
                catch (RuntimeException | Error e)
                {
                    _resources.recordFailure(e);
                    throw e;
                }
            }
        }
    }
}
