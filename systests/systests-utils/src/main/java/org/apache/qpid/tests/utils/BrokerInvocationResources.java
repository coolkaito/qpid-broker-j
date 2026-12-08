/*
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
 */
package org.apache.qpid.tests.utils;

import java.lang.reflect.Method;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.atomic.AtomicBoolean;

/** Registered before fixture initialization, and closed after user teardown or by the invocation store. */
public final class BrokerInvocationResources implements AutoCloseable
{
    private final AtomicBoolean _closed = new AtomicBoolean();
    private final Deque<AutoCloseable> _restorations = new ArrayDeque<>();
    private final BrokerClassResources _owner;
    private final Class<?> _testClass;
    private final Method _method;
    private final String _name;

    BrokerInvocationResources(final BrokerClassResources owner, final Class<?> testClass,
                              final Method method, final String name)
    {
        _owner = owner;
        _testClass = testClass;
        _method = method;
        _name = name;
    }

    public void start()
    {
        _owner.getAdmin().setInvocationResources(this);
        try
        {
            _owner.getAdmin().beforeTestMethod(_testClass, _method, _name);
        }
        catch (RuntimeException | Error e)
        {
            _owner.recordFailure(e);
            throw e;
        }
    }

    public void restoreAfterInvocation(final AutoCloseable restoration)
    {
        _restorations.push(restoration);
    }

    @Override
    public void close()
    {
        if (!_closed.compareAndSet(false, true))
        {
            return;
        }
        Throwable failure = null;
        try
        {
            _owner.getAdmin().finishInvocationRuntime(_testClass, _method);
        }
        catch (Throwable e)
        {
            failure = e;
        }
        while (!_restorations.isEmpty())
        {
            try
            {
                _restorations.pop().close();
            }
            catch (Throwable e)
            {
                failure = BrokerClassResources.combine(failure, e);
            }
        }
        _owner.getAdmin().setInvocationResources(null);
        _owner.finished(this);
        if (failure != null)
        {
            // An abort thrown by cleanup is an infrastructure failure, rather than an unmet assumption.
            _owner.retain();
        }
        BrokerClassResources.rethrow(failure);
    }
}
