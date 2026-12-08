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
 *
 */

package org.apache.qpid.tests.utils;

import java.lang.reflect.Method;

import org.junit.jupiter.api.extension.AfterEachCallback;
import org.junit.jupiter.api.extension.BeforeAllCallback;
import org.junit.jupiter.api.extension.BeforeEachCallback;
import org.junit.jupiter.api.extension.ConditionEvaluationResult;
import org.junit.jupiter.api.extension.ExecutionCondition;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.TestInstancePostProcessor;

import org.apache.qpid.test.utils.TestFailureHandler;

public class QpidTestExtension implements BeforeAllCallback, BeforeEachCallback, AfterEachCallback,
        ExecutionCondition, TestInstancePostProcessor, TestFailureHandler
{
    private static final ExtensionContext.Namespace NAMESPACE =
            ExtensionContext.Namespace.create(QpidTestExtension.class);

    @Override
    public void beforeAll(final ExtensionContext context)
    {
        final Class<?> testClass = context.getRequiredTestClass();
        final BrokerClassResources resources = new BrokerClassResources(testClass, context);
        context.getStore(NAMESPACE).put(BrokerClassResources.class, resources);
        final RunBrokerAdmin annotation = testClass.getAnnotation(RunBrokerAdmin.class);
        final String type = annotation == null ?
                System.getProperty("qpid.tests.brokerAdminType", EmbeddedBrokerPerClassAdminImpl.TYPE) :
                annotation.type();
        final BrokerAdmin original = new BrokerAdminFactory().createInstance(type);
        // Only the class resource owns shutdown, even when the selected admin is itself AutoCloseable.
        context.getStore(NAMESPACE).put(BrokerAdminHolder.class, new BrokerAdminHolder(original));
        resources.attach(new LoggingBrokerAdminDecorator(original));
        resources.start();
        context.getTestInstance().ifPresent(instance -> ((BrokerAdminUsingTestBase) instance).setBrokerAdmin(original));
    }

    @Override
    public void postProcessTestInstance(final Object instance, final ExtensionContext context)
    {
        final BrokerAdminHolder holder = context.getStore(NAMESPACE)
                .get(BrokerAdminHolder.class, BrokerAdminHolder.class);
        if (holder != null)
        {
            ((BrokerAdminUsingTestBase) instance).setBrokerAdmin(holder.admin());
        }
    }

    @Override
    public void beforeEach(final ExtensionContext context)
    {
        final BrokerInvocationResources invocation = resources(context).invocation(
                context.getRequiredTestMethod(), context.getUniqueId());
        context.getStore(NAMESPACE).put(BrokerInvocationResources.class, invocation);
        invocation.start();
    }

    @Override
    public void afterEach(final ExtensionContext context)
    {
        context.getExecutionException().ifPresent(resources(context)::recordFailure);
        final BrokerInvocationResources invocation = context.getStore(NAMESPACE)
                .get(BrokerInvocationResources.class, BrokerInvocationResources.class);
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

    private static BrokerClassResources resources(final ExtensionContext context)
    {
        return context.getStore(NAMESPACE).get(BrokerClassResources.class, BrokerClassResources.class);
    }

    @Override
    public ConditionEvaluationResult evaluateExecutionCondition(final ExtensionContext context)
    {
        // Class startup remains available to user @BeforeAll methods. Method conditions run before fixture setup.
        if (context.getTestMethod().isEmpty())
        {
            return ConditionEvaluationResult.enabled("No test method");
        }
        final Method method = context.getRequiredTestMethod();
        BrokerSpecific specific = method.getAnnotation(BrokerSpecific.class);
        if (specific == null)
        {
            specific = method.getDeclaringClass().getAnnotation(BrokerSpecific.class);
        }
        if (specific != null && !specific.kind().equalsIgnoreCase(resources(context).getAdmin().getKind()))
        {
            return ConditionEvaluationResult.disabled("Requires broker kind " + specific.kind());
        }
        return ConditionEvaluationResult.enabled("Broker kind is supported");
    }

    private record BrokerAdminHolder(BrokerAdmin admin)
    {
    }
}
