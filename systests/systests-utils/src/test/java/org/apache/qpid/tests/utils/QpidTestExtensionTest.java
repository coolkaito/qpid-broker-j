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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import java.util.Locale;
import java.util.stream.Stream;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.testkit.engine.EngineExecutionResults;
import org.junit.platform.testkit.engine.EngineTestKit;
import org.mockito.MockedConstruction;

import org.apache.qpid.test.utils.UnitTestBase;

class QpidTestExtensionTest extends UnitTestBase
{
    @Test
    void testConstructorFailureDoesNotStartBroker()
    {
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        try (final MockedConstruction<BrokerAdminFactory> factories = mockConstruction(BrokerAdminFactory.class,
                (factory, context) -> when(factory.createInstance(anyString())).thenReturn(admin)))
        {
            EngineTestKit.engine("junit-jupiter").selectors(selectClass(FailingConstructor.class)).execute()
                    .containerEvents().assertStatistics(statistics -> statistics.failed(1));
            assertEquals(0, factories.constructed().size());
            verifyNoInteractions(admin);
        }
    }

    @Test
    void testCleanupFailureDoesNotHideStartupFailure()
    {
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        final RuntimeException startup = new IllegalStateException("Startup failed");
        final RuntimeException cleanup = new IllegalStateException("Cleanup failed");
        doThrow(startup).when(admin).beforeTestClass(getClass());
        doThrow(cleanup).when(admin).afterTestClass(getClass());
        final BrokerClassResources owner = new BrokerClassResources(getClass(), null);
        owner.attach(admin);
        assertSame(startup, assertThrows(IllegalStateException.class, owner::start));
        assertEquals(1, startup.getSuppressed().length);
        assertSame(cleanup, startup.getSuppressed()[0]);
    }

    @Test
    void testPerMethodInstancesShareOneClassBroker() throws Exception
    {
        final CloseableBrokerAdmin admin = mock(CALLS_REAL_METHODS);
        try (final MockedConstruction<BrokerAdminFactory> factories = mockConstruction(BrokerAdminFactory.class,
                (factory, context) -> when(factory.createInstance(anyString())).thenReturn(admin)))
        {
            EngineTestKit.engine("junit-jupiter").selectors(selectClass(PerMethodCase.class)).execute()
                    .testEvents().assertStatistics(statistics -> statistics.succeeded(2));
            verify(admin).beforeTestClass(PerMethodCase.class);
            verify(admin, times(2)).beforeTestMethod(eq(PerMethodCase.class), any());
            verify(admin).afterTestClass(PerMethodCase.class);
            verify(admin, never()).close();
        }
    }

    @ParameterizedTest
    @MethodSource("incompatibleBrokerCases")
    void testBrokerConditionSkipsUserAndBrokerSetup(final Class<?> testClass)
    {
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        when(admin.getKind()).thenReturn(BrokerAdmin.KIND_BROKER_J);
        try (final MockedConstruction<BrokerAdminFactory> factories = mockConstruction(BrokerAdminFactory.class,
                (factory, context) -> when(factory.createInstance(anyString())).thenReturn(admin)))
        {
            final EngineExecutionResults results = EngineTestKit.engine("junit-jupiter")
                    .selectors(selectClass(testClass)).execute();
            // Both the ordinary test and the template are disabled before any invocation is initialized.
            assertEquals(2, results.allEvents().skipped().count());
            results.testEvents().assertStatistics(statistics -> statistics.started(0).failed(0));
            verify(admin, never()).beforeTestMethod(any(), any());
            verify(admin, never()).afterTestMethod(any(), any());
            verify(admin).afterTestClass(testClass);
        }
    }

    private static Stream<Class<?>> incompatibleBrokerCases()
    {
        return Stream.of(IncompatibleMethods.class, IncompatibleClass.class);
    }

    @Test
    void testMethodBrokerConditionOverridesClassCondition()
    {
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        when(admin.getKind()).thenReturn(BrokerAdmin.KIND_BROKER_J.toUpperCase(Locale.ROOT));
        try (final MockedConstruction<BrokerAdminFactory> factories = mockConstruction(BrokerAdminFactory.class,
                (factory, context) -> when(factory.createInstance(anyString())).thenReturn(admin)))
        {
            EngineTestKit.engine("junit-jupiter").selectors(selectClass(CompatibleMethods.class)).execute()
                    .testEvents().assertStatistics(statistics -> statistics.succeeded(3).failed(0));
            verify(admin, times(3)).beforeTestMethod(eq(CompatibleMethods.class), any());
            verify(admin, times(3)).afterTestMethod(eq(CompatibleMethods.class), any());
            verify(admin).afterTestClass(CompatibleMethods.class);
        }
    }

    public static class IncompatibleMethods extends BrokerAdminUsingTestBase
    {
        @BeforeEach
        void userSetup()
        {
            fail("Incompatible tests must not run user setup");
        }

        @AfterEach
        void userTeardown()
        {
            fail("Incompatible tests must not run user teardown");
        }

        @Test
        @BrokerSpecific(kind = "another-broker")
        void ordinaryTest()
        {
            fail("Incompatible test must not run");
        }

        @ParameterizedTest
        @ValueSource(ints = {1, 2})
        @BrokerSpecific(kind = "another-broker")
        void templateTest(final int invocation)
        {
            fail("Incompatible template must not run");
        }
    }

    @BrokerSpecific(kind = "another-broker")
    public static class IncompatibleClass extends BrokerAdminUsingTestBase
    {
        @BeforeEach
        void userSetup()
        {
            fail("Incompatible class must not run user setup");
        }

        @AfterEach
        void userTeardown()
        {
            fail("Incompatible class must not run user teardown");
        }

        @Test
        void ordinaryTest()
        {
            fail("Incompatible test must not run");
        }

        @ParameterizedTest
        @ValueSource(ints = {1, 2})
        void templateTest(final int invocation)
        {
            fail("Incompatible template must not run");
        }
    }

    @BrokerSpecific(kind = "another-broker")
    public static class CompatibleMethods extends BrokerAdminUsingTestBase
    {
        @Test
        @BrokerSpecific(kind = BrokerAdmin.KIND_BROKER_J)
        void ordinaryTest()
        {
            assertNotNull(getBrokerAdmin());
        }

        @ParameterizedTest
        @ValueSource(ints = {1, 2})
        @BrokerSpecific(kind = BrokerAdmin.KIND_BROKER_J)
        void templateTest(final int invocation)
        {
            assertNotNull(getBrokerAdmin());
        }
    }

    @TestInstance(TestInstance.Lifecycle.PER_METHOD)
    public static class PerMethodCase extends BrokerAdminUsingTestBase
    {
        @RepeatedTest(2)
        void testBody()
        {
            assertNotNull(getBrokerAdmin());
        }
    }

    public static class FailingConstructor extends BrokerAdminUsingTestBase
    {
        public FailingConstructor()
        {
            throw new IllegalStateException("Constructor failed");
        }

        @Test
        void testBody()
        {
        }
    }

    private interface CloseableBrokerAdmin extends BrokerAdmin, AutoCloseable
    {
    }
}
