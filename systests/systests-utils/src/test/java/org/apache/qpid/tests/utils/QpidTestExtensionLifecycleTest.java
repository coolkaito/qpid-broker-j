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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.junit.platform.engine.discovery.DiscoverySelectors.selectClass;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.platform.engine.TestExecutionResult;
import org.junit.platform.testkit.engine.EngineExecutionResults;
import org.junit.platform.testkit.engine.EngineTestKit;
import org.mockito.InOrder;
import org.mockito.MockedConstruction;

import org.apache.qpid.test.utils.UnitTestBase;

class QpidTestExtensionLifecycleTest extends UnitTestBase
{
    private static final List<String> EVENTS = new ArrayList<>();
    private static String _failurePhase;
    private BrokerClassResources _resources;

    @BeforeEach
    void enableCleanup()
    {
        setTestSystemProperty("broker.clean.between.tests", "true");
    }

    @ParameterizedTest
    @ValueSource(strings = {"beforeEach", "test", "afterEach", "success"})
    void testMethodFailurePreservesArtifactsBeforeBothTeardownStages(final String phase)
    {
        _failurePhase = phase;
        EVENTS.clear();
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        doAnswer(invocation -> { EVENTS.add("brokerCleanup"); return null; })
                .when(admin).afterTestMethod(eq(LifecycleCase.class), any());
        try (final MockedConstruction<BrokerAdminFactory> factories = mockFactory(admin))
        {
            final EngineExecutionResults results = runLifecycleCase();
            final InOrder order = inOrder(admin);
            order.verify(admin).beforeTestClass(LifecycleCase.class);
            order.verify(admin).beforeTestMethod(eq(LifecycleCase.class), any());
            if ("success".equals(phase))
            {
                results.testEvents().assertStatistics(statistics -> statistics.succeeded(1));
                assertFalse(_resources.isRetained());
            }
            else
            {
                results.testEvents().assertStatistics(statistics -> statistics.failed(1));
                assertTrue(_resources.isRetained());
            }
            order.verify(admin).afterTestMethod(eq(LifecycleCase.class), any());
            order.verify(admin).afterTestClass(LifecycleCase.class);
            assertEquals(List.of("afterEach", "brokerCleanup"), EVENTS);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"beforeAll", "afterAll"})
    void testClassLifecycleFailurePreservesArtifactsBeforeShutdown(final String phase)
    {
        _failurePhase = phase;
        EVENTS.clear();
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        try (final MockedConstruction<BrokerAdminFactory> factories = mockFactory(admin))
        {
            runLifecycleCase().containerEvents().assertStatistics(statistics -> statistics.failed(1));
            final InOrder order = inOrder(admin);
            assertTrue(_resources.isRetained());
            order.verify(admin).afterTestClass(LifecycleCase.class);
        }
    }

    @Test
    void testPartialExtensionSetupStillFinishesInvocationAndClass()
    {
        _failurePhase = "success";
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        doThrow(new IllegalStateException("Fixture setup failed"))
                .when(admin).beforeTestMethod(eq(LifecycleCase.class), any());
        try (final MockedConstruction<BrokerAdminFactory> factories = mockFactory(admin))
        {
            runLifecycleCase().testEvents().assertStatistics(statistics -> statistics.failed(1));
            verify(admin).afterTestMethod(eq(LifecycleCase.class), any());
            verify(admin).afterTestClass(LifecycleCase.class);
            assertTrue(_resources.isRetained());
        }
    }

    @Test
    void testCleanupFailureDoesNotReplaceTestFailure()
    {
        _failurePhase = "test";
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        final RuntimeException cleanup = new IllegalStateException("Fixture cleanup failed");
        doThrow(cleanup).when(admin).afterTestMethod(eq(LifecycleCase.class), any());
        try (final MockedConstruction<BrokerAdminFactory> factories = mockFactory(admin))
        {
            final EngineExecutionResults results = runLifecycleCase();
            results.testEvents().assertStatistics(statistics -> statistics.failed(1));
            final Throwable failure = results.testEvents().failed().stream().findFirst().orElseThrow()
                    .getPayload(TestExecutionResult.class).orElseThrow().getThrowable().orElseThrow();
            assertEquals("Deliberate test failure", failure.getMessage());
            assertTrue(Arrays.asList(failure.getSuppressed()).contains(cleanup));
            assertTrue(_resources.isRetained());
            verify(admin).afterTestClass(LifecycleCase.class);
        }
    }

    private EngineExecutionResults runLifecycleCase()
    {
        return EngineTestKit.engine("junit-jupiter").selectors(selectClass(LifecycleCase.class)).execute();
    }

    @ParameterizedTest
    @ValueSource(strings = {"beforeEach", "test", "afterEach", "teardownFailure"})
    void testAssumptionDoesNotRetainArtifactsForSubsequentTest(final String phase)
    {
        _failurePhase = phase;
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        try (final MockedConstruction<BrokerAdminFactory> factories = mockFactory(admin))
        {
            final EngineExecutionResults results = EngineTestKit.engine("junit-jupiter")
                    .selectors(selectClass(AssumptionCase.class)).execute();
            if ("teardownFailure".equals(phase))
            {
                results.testEvents().assertStatistics(statistics -> statistics.failed(1).succeeded(1).aborted(0));
                assertTrue(_resources.isRetained());
            }
            else
            {
                results.testEvents().assertStatistics(statistics -> statistics.aborted(1).succeeded(1).failed(0));
                assertFalse(_resources.isRetained());
            }
            verify(admin, times(2)).afterTestMethod(eq(AssumptionCase.class), any());
            verify(admin).afterTestClass(AssumptionCase.class);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"beforeAll", "afterAll"})
    void testClassAssumptionDoesNotRetainArtifacts(final String phase)
    {
        _failurePhase = "abort-" + phase;
        final BrokerAdmin admin = mock(CALLS_REAL_METHODS);
        try (final MockedConstruction<BrokerAdminFactory> factories = mockFactory(admin))
        {
            runLifecycleCase().containerEvents().assertStatistics(statistics -> statistics.aborted(1).failed(0));
            assertFalse(_resources.isRetained());
            verify(admin).afterTestClass(LifecycleCase.class);
        }
    }

    private MockedConstruction<BrokerAdminFactory> mockFactory(final BrokerAdmin admin)
    {
        doAnswer(invocation -> { _resources = invocation.getArgument(0); return null; })
                .when(admin).setClassResources(any());
        return mockConstruction(BrokerAdminFactory.class, (factory, context) ->
                when(factory.createInstance(anyString())).thenReturn(admin));
    }

    public static class LifecycleCase extends BrokerAdminUsingTestBase
    {
        @BeforeAll
        void beforeAll()
        {
            failAt("beforeAll");
        }

        @BeforeEach
        void beforeEach()
        {
            failAt("beforeEach");
        }

        @Test
        void testBody()
        {
            failAt("test");
        }

        @AfterEach
        void afterEach()
        {
            EVENTS.add("afterEach");
            failAt("afterEach");
        }

        @AfterAll
        void afterAll()
        {
            failAt("afterAll");
        }

        private void failAt(final String phase)
        {
            assumeTrue(!("abort-" + phase).equals(_failurePhase), "Deliberate " + phase + " assumption");
            if (phase.equals(_failurePhase))
            {
                fail("Deliberate " + phase + " failure");
            }
        }
    }

    @TestMethodOrder(MethodOrderer.OrderAnnotation.class)
    public static class AssumptionCase extends BrokerAdminUsingTestBase
    {
        @BeforeEach
        void beforeEach()
        {
            if ("testAborted".equals(getTestName()) && "beforeEach".equals(_failurePhase))
            {
                assumeTrue(false, "Deliberate setup assumption");
            }
        }

        @Test
        @Order(1)
        void testAborted()
        {
            if ("test".equals(_failurePhase) || "teardownFailure".equals(_failurePhase))
            {
                assumeTrue(false, "Deliberate test assumption");
            }
        }

        @Test
        @Order(2)
        void testSuccessful()
        {
        }

        @AfterEach
        void afterEach()
        {
            if ("testAborted".equals(getTestName()))
            {
                if ("afterEach".equals(_failurePhase))
                {
                    assumeTrue(false, "Deliberate teardown assumption");
                }
                if ("teardownFailure".equals(_failurePhase))
                {
                    fail("A real teardown failure after an aborted test");
                }
            }
        }
    }
}
